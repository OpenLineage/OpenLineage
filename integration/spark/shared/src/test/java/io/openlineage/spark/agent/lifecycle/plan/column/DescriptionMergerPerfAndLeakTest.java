/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.spark.agent.lifecycle.plan.column;

import static io.openlineage.spark.agent.lifecycle.plan.column.DescriptionMergerComparison.Strategy;
import static io.openlineage.spark.agent.lifecycle.plan.column.DescriptionMergerComparison.mergeChain;
import static io.openlineage.spark.agent.lifecycle.plan.column.DescriptionMergerComparison.mergeSingleHop;
import static org.assertj.core.api.Assertions.assertThat;

import com.sun.management.ThreadMXBean;
import io.openlineage.client.OpenLineage;
import io.openlineage.client.utils.DatasetIdentifier;
import io.openlineage.client.utils.TransformationInfo;
import io.openlineage.spark.agent.Versions;
import io.openlineage.spark.agent.lifecycle.plan.column.DescriptionMergerComparison.Hop;
import io.openlineage.spark.agent.lifecycle.plan.column.ExpressionTemplate.Ref;
import io.openlineage.spark.agent.lifecycle.plan.column.ExpressionTemplate.Text;
import io.openlineage.spark.api.OpenLineageContext;
import io.openlineage.spark.api.SparkOpenLineageConfig;
import java.lang.management.ManagementFactory;
import java.lang.management.MemoryMXBean;
import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.spark.sql.catalyst.expressions.ExprId;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

/**
 * CPU latency (mean/p50/p95 in us/op), exact thread heap allocation (bytes/op), and multi-batch GC
 * retention / memory-leak checks across {@code MAIN_REPLACE}, {@code PR_5304_REGEX}, {@code
 * OPTION_C_REGEX}, and {@code OPTION_B_TEMPLATE}.
 *
 * <p><b>Scope note</b>: the {@code OPTION_B_TEMPLATE} rows in this {@code :shared} test are
 * <b>merge-only</b> (they pre-build {@link ExpressionTemplate} instances and measure {@code
 * Dependency.merge} + {@code render}, excluding Spark Catalyst {@code
 * ExpressionTraverser.buildTemplate()}). See {@code ColumnLineageDescriptionIntegrationTest} in
 * {@code :app} for the end-to-end Spark 3.5.6 benchmark that includes Catalyst {@code
 * buildTemplate()} and a real 3000-segment dotted expression.
 */
class DescriptionMergerPerfAndLeakTest {

  private static final ThreadMXBean THREAD_MX_BEAN =
      (ThreadMXBean) ManagementFactory.getThreadMXBean();
  private static final MemoryMXBean MEMORY_MX_BEAN = ManagementFactory.getMemoryMXBean();

  private static volatile Object blackhole;

  private static final class BenchResult {
    final String scenario;
    final String strategy;
    final double meanUs;
    final double p50Us;
    final double p95Us;
    final long bytesPerOp;
    final String note;

    BenchResult(
        String scenario,
        String strategy,
        double meanUs,
        double p50Us,
        double p95Us,
        long bytesPerOp,
        String note) {
      this.scenario = scenario;
      this.strategy = strategy;
      this.meanUs = meanUs;
      this.p50Us = p50Us;
      this.p95Us = p95Us;
      this.bytesPerOp = bytesPerOp;
      this.note = note;
    }
  }

  private static final class Scenario {
    final String name;
    final ExprId rootId;
    final String rootDesc;
    final ExpressionTemplate rootTpl;
    final List<Hop> hops;
    final int numCols;

    Scenario(
        String name,
        ExprId rootId,
        String rootDesc,
        ExpressionTemplate rootTpl,
        List<Hop> hops,
        int numCols) {
      this.name = name;
      this.rootId = rootId;
      this.rootDesc = rootDesc;
      this.rootTpl = rootTpl;
      this.hops = hops;
      this.numCols = numCols;
    }
  }

  private static Scenario buildChainScenario(String name, int numCols, int numHops) {
    long baseId = 1;
    ExprId rootId = ExprId.apply(baseId);
    List<Hop> hops = new ArrayList<>(numHops);
    ExprId prevId = rootId;
    for (int h = 1; h <= numHops; h++) {
      ExprId nextId = ExprId.apply(baseId + h);
      String col = "c" + (h - 1);
      String nextCol = "c" + h;
      String expr = "(" + nextCol + " + " + h + ") AS " + col;
      ExpressionTemplate tpl =
          ExpressionTemplate.of(
              Arrays.asList(
                  new Text("("), new Ref(nextId, nextCol), new Text(" + " + h + ") AS " + col)));
      hops.add(new Hop(prevId, nextId, col, expr, tpl));
      prevId = nextId;
    }
    return new Scenario(name, rootId, "c0", ExpressionTemplate.ref(rootId, "c0"), hops, numCols);
  }

  private static BenchResult measure(
      String scenarioName, String strategyName, int warmup, int iters, Runnable op, String note) {
    for (int i = 0; i < warmup; i++) {
      op.run();
    }
    long threadId = Thread.currentThread().getId();
    long[] timesNs = new long[iters];
    long allocBefore = THREAD_MX_BEAN.getThreadAllocatedBytes(threadId);
    for (int i = 0; i < iters; i++) {
      long t0 = System.nanoTime();
      op.run();
      timesNs[i] = System.nanoTime() - t0;
    }
    long allocAfter = THREAD_MX_BEAN.getThreadAllocatedBytes(threadId);
    Arrays.sort(timesNs);
    double sumNs = 0;
    for (long ns : timesNs) {
      sumNs += ns;
    }
    double meanUs = (sumNs / iters) / 1_000.0;
    double p50Us = timesNs[iters / 2] / 1_000.0;
    double p95Us = timesNs[(int) Math.min(iters - 1, Math.floor(iters * 0.95))] / 1_000.0;
    long bytesPerOp = (allocAfter - allocBefore) / iters;
    return new BenchResult(scenarioName, strategyName, meanUs, p50Us, p95Us, bytesPerOp, note);
  }

  @Test
  @SuppressWarnings({"PMD.CompareObjectsWithEquals", "PMD.SystemPrintln"})
  void testCpuAndAllocationBenchmarks() {
    List<BenchResult> results = new ArrayList<>();

    // 1. descriptionsEnabled = false (full ColumnLevelLineageBuilder build path, 200 cols x 5 hops)
    OpenLineage openLineage = new OpenLineage(Versions.OPEN_LINEAGE_PRODUCER_URI);
    String outPrefix = "out_";
    OpenLineage.SchemaDatasetFacet schema200 =
        openLineage.newSchemaDatasetFacet(
            IntStream.range(0, 200)
                .mapToObj(
                    i ->
                        openLineage
                            .newSchemaDatasetFacetFieldsBuilder()
                            .name(outPrefix + i)
                            .type("int")
                            .build())
                .collect(Collectors.toList()));
    OpenLineageContext disabledCtx =
        Mockito.mock(OpenLineageContext.class, Mockito.withSettings().stubOnly());
    SparkOpenLineageConfig disabledCfg = new SparkOpenLineageConfig();
    disabledCfg.getColumnLineageConfig().setDescriptionsEnabled(false);
    Mockito.when(disabledCtx.getOpenLineage()).thenReturn(openLineage);
    Mockito.when(disabledCtx.getOpenLineageConfig()).thenReturn(disabledCfg);
    DatasetIdentifier di = new DatasetIdentifier("t", "db");

    results.add(
        measure(
            "desc_disabled_200x5",
            "OPTION_B_BUILDER",
            10,
            40,
            () -> {
              ColumnLevelLineageBuilder b = new ColumnLevelLineageBuilder(schema200, disabledCtx);
              for (int c = 0; c < 200; c++) {
                ExprId prev = ExprId.apply(c * 10L + 1);
                b.addOutput(prev, outPrefix + c);
                for (int h = 1; h <= 5; h++) {
                  ExprId next = ExprId.apply(c * 10L + 1 + h);
                  b.addDependency(
                      prev,
                      next,
                      "c" + h,
                      TransformationInfo.transformation("(c" + h + " + 1) AS c" + (h - 1)));
                  prev = next;
                }
                b.addInput(prev, di, "in_" + c);
              }
              blackhole = b.buildFields(true);
            },
            "descriptionsEnabled=false"));

    // 2. Merge-only: Small (10 cols x 3 hops), Wide (200 cols x 5 hops), Deep CTE (50 hops)
    List<Scenario> scenarios =
        Arrays.asList(
            buildChainScenario("small_10x3", 10, 3),
            buildChainScenario("wide_200x5", 200, 5),
            buildChainScenario("deep_cte_1x50", 1, 50));

    for (Scenario sc : scenarios) {
      int warmup = sc.numCols > 50 ? 20 : 100;
      int iters = sc.numCols > 50 ? 80 : 400;
      for (Strategy st : Strategy.values()) {
        String note =
            st == Strategy.OPTION_B_TEMPLATE ? "merge-only (excl. buildTemplate)" : "merge-only";
        results.add(
            measure(
                sc.name,
                st.name(),
                warmup,
                iters,
                () -> {
                  String last = null;
                  for (int c = 0; c < sc.numCols; c++) {
                    last = mergeChain(st, sc.rootId, sc.rootDesc, sc.rootTpl, sc.hops);
                  }
                  blackhole = last;
                },
                note));
      }
    }

    // 3. Diamond DAG (depth 10 and depth 14) with aligned effective output caps
    for (int depth : Arrays.asList(10, 14)) {
      ExprId[] ids = new ExprId[depth + 1];
      ExpressionTemplate[] dups = new ExpressionTemplate[depth];
      String[] dupStrs = new String[depth];
      for (int i = 0; i <= depth; i++) {
        ids[i] = ExprId.apply(50_000 + i);
      }
      for (int i = 0; i < depth; i++) {
        dups[i] =
            ExpressionTemplate.of(
                Arrays.asList(
                    new Text("("),
                    new Ref(ids[i + 1], "v" + (i + 1)),
                    new Text(" + "),
                    new Ref(ids[i + 1], "v" + (i + 1)),
                    new Text(")")));
        dupStrs[i] = "(v" + (i + 1) + " + v" + (i + 1) + ")";
      }

      // Compute exact effective depth/length/segment count for Option B
      ExpressionTemplate bProbe = ExpressionTemplate.ref(ids[0], "v0");
      int bStoppedAtDepth = depth;
      for (int i = 0; i < depth; i++) {
        ExpressionTemplate next = bProbe.substitute(ids[i], dups[i]);
        if (next == bProbe && bStoppedAtDepth == depth) {
          bStoppedAtDepth = i;
        }
        bProbe = next;
      }
      int bFinalSegs = bProbe.getSegments().size();
      int bFinalLen = bProbe.render().length();
      final int alignedDepth = bStoppedAtDepth;

      results.add(
          measure(
              "diamond_depth_" + depth,
              Strategy.OPTION_B_TEMPLATE.name(),
              50,
              200,
              () -> {
                ExpressionTemplate cur = ExpressionTemplate.ref(ids[0], "v0");
                for (int i = 0; i < depth; i++) {
                  cur = cur.substitute(ids[i], dups[i]);
                }
                blackhole = cur.render();
              },
              "merge-only; stopped@" + alignedDepth + " segs=" + bFinalSegs + " len=" + bFinalLen));

      // Apples-to-apples: stop Option C at the exact same effective depth as Option B
      String cAlignedProbe = "v0";
      for (int i = 0; i < alignedDepth; i++) {
        cAlignedProbe =
            DescriptionMergerComparison.optionCReplaceReferences(
                cAlignedProbe, "v" + i, dupStrs[i]);
      }
      int cAlignedLen = cAlignedProbe.length();
      results.add(
          measure(
              "diamond_depth_" + depth,
              "OPTION_C_ALIGNED",
              20,
              60,
              () -> {
                String cur = "v0";
                for (int i = 0; i < alignedDepth; i++) {
                  cur =
                      DescriptionMergerComparison.optionCReplaceReferences(
                          cur, "v" + i, dupStrs[i]);
                }
                blackhole = cur;
              },
              "aligned@" + alignedDepth + " len=" + cAlignedLen));

      // Also show Option C under the 8192-char length cap for completeness
      String cCapProbe = "v0";
      int cCapDepth = depth;
      for (int i = 0; i < depth; i++) {
        String next =
            DescriptionMergerComparison.optionCReplaceReferences(cCapProbe, "v" + i, dupStrs[i]);
        if (next.length() > ExpressionTemplate.MAX_RENDERED_LENGTH) {
          cCapDepth = i;
          break;
        }
        cCapProbe = next;
      }
      int cCapLen = cCapProbe.length();
      results.add(
          measure(
              "diamond_depth_" + depth,
              "OPTION_C_CAP8192",
              20,
              60,
              () -> {
                String cur = "v0";
                for (int i = 0; i < depth; i++) {
                  String next =
                      DescriptionMergerComparison.optionCReplaceReferences(
                          cur, "v" + i, dupStrs[i]);
                  if (next.length() > ExpressionTemplate.MAX_RENDERED_LENGTH) {
                    break;
                  }
                  cur = next;
                }
                blackhole = cur;
              },
              "len_cap=8192; stopped@" + cCapDepth + " len=" + cCapLen));
    }

    // 4. Deeply dotted expression ("a" + ".a".repeat(3000)) — merge-only caveat
    StringBuilder dotted = new StringBuilder("a");
    for (int i = 0; i < 3000; i++) {
      dotted.append(".a");
    }
    String deeplyDotted = dotted.toString();
    ExprId idA = ExprId.apply(99_001);
    ExprId idX = ExprId.apply(99_002);
    ExpressionTemplate outerTpl =
        ExpressionTemplate.of(Arrays.asList(new Text("max("), new Ref(idA, "t.x"), new Text(")")));
    ExpressionTemplate innerTpl = ExpressionTemplate.ref(idX, "t.y");
    for (Strategy st : Strategy.values()) {
      String probe =
          mergeSingleHop(st, idA, "max(t.x)", outerTpl, idX, deeplyDotted, "t.y", innerTpl);
      String note;
      if (DescriptionMergerComparison.STACK_OVERFLOW_SENTINEL.equals(probe)) {
        note = "STACK_OVERFLOW";
      } else if (st == Strategy.OPTION_B_TEMPLATE) {
        note = "merge-only; bypasses 6001-char name via ExprId";
      } else {
        note = "scans 6001-char innerOutputExpr";
      }
      results.add(
          measure(
              "deeply_dotted_3000",
              st.name(),
              5,
              20,
              () ->
                  blackhole =
                      mergeSingleHop(
                          st, idA, "max(t.x)", outerTpl, idX, deeplyDotted, "t.y", innerTpl),
              note));
      if (st == Strategy.OPTION_B_TEMPLATE) {
        assertThat(probe).isEqualTo("max(t.y)");
      }
    }

    // Print Markdown benchmark table
    StringBuilder sb = new StringBuilder();
    sb.append("\n=== CPU & Allocation Benchmark Results ===\n");
    sb.append(
        String.format(
            "%-22s | %-18s | %10s | %10s | %10s | %12s | %s%n",
            "Scenario", "Strategy", "Mean (us)", "P50 (us)", "P95 (us)", "Alloc B/op", "Note"));
    sb.append(
        "-----------------------+--------------------+------------+------------+------------+--------------+-----------------\n");
    for (BenchResult r : results) {
      sb.append(
          String.format(
              "%-22s | %-18s | %10.2f | %10.2f | %10.2f | %12d | %s%n",
              r.scenario, r.strategy, r.meanUs, r.p50Us, r.p95Us, r.bytesPerOp, r.note));
    }
    System.out.println(sb);
    assertThat(blackhole).isNotNull();
  }

  @Test
  @SuppressWarnings("PMD.SystemPrintln")
  void testMultiBatchGcRetentionNoMemoryLeak() throws InterruptedException {
    OpenLineage openLineage = new OpenLineage(Versions.OPEN_LINEAGE_PRODUCER_URI);
    String outPrefix = "out_";
    OpenLineage.SchemaDatasetFacet schema =
        openLineage.newSchemaDatasetFacet(
            IntStream.range(0, 10)
                .mapToObj(
                    i ->
                        openLineage
                            .newSchemaDatasetFacetFieldsBuilder()
                            .name(outPrefix + i)
                            .type("int")
                            .build())
                .collect(Collectors.toList()));
    OpenLineageContext context =
        Mockito.mock(OpenLineageContext.class, Mockito.withSettings().stubOnly());
    SparkOpenLineageConfig config = new SparkOpenLineageConfig();
    config.getColumnLineageConfig().setDescriptionsEnabled(true);
    Mockito.when(context.getOpenLineage()).thenReturn(openLineage);
    Mockito.when(context.getOpenLineageConfig()).thenReturn(config);
    DatasetIdentifier di = new DatasetIdentifier("t", "db");

    int batches = 10;
    int buildsPerBatch = 500;
    long[] heapAfterBatch = new long[batches];
    List<WeakReference<Object>> optionBRefs = new ArrayList<>();

    // Option B multi-batch GC test (manual ExpressionTemplate.of; see :app
    // ColumnLineageDescriptionIntegrationTest for the real Catalyst buildTemplate() GC test).
    for (int batch = 0; batch < batches; batch++) {
      for (int i = 0; i < buildsPerBatch; i++) {
        ColumnLevelLineageBuilder builder = new ColumnLevelLineageBuilder(schema, context);
        for (int c = 0; c < 10; c++) {
          ExprId outId = ExprId.apply(batch * 100_000L + i * 100L + c);
          ExprId midId = ExprId.apply(batch * 100_000L + i * 100L + 20 + c);
          ExprId inId = ExprId.apply(batch * 100_000L + i * 100L + 40 + c);
          ExpressionTemplate tpl1 =
              ExpressionTemplate.of(
                  Arrays.asList(
                      new Text("max("), new Ref(midId, "q.a" + c), new Text(") AS out_" + c)));
          ExpressionTemplate tpl2 =
              ExpressionTemplate.of(
                  Arrays.asList(
                      new Text("("), new Ref(inId, "t.x" + c), new Text(" + 1) AS a" + c)));
          builder.addOutput(outId, outPrefix + c);
          builder.addDependency(
              outId, midId, outPrefix + c, TransformationInfo.aggregation(""), tpl1);
          builder.addDependency(midId, inId, "a" + c, TransformationInfo.transformation(""), tpl2);
          builder.addInput(inId, di, "x" + c);
          if (i == 0 && c == 0) {
            optionBRefs.add(new WeakReference<>(tpl1));
            optionBRefs.add(new WeakReference<>(inId));
            optionBRefs.add(new WeakReference<>(builder));
          }
        }
        blackhole = builder.buildFields(true);
      }
      blackhole = Boolean.TRUE;
      forceGc();
      heapAfterBatch[batch] = MEMORY_MX_BEAN.getHeapMemoryUsage().getUsed();
    }

    long aliveOptionB = optionBRefs.stream().filter(ref -> ref.get() != null).count();

    StringBuilder sb = new StringBuilder();
    sb.append(
        "\n=== Multi-Batch GC Retention Test (:shared manual templates, 10 batches x 500 builds) ===\n");
    sb.append("Option B post-GC heap (MB): ");
    for (long bytes : heapAfterBatch) {
      sb.append(String.format("%.1f ", bytes / (1024.0 * 1024.0)));
    }
    sb.append("\nOption B alive WeakRefs (ExpressionTemplate/ExprId/Builder): ")
        .append(aliveOptionB)
        .append("/")
        .append(optionBRefs.size())
        .append("\n");
    System.out.println(sb);

    assertThat(aliveOptionB).as("Option B retained references after GC").isZero();
    // Ensure heap did not grow monotonically by more than a generous noise margin (16 MB)
    long growthBytes = heapAfterBatch[batches - 1] - heapAfterBatch[0];
    assertThat(growthBytes)
        .as("Option B post-GC heap growth between batch 0 and batch 9")
        .isLessThan(16L * 1024 * 1024);
  }

  @SuppressWarnings("PMD.DoNotCallGarbageCollectionExplicitly")
  private static void forceGc() throws InterruptedException {
    for (int i = 0; i < 4; i++) {
      System.gc();
      Thread.sleep(25);
    }
  }
}
