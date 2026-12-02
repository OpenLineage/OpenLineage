/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.client;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.openlineage.client.OpenLineage.DatasetEvent;
import io.openlineage.client.OpenLineage.JobEvent;
import io.openlineage.client.OpenLineage.RunEvent;
import io.openlineage.client.circuitBreaker.CircuitBreaker;
import io.openlineage.client.circuitBreaker.CircuitBreakerState;
import io.openlineage.client.transports.Transport;
import java.net.URI;
import java.time.Duration;
import java.time.ZonedDateTime;
import java.util.Collections;
import java.util.UUID;
import lombok.SneakyThrows;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

class OpenLineageClientTest {

  CircuitBreaker circuitBreaker = mock(CircuitBreaker.class);
  Transport transport = mock(Transport.class);
  MeterRegistry meterRegistry = new SimpleMeterRegistry();
  OpenLineageClient client = new OpenLineageClient(transport, circuitBreaker, meterRegistry);

  @Test
  void testEmit() {
    when(circuitBreaker.currentState()).thenReturn(new CircuitBreakerState(false));

    OpenLineage.RunEvent runEvent = mock(RunEvent.class);
    client.emit(runEvent);
    verify(transport, times(1)).emit(runEvent);

    OpenLineage.DatasetEvent datasetEvent = mock(DatasetEvent.class);
    client.emit(datasetEvent);
    verify(transport, times(1)).emit(datasetEvent);

    OpenLineage.JobEvent jobEvent = mock(JobEvent.class);
    client.emit(jobEvent);
    verify(transport, times(1)).emit(jobEvent);
  }

  @Test
  void testTranslatesBeforeEmittingWithoutMutatingOriginal() {
    OpenLineage openLineage = new OpenLineage(URI.create("https://producer.example"));
    OpenLineage.Job job =
        openLineage.newJob("jobs", "example", openLineage.newJobFacetsBuilder().build());
    OpenLineage.RunEvent event =
        openLineage.newRunEvent(
            ZonedDateTime.parse("2026-08-18T10:00:00Z"),
            RunEvent.EventType.COMPLETE,
            openLineage.newRun(UUID.randomUUID(), null),
            job,
            Collections.emptyList(),
            Collections.singletonList(openLineage.newOutputDataset("out", "orders", null, null)));
    OpenLineageClient translatingClient =
        OpenLineageClient.builder()
            .transport(transport)
            .lineageCompatibility(LineageCompatibility.MODERN)
            .build();
    ArgumentCaptor<RunEvent> emitted = ArgumentCaptor.forClass(RunEvent.class);

    translatingClient.emit(event);

    verify(transport).emit(emitted.capture());
    assertThat(event.getJob().getFacets().getLineage()).isNull();
    assertThat(emitted.getValue().getJob().getFacets().getLineage()).isNotNull();
  }

  @Test
  void testCircuitBreakerSkipsLineageTranslationWhenClosed() {
    when(circuitBreaker.currentState()).thenReturn(new CircuitBreakerState(true));
    OpenLineageClient translatingClient =
        OpenLineageClient.builder()
            .transport(transport)
            .circuitBreaker(circuitBreaker)
            .meterRegistry(meterRegistry)
            .lineageCompatibility(LineageCompatibility.MODERN)
            .build();

    RunEvent runEvent = mock(RunEvent.class);
    JobEvent jobEvent = mock(JobEvent.class);

    translatingClient.emit(runEvent);
    translatingClient.emit(runEvent, Duration.ofSeconds(1));
    translatingClient.emit(jobEvent);

    verifyNoInteractions(runEvent, jobEvent, transport);
  }

  @Test
  void testDisabledColumnLineageIsNotCopiedIntoGeneratedLineageFacet() {
    OpenLineage openLineage = new OpenLineage(URI.create("https://producer.example"));
    OpenLineage.ColumnLineageDatasetFacet columnLineage =
        openLineage
            .newColumnLineageDatasetFacetBuilder()
            .fields(
                openLineage
                    .newColumnLineageDatasetFacetFieldsBuilder()
                    .put(
                        "id",
                        openLineage
                            .newColumnLineageDatasetFacetFieldsAdditionalBuilder()
                            .inputFields(
                                Collections.singletonList(
                                    openLineage
                                        .newInputFieldBuilder()
                                        .namespace("in")
                                        .name("raw")
                                        .field("source_id")
                                        .build()))
                            .build())
                    .build())
            .build();
    RunEvent event =
        openLineage.newRunEvent(
            ZonedDateTime.parse("2026-08-18T10:00:00Z"),
            RunEvent.EventType.COMPLETE,
            openLineage.newRun(UUID.randomUUID(), null),
            openLineage.newJob("jobs", "example", openLineage.newJobFacetsBuilder().build()),
            Collections.singletonList(openLineage.newInputDataset("in", "raw", null, null)),
            Collections.singletonList(
                openLineage.newOutputDataset(
                    "out",
                    "orders",
                    openLineage.newDatasetFacetsBuilder().columnLineage(columnLineage).build(),
                    null)));
    OpenLineageClient translatingClient =
        OpenLineageClient.builder()
            .transport(transport)
            .disableFacets("columnLineage")
            .lineageCompatibility(LineageCompatibility.MODERN)
            .build();
    ArgumentCaptor<RunEvent> emitted = ArgumentCaptor.forClass(RunEvent.class);

    try {
      translatingClient.emit(event);
    } finally {
      OpenLineageClientUtils.configureObjectMapper();
    }

    verify(transport).emit(emitted.capture());
    OpenLineage.LineageDatasetEntry entry =
        (OpenLineage.LineageDatasetEntry)
            emitted.getValue().getJob().getFacets().getLineage().getEntries().get(0);
    assertThat(entry.getFields()).isNull();
    assertThat(entry.getInputs()).hasSize(1);
  }

  @SneakyThrows
  @Test
  void testClose() {
    client.close();
    verify(transport, times(1)).close();
    verify(circuitBreaker, times(1)).close();
  }

  @SneakyThrows
  @Test
  void testCloseFails() {
    RuntimeException nestedException = new RuntimeException("Transport failed");
    doThrow(nestedException).when(transport).close();

    OpenLineageClientException exception =
        assertThrows(OpenLineageClientException.class, () -> client.close());
    assertThat(exception.getCause()).isEqualTo(nestedException);

    verify(transport, times(1)).close();
    verify(circuitBreaker, times(1)).close(); // called even if transport fails
  }

  @Test
  void testCircuitBreakerForEmitRunEvent() {
    when(circuitBreaker.currentState()).thenReturn(new CircuitBreakerState(true));
    client.emit(mock(RunEvent.class));
    verify(transport, times(0)).emit(any(RunEvent.class));

    when(circuitBreaker.currentState()).thenReturn(new CircuitBreakerState(false));
    client.emit(mock(RunEvent.class));
    verify(transport, times(1)).emit(any(RunEvent.class));
  }

  @Test
  void testCircuitBreakerForEmitJobEvent() {
    when(circuitBreaker.currentState()).thenReturn(new CircuitBreakerState(true));
    client.emit(mock(JobEvent.class));
    verify(transport, times(0)).emit(any(JobEvent.class));

    when(circuitBreaker.currentState()).thenReturn(new CircuitBreakerState(false));
    client.emit(mock(JobEvent.class));
    verify(transport, times(1)).emit(any(JobEvent.class));
  }

  @Test
  void testCircuitBreakerForEmitDatasetEvent() {
    when(circuitBreaker.currentState()).thenReturn(new CircuitBreakerState(true));
    client.emit(mock(DatasetEvent.class));
    verify(transport, times(0)).emit(any(DatasetEvent.class));

    when(circuitBreaker.currentState()).thenReturn(new CircuitBreakerState(false));
    client.emit(mock(DatasetEvent.class));
    verify(transport, times(1)).emit(any(DatasetEvent.class));
  }
}
