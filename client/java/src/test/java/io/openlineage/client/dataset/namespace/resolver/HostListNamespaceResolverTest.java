/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/
package io.openlineage.client.dataset.namespace.resolver;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Arrays;
import java.util.Collections;
import org.junit.jupiter.api.Test;

class HostListNamespaceResolverTest {

  HostListNamespaceResolver resolver =
      new HostListNamespaceResolver(
          "cluster", new HostListNamespaceResolverConfig(Arrays.asList("host1", "host2"), null));

  @Test
  void testHostNotOnList() {
    assertThat(resolver.resolve("postgres://host3:5432")).isEqualTo("postgres://host3:5432");
  }

  @Test
  void testHostOnTheList() {
    assertThat(resolver.resolve("postgres://host2:5432")).isEqualTo("postgres://cluster:5432");
  }

  @Test
  void testHostOnTheListWithDifferentSchema() {
    resolver =
        new HostListNamespaceResolver(
            "cluster",
            new HostListNamespaceResolverConfig(Arrays.asList("host1", "host2"), "kafka"));
    assertThat(resolver.resolve("postgres://host2:5432")).isEqualTo("postgres://host2:5432");
  }

  @Test
  void testHostOnTheListWithSameSchema() {
    resolver =
        new HostListNamespaceResolver(
            "cluster",
            new HostListNamespaceResolverConfig(Arrays.asList("host1", "host2"), "postgres"));
    assertThat(resolver.resolve("postgres://host2:5432")).isEqualTo("postgres://cluster:5432");
  }

  @Test
  void testHostOnTheListWithDifferentCase() {
    assertThat(resolver.resolve("postgres://HOST1:5432")).isEqualTo("postgres://cluster:5432");
  }

  @Test
  void testHostThatOnlyStartsWithListedHostIsNotResolved() {
    assertThat(resolver.resolve("postgres://host10:5432")).isEqualTo("postgres://host10:5432");
    assertThat(resolver.resolve("host10")).isEqualTo("host10");
  }

  @Test
  void testHostThatOnlyEndsWithListedHostIsNotResolved() {
    assertThat(resolver.resolve("postgres://myhost1:5432")).isEqualTo("postgres://myhost1:5432");
  }

  @Test
  void testListedHostAsSubdomainLabelIsNotResolved() {
    assertThat(resolver.resolve("postgres://host1.company.com:5432"))
        .isEqualTo("postgres://host1.company.com:5432");
    assertThat(resolver.resolve("postgres://host1.company.com.:5432"))
        .isEqualTo("postgres://host1.company.com.:5432");
    assertThat(resolver.resolve("postgres://db.host1:5432")).isEqualTo("postgres://db.host1:5432");
  }

  @Test
  void testListedFullDomainNameStillResolves() {
    HostListNamespaceResolver fqdnResolver =
        new HostListNamespaceResolver(
            "kafka-prod",
            new HostListNamespaceResolverConfig(
                Collections.singletonList("kafka-prod13.company.com"), "kafka"));
    assertThat(fqdnResolver.resolve("kafka://kafka-prod13.company.com:9092"))
        .isEqualTo("kafka://kafka-prod:9092");
  }

  @Test
  void testTrailingRootDotInNamespaceStillResolves() {
    HostListNamespaceResolver fqdnResolver =
        new HostListNamespaceResolver(
            "kafka-prod",
            new HostListNamespaceResolverConfig(
                Collections.singletonList("kafka-prod13.company.com"), "kafka"));
    assertThat(fqdnResolver.resolve("kafka://kafka-prod13.company.com.:9092"))
        .isEqualTo("kafka://kafka-prod:9092");
    assertThat(resolver.resolve("postgres://host1.:5432")).isEqualTo("postgres://cluster:5432");
  }

  @Test
  void testTrailingRootDotInListedHostStillResolves() {
    HostListNamespaceResolver fqdnResolver =
        new HostListNamespaceResolver(
            "kafka-prod",
            new HostListNamespaceResolverConfig(
                Collections.singletonList("kafka-prod13.company.com."), "kafka"));
    assertThat(fqdnResolver.resolve("kafka://kafka-prod13.company.com:9092"))
        .isEqualTo("kafka://kafka-prod:9092");
    assertThat(fqdnResolver.resolve("kafka://kafka-prod13.company.com.:9092"))
        .isEqualTo("kafka://kafka-prod:9092");
  }

  @Test
  void testMultiHostNamespaceResolvesFirstListedHostOnly() {
    assertThat(resolver.resolve("kafka://host1:9092,host2:9092"))
        .isEqualTo("kafka://cluster:9092,host2:9092");
  }

  @Test
  void testEmptyHostInListIsIgnored() {
    HostListNamespaceResolver emptyHostResolver =
        new HostListNamespaceResolver(
            "cluster", new HostListNamespaceResolverConfig(Arrays.asList("", "host1"), null));
    assertThat(emptyHostResolver.resolve("postgres://host3:5432"))
        .isEqualTo("postgres://host3:5432");
    assertThat(emptyHostResolver.resolve("postgres://host1:5432"))
        .isEqualTo("postgres://cluster:5432");
  }

  @Test
  void testOverlappingOccurrencesAreNotResolvedTwice() {
    HostListNamespaceResolver ipv6Resolver =
        new HostListNamespaceResolver(
            "cluster", new HostListNamespaceResolverConfig(Collections.singletonList("::"), null));
    assertThat(ipv6Resolver.resolve("postgres://[::]/:::"))
        .isEqualTo("postgres://[cluster]/cluster:");
  }

  @Test
  void testResolveWhenNoHostsProvided() {
    assertThat(
            new HostListNamespaceResolver(
                    "cluster", new HostListNamespaceResolverConfig(Collections.emptyList(), null))
                .resolve("postgres://host3:5432"))
        .isEqualTo("postgres://host3:5432");
  }
}
