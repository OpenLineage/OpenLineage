/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.client.dataset.namespace.resolver;

import org.apache.commons.lang3.StringUtils;

public class HostListNamespaceResolver implements DatasetNamespaceResolver {

  private final String resolvedName;
  private final HostListNamespaceResolverConfig config;

  public HostListNamespaceResolver(String resolvedName, HostListNamespaceResolverConfig config) {
    this.resolvedName = resolvedName;
    this.config = config;
  }

  @Override
  public String resolve(String namespace) {
    if (config.getHosts() == null) {
      return namespace;
    }

    if (StringUtils.isNotEmpty(config.getSchema())
        && !namespace.startsWith(config.getSchema() + "://")) {
      // schema configured but is not matching
      return namespace;
    }

    for (String host : config.getHosts()) {
      String resolved = replaceHost(namespace, host);
      if (resolved != null) {
        return resolved;
      }
    }
    return namespace;
  }

  /**
   * Replaces every whole-host occurrence of {@code host} in {@code namespace} with the resolved
   * name, or returns {@code null} when the namespace has no such host. A listed host matches only
   * as a complete host name: {@code host1} resolves {@code postgres://host1:5432} but not {@code
   * postgres://host10:5432} or {@code postgres://host1.company.com:5432}, which are different hosts
   * that merely contain the listed name. A trailing DNS root dot is part of the same host name, so
   * {@code host1.} in either the list or the namespace still resolves as {@code host1}.
   */
  private String replaceHost(String namespace, String listedHost) {
    if (StringUtils.isEmpty(listedHost)) {
      return null;
    }
    final String host = stripTrailingRootDot(listedHost);
    StringBuilder resolved = null;
    int copied = 0;
    int from = 0;
    while (true) {
      int index = StringUtils.indexOfIgnoreCase(namespace, host, from);
      if (index < 0) {
        break;
      }
      int end = index + host.length();
      int matchEnd = end;
      if (end < namespace.length()
          && namespace.charAt(end) == '.'
          && Character.isLetterOrDigit(host.charAt(host.length() - 1))
          && isHostBoundary(namespace, end + 1)) {
        // Trailing DNS root dot, e.g. kafka-prod13.company.com.:9092. It belongs to
        // this host, unlike the dot in host1.company.com, which is followed by a label.
        matchEnd = end + 1;
      }
      if (isHostBoundary(namespace, index - 1)
          && (matchEnd > end || isHostBoundary(namespace, end))) {
        if (resolved == null) {
          resolved = new StringBuilder();
        }
        resolved.append(namespace, copied, index).append(resolvedName);
        copied = matchEnd;
        from = matchEnd;
      } else {
        from = index + 1;
      }
    }
    if (resolved == null) {
      return null;
    }
    return resolved.append(namespace, copied, namespace.length()).toString();
  }

  private static String stripTrailingRootDot(String host) {
    if (host.length() > 1
        && host.charAt(host.length() - 1) == '.'
        && Character.isLetterOrDigit(host.charAt(host.length() - 2))) {
      return host.substring(0, host.length() - 1);
    }
    return host;
  }

  private static boolean isHostBoundary(String namespace, int index) {
    if (index < 0 || index >= namespace.length()) {
      return true;
    }
    char c = namespace.charAt(index);
    return !Character.isLetterOrDigit(c) && c != '-' && c != '.' && c != '_';
  }
}
