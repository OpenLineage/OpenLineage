/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.client.transports;

import com.fasterxml.jackson.annotation.JsonProperty;
import io.openlineage.client.MergeConfig;
import java.net.URI;
import java.util.Map;
import javax.annotation.Nullable;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import lombok.ToString;

@NoArgsConstructor
@AllArgsConstructor
@ToString
public final class HttpConfig implements TransportConfig, MergeConfig<HttpConfig> {
  @AllArgsConstructor
  @Getter
  public enum Compression {
    @JsonProperty("gzip")
    GZIP("gzip");

    private final String contentEncoding;
  }

  @Getter @Setter private URI url;
  @Getter @Setter private @Nullable String endpoint;

  @Getter @Setter private @Nullable Integer timeoutInMillis;

  @JsonProperty(access = JsonProperty.Access.WRITE_ONLY)
  @Getter
  @Setter
  private @Nullable TokenProvider auth;

  @JsonProperty(access = JsonProperty.Access.WRITE_ONLY)
  @Getter
  @Setter
  private @Nullable Map<String, String> urlParams;

  @JsonProperty(access = JsonProperty.Access.WRITE_ONLY)
  @Getter
  @Setter
  private @Nullable Map<String, String> headers;

  @Getter @Setter private @Nullable Compression compression;

  @JsonProperty("sslContext")
  @Getter
  @Setter
  private @Nullable HttpSslContextConfig sslContextConfig;

  @JsonProperty("proxy")
  @Getter
  @Setter
  private @Nullable HttpProxyConfig proxyConfig;

  @JsonProperty("maxRetries")
  @Getter
  @Setter
  private @Nullable Integer maxRetries;

  @JsonProperty("retryIntervalMillis")
  @Getter
  @Setter
  private @Nullable Integer retryIntervalMillis;

  @JsonProperty("retryIntervalMultiplier")
  @Getter
  @Setter
  private @Nullable Double retryIntervalMultiplier;

  @JsonProperty("maxRetryIntervalMillis")
  @Getter
  @Setter
  private @Nullable Integer maxRetryIntervalMillis;

  @Override
  public HttpConfig mergeWithNonNull(HttpConfig other) {
    return new HttpConfig(
        mergePropertyWith(url, other.url),
        mergePropertyWith(endpoint, other.endpoint),
        mergePropertyWith(timeoutInMillis, other.timeoutInMillis),
        mergePropertyWith(auth, other.auth),
        mergePropertyWith(urlParams, other.urlParams),
        mergePropertyWith(headers, other.headers),
        mergePropertyWith(compression, other.compression),
        mergePropertyWith(sslContextConfig, other.sslContextConfig),
        mergePropertyWith(proxyConfig, other.proxyConfig),
        mergePropertyWith(maxRetries, other.maxRetries),
        mergePropertyWith(retryIntervalMillis, other.retryIntervalMillis),
        mergePropertyWith(retryIntervalMultiplier, other.retryIntervalMultiplier),
        mergePropertyWith(maxRetryIntervalMillis, other.maxRetryIntervalMillis));
  }
}
