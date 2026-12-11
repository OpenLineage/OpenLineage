/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.client.transports;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.hc.core5.http.ContentType.APPLICATION_JSON;
import static org.apache.hc.core5.http.HttpHeaders.ACCEPT;
import static org.apache.hc.core5.http.HttpHeaders.AUTHORIZATION;
import static org.apache.hc.core5.http.HttpHeaders.CONTENT_ENCODING;
import static org.apache.hc.core5.http.HttpHeaders.CONTENT_TYPE;

import io.openlineage.client.OpenLineage;
import io.openlineage.client.OpenLineageClientException;
import io.openlineage.client.OpenLineageClientUtils;
import java.io.File;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.UnknownHostException;
import java.security.KeyManagementException;
import java.security.KeyStoreException;
import java.security.NoSuchAlgorithmException;
import java.security.UnrecoverableKeyException;
import java.security.cert.CertificateException;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;
import javax.annotation.Nullable;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLException;
import lombok.NonNull;
import lombok.ToString;
import lombok.experimental.Delegate;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.apache.hc.client5.http.SystemDefaultDnsResolver;
import org.apache.hc.client5.http.config.ConnectionConfig;
import org.apache.hc.client5.http.config.RequestConfig;
import org.apache.hc.client5.http.entity.GzipCompressingEntity;
import org.apache.hc.client5.http.impl.DefaultHttpRequestRetryStrategy;
import org.apache.hc.client5.http.impl.DefaultSchemePortResolver;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.HttpClientBuilder;
import org.apache.hc.client5.http.impl.io.DefaultHttpClientConnectionOperator;
import org.apache.hc.client5.http.impl.io.ManagedHttpClientConnectionFactory;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManager;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManagerBuilder;
import org.apache.hc.client5.http.impl.routing.DefaultProxyRoutePlanner;
import org.apache.hc.client5.http.impl.routing.SystemDefaultRoutePlanner;
import org.apache.hc.client5.http.io.DetachedSocketFactory;
import org.apache.hc.client5.http.io.HttpClientConnectionOperator;
import org.apache.hc.client5.http.ssl.DefaultClientTlsStrategy;
import org.apache.hc.client5.http.ssl.TlsSocketStrategy;
import org.apache.hc.client5.http.utils.DateUtils;
import org.apache.hc.core5.http.ClassicHttpResponse;
import org.apache.hc.core5.http.Header;
import org.apache.hc.core5.http.HttpEntity;
import org.apache.hc.core5.http.HttpHeaders;
import org.apache.hc.core5.http.HttpHost;
import org.apache.hc.core5.http.HttpRequest;
import org.apache.hc.core5.http.HttpResponse;
import org.apache.hc.core5.http.ParseException;
import org.apache.hc.core5.http.config.Registry;
import org.apache.hc.core5.http.config.RegistryBuilder;
import org.apache.hc.core5.http.io.SocketConfig;
import org.apache.hc.core5.http.io.entity.EntityUtils;
import org.apache.hc.core5.http.io.entity.StringEntity;
import org.apache.hc.core5.http.io.support.ClassicRequestBuilder;
import org.apache.hc.core5.http.protocol.HttpContext;
import org.apache.hc.core5.net.URIBuilder;
import org.apache.hc.core5.pool.PoolConcurrencyPolicy;
import org.apache.hc.core5.pool.PoolReusePolicy;
import org.apache.hc.core5.ssl.SSLContexts;
import org.apache.hc.core5.util.TimeValue;
import org.apache.hc.core5.util.Timeout;

@Slf4j
@ToString
public final class HttpTransport extends Transport {
  private static final String API_V1 = "/api/v1";
  private static final int DEFAULT_MAX_RETRIES = 1;
  private static final long DEFAULT_RETRY_INTERVAL_MILLIS = 1000L;
  private static final double DEFAULT_RETRY_INTERVAL_MULTIPLIER = 2.0d;
  private static final long DEFAULT_MAX_RETRY_INTERVAL_MILLIS = 60000L;

  /** Minimum Java version providing native Unix Domain Socket support (JEP 380). */
  private static final int MIN_JAVA_VERSION_FOR_UNIX_SOCKET = 16;

  private final CloseableHttpClient http;
  private final URI uri;
  private @Nullable final TokenProvider tokenProvider;

  private final Map<String, String> headers;
  private @Nullable final HttpConfig.Compression compression;

  public HttpTransport(@NonNull final HttpConfig httpConfig) {
    this(withTimeout(httpConfig), httpConfig);
  }

  private static CloseableHttpClient withTimeout(HttpConfig httpConfig) {
    int timeoutMs;
    if (httpConfig.getTimeoutInMillis() != null) {
      timeoutMs = httpConfig.getTimeoutInMillis();
    } else {
      // default one
      timeoutMs = 5000;
    }
    Timeout timeout = Timeout.ofMilliseconds(timeoutMs);

    // A unix:// URL means the target is a Unix Domain Socket endpoint (e.g. one exposed on a
    // Kubernetes node). Apache HttpClient can't dial a UDS directly, so build a client whose
    // connection socket factory tunnels over the socket; the request itself uses a placeholder
    // http://localhost URL (see getUri).
    if (isUnixSocket(httpConfig)) {
      return withUnixSocket(httpConfig, timeout);
    }

    PoolingHttpClientConnectionManagerBuilder connectionManagerBuilder =
        PoolingHttpClientConnectionManagerBuilder.create()
            .setDefaultSocketConfig(SocketConfig.custom().setSoTimeout(timeout).build())
            .setPoolConcurrencyPolicy(PoolConcurrencyPolicy.STRICT)
            .setConnPoolPolicy(PoolReusePolicy.LIFO)
            .setDefaultConnectionConfig(
                ConnectionConfig.custom()
                    .setSocketTimeout(timeout)
                    .setConnectTimeout(timeout)
                    .setTimeToLive(timeout)
                    .build());

    if (httpConfig.getSslContextConfig() != null) {
      SSLContext sslContext = getSSLContext(httpConfig.getSslContextConfig());
      if (sslContext != null) {
        log.info("SSLContext set up successfully");
        DefaultClientTlsStrategy tlsStrategy = new DefaultClientTlsStrategy(sslContext);
        connectionManagerBuilder.setTlsSocketStrategy(tlsStrategy);
      } else {
        log.warn("SSLContext configured but unable to set up");
      }
    }

    RequestConfig requestConfig =
        RequestConfig.custom()
            .setConnectionRequestTimeout(timeout)
            .setResponseTimeout(timeout)
            .build();

    HttpClientBuilder builder =
        HttpClientBuilder.create()
            .setDefaultRequestConfig(requestConfig)
            .setConnectionManager(connectionManagerBuilder.build())
            .setRetryStrategy(retryStrategy(httpConfig));

    // Proxy routing: explicit config takes precedence over JVM system properties
    // (-Dhttps.proxyHost / -Dhttps.proxyPort / -Dhttp.proxyHost / -Dhttp.proxyPort).
    HttpProxyConfig proxyConfig = httpConfig.getProxyConfig();
    if (proxyConfig != null && proxyConfig.getHost() != null) {
      int port = proxyConfig.getPort() != null ? proxyConfig.getPort() : 8080;
      HttpHost proxyHost = new HttpHost(proxyConfig.getHost(), port);
      log.info("HTTP transport using explicit proxy {}:{}", proxyConfig.getHost(), port);
      // Build a route planner that enforces the nonProxyHosts bypass list (if set).
      // Hosts matching any comma-separated pattern route directly; others go through the proxy.
      String nonProxyHosts = proxyConfig.getNonProxyHosts();
      builder.setRoutePlanner(new NonProxyHostsAwareRoutePlanner(proxyHost, nonProxyHosts));
    } else {
      // Honour -Dhttps.proxyHost / -Dhttp.proxyHost etc. set on the JVM.
      builder.setRoutePlanner(new SystemDefaultRoutePlanner(null));
    }

    return builder.build();
  }

  private static boolean isUnixSocket(HttpConfig httpConfig) {
    return httpConfig.getUrl() != null && "unix".equalsIgnoreCase(httpConfig.getUrl().getScheme());
  }

  /**
   * Unix Domain Socket support uses the JDK-native UDS APIs added in Java 16 (JEP 380). Fail fast
   * with an actionable message on older runtimes instead of a {@link NoClassDefFoundError} that
   * would otherwise be thrown when the isolated {@link TunnelingUnixSocket} class (which references
   * Java 16+ types) is loaded.
   */
  private static void ensureUnixSocketSupport() {
    if (javaMajorVersion() < MIN_JAVA_VERSION_FOR_UNIX_SOCKET) {
      throw new OpenLineageClientException(
          "A unix:// transport url requires Java 16 or later; it uses the JDK-native Unix Domain "
              + "Socket support (JEP 380). Detected Java "
              + System.getProperty("java.specification.version")
              + ". Use an http(s):// url or run on Java 16+.");
    }
  }

  private static int javaMajorVersion() {
    String spec = System.getProperty("java.specification.version");
    if (spec == null) {
      return 0;
    }
    // "1.8" -> 8 (Java 8 and earlier), "11"/"16"/"17" -> as-is (Java 9+).
    if (spec.startsWith("1.")) {
      spec = spec.substring(2);
    }
    int dot = spec.indexOf('.');
    if (dot >= 0) {
      spec = spec.substring(0, dot);
    }
    try {
      return Integer.parseInt(spec);
    } catch (NumberFormatException e) {
      return 0;
    }
  }

  private static CloseableHttpClient withUnixSocket(HttpConfig httpConfig, Timeout timeout) {
    ensureUnixSocketSupport();
    // url.getPath() of unix:///path/to/agent.socket -> /path/to/agent.socket
    File socketPath = new File(httpConfig.getUrl().getPath());

    // httpclient5 5.x drives socket creation through DetachedSocketFactory (the legacy
    // ConnectionSocketFactory registry is not consulted by the blocking connection operator).
    // Return a socket that ignores the placeholder TCP address and dials the UDS path instead.
    DetachedSocketFactory socketFactory = proxy -> new TunnelingUnixSocket(socketPath);
    // No TLS over the local socket, so an empty TLS strategy lookup is fine.
    Registry<TlsSocketStrategy> tlsStrategyRegistry =
        RegistryBuilder.<TlsSocketStrategy>create().build();
    HttpClientConnectionOperator connectionOperator =
        new DefaultHttpClientConnectionOperator(
            socketFactory,
            DefaultSchemePortResolver.INSTANCE,
            SystemDefaultDnsResolver.INSTANCE,
            tlsStrategyRegistry);

    PoolingHttpClientConnectionManager connectionManager =
        new PoolingHttpClientConnectionManager(
            connectionOperator,
            PoolConcurrencyPolicy.STRICT,
            PoolReusePolicy.LIFO,
            timeout,
            ManagedHttpClientConnectionFactory.INSTANCE);
    connectionManager.setDefaultSocketConfig(SocketConfig.custom().setSoTimeout(timeout).build());
    connectionManager.setDefaultConnectionConfig(
        ConnectionConfig.custom()
            .setSocketTimeout(timeout)
            .setConnectTimeout(timeout)
            .setTimeToLive(timeout)
            .build());

    RequestConfig requestConfig =
        RequestConfig.custom()
            .setConnectionRequestTimeout(timeout)
            .setResponseTimeout(timeout)
            .build();

    log.info("Using Unix Domain Socket transport for OpenLineage at {}", socketPath);
    return HttpClientBuilder.create()
        .setDefaultRequestConfig(requestConfig)
        .setConnectionManager(connectionManager)
        .setRetryStrategy(retryStrategy(httpConfig))
        .build();
  }

  private static ExponentialJitterRetryStrategy retryStrategy(HttpConfig httpConfig) {
    int maxRetries =
        httpConfig.getMaxRetries() != null ? httpConfig.getMaxRetries() : DEFAULT_MAX_RETRIES;
    long retryIntervalMillis =
        httpConfig.getRetryIntervalMillis() != null
            ? httpConfig.getRetryIntervalMillis()
            : DEFAULT_RETRY_INTERVAL_MILLIS;
    double retryIntervalMultiplier =
        httpConfig.getRetryIntervalMultiplier() != null
            ? httpConfig.getRetryIntervalMultiplier()
            : DEFAULT_RETRY_INTERVAL_MULTIPLIER;
    long maxRetryIntervalMillis =
        httpConfig.getMaxRetryIntervalMillis() != null
            ? httpConfig.getMaxRetryIntervalMillis()
            : DEFAULT_MAX_RETRY_INTERVAL_MILLIS;
    return new ExponentialJitterRetryStrategy(
        maxRetries, retryIntervalMillis, retryIntervalMultiplier, maxRetryIntervalMillis);
  }

  private static SSLContext getSSLContext(HttpSslContextConfig httpSslContextConfig) {
    if (httpSslContextConfig == null
        || httpSslContextConfig.getKeyStoreType() == null
        || httpSslContextConfig.getKeyStorePath() == null) {
      return null;
    }
    try {
      return SSLContexts.custom()
          .setKeyStoreType(httpSslContextConfig.getKeyStoreType())
          .loadKeyMaterial(
              new File(httpSslContextConfig.getKeyStorePath()),
              httpSslContextConfig.getStorePassword().toCharArray(),
              httpSslContextConfig.getKeyPassword().toCharArray())
          .build();
    } catch (NoSuchAlgorithmException
        | KeyManagementException
        | KeyStoreException
        | UnrecoverableKeyException
        | CertificateException
        | IOException e) {
      log.error("Error creating SSLContext: {}", e.getMessage());
      return null;
    }
  }

  public HttpTransport(
      @NonNull final CloseableHttpClient httpClient, @NonNull final HttpConfig httpConfig) {
    this.http = httpClient;
    try {
      this.uri = getUri(httpConfig);
    } catch (URISyntaxException e) {
      throw new OpenLineageClientException(e);
    }
    this.tokenProvider = httpConfig.getAuth();
    this.headers = httpConfig.getHeaders() != null ? httpConfig.getHeaders() : new HashMap<>();
    this.compression = httpConfig.getCompression();
  }

  private URI getUri(HttpConfig httpConfig) throws URISyntaxException {
    URI url = httpConfig.getUrl();
    if (url == null) {
      throw new OpenLineageClientException(
          "url can't be null, try setting transport.url in config");
    }
    // For a unix:// URL the path is the socket file, not the HTTP path — target a placeholder
    // http://localhost/<endpoint>; UnixDomainSocketConnectionSocketFactory tunnels it to the
    // socket.
    if (isUnixSocket(httpConfig)) {
      String endpoint =
          StringUtils.isNotBlank(httpConfig.getEndpoint())
              ? httpConfig.getEndpoint()
              : API_V1 + "/lineage";
      URIBuilder socketBuilder =
          new URIBuilder()
              .setScheme("http")
              .setHost("localhost")
              .setPath(endpoint.startsWith("/") ? endpoint : "/" + endpoint);
      if (httpConfig.getUrlParams() != null) {
        httpConfig.getUrlParams().entrySet().stream()
            .forEach(
                e ->
                    socketBuilder.addParameter(e.getKey().replace("url.param.", ""), e.getValue()));
      }
      return socketBuilder.build();
    }
    URIBuilder builder = new URIBuilder(url);
    if (StringUtils.isNotBlank(url.getPath())) {
      if (StringUtils.isNotBlank(httpConfig.getEndpoint())) {
        throw new OpenLineageClientException("You can't pass both uri and endpoint parameters.");
      }
    } else {
      String endpoint =
          StringUtils.isNotBlank(httpConfig.getEndpoint())
              ? httpConfig.getEndpoint()
              : API_V1 + "/lineage";
      builder.setPath(endpoint);
    }
    if (httpConfig.getUrlParams() != null) {
      httpConfig.getUrlParams().entrySet().stream()
          .forEach(e -> builder.addParameter(e.getKey().replace("url.param.", ""), e.getValue()));
    }
    return builder.build();
  }

  @Override
  public void emit(@NonNull OpenLineage.RunEvent runEvent) {
    emit(OpenLineageClientUtils.toJson(runEvent));
  }

  @Override
  public void emit(@NonNull OpenLineage.DatasetEvent datasetEvent) {
    emit(OpenLineageClientUtils.toJson(datasetEvent));
  }

  @Override
  public void emit(@NonNull OpenLineage.JobEvent jobEvent) {
    emit(OpenLineageClientUtils.toJson(jobEvent));
  }

  private void emit(String eventAsJson) {
    log.debug("POST event on URL {}", uri);
    try {
      ClassicRequestBuilder request = ClassicRequestBuilder.post(uri);
      setHeaders(request);
      setBody(request, eventAsJson);

      http.execute(
          request.build(),
          response -> {
            throwOnHttpError(response);
            return null;
          });
    } catch (IOException e) {
      throw new OpenLineageClientException(e);
    }
  }

  private void setBody(ClassicRequestBuilder request, String body) {
    HttpEntity entity = new StringEntity(body, APPLICATION_JSON);
    if (compression == HttpConfig.Compression.GZIP) {
      entity = new GzipCompressingEntity(entity);
    }
    request.setEntity(entity);
  }

  private void setHeaders(ClassicRequestBuilder request) {
    this.headers.forEach((key, value) -> request.setHeader(key, value));
    // set headers to accept json
    request.setHeader(ACCEPT, APPLICATION_JSON.toString());
    request.setHeader(CONTENT_TYPE, APPLICATION_JSON.toString());
    // if tokenProvider preset overwrite authorization
    if (tokenProvider != null) {
      request.addHeader(AUTHORIZATION, tokenProvider.getToken());
    }
    if (compression != null) {
      request.addHeader(CONTENT_ENCODING, compression.getContentEncoding());
    }
  }

  private void throwOnHttpError(@NonNull ClassicHttpResponse response)
      throws IOException, ParseException {
    final int code = response.getCode();
    HttpEntity entity = response.getEntity();
    String body = entity == null ? "" : EntityUtils.toString(entity, UTF_8);
    EntityUtils.consume(entity);
    if (code >= 400 && code < 600) { // non-2xx
      throw new HttpTransportResponseException(code, body);
    }
  }

  @Override
  public void close() throws IOException {
    http.close();
  }

  /**
   * @return an new {@link HttpTransport.Builder} object for building {@link HttpTransport}s.
   */
  public static Builder builder() {
    return new Builder();
  }

  /**
   * Builder for {@link HttpTransport} instances.
   *
   * <p>Usage:
   *
   * <pre>{@code
   * HttpTransport httpTransport = HttpTransport().builder()
   *   .url("http://localhost:5000")
   *   .build()
   * }</pre>
   *
   * @deprecated Use {@link HttpConfig} instead
   */
  @Deprecated
  public static final class Builder {
    private static final URI DEFAULT_OPENLINEAGE_URI =
        OpenLineageClientUtils.toUri("http://localhost:8080");

    private @Nullable CloseableHttpClient httpClient;

    @Delegate private final HttpConfig httpConfig = new HttpConfig();

    private Builder() {
      httpConfig.setUrl(DEFAULT_OPENLINEAGE_URI);
    }

    public Builder uri(@NonNull String urlAsString) {
      return uri(OpenLineageClientUtils.toUri(urlAsString));
    }

    public Builder uri(@NonNull String urlAsString, @NonNull Map<String, String> queryParams) {
      return uri(OpenLineageClientUtils.toUri(urlAsString), queryParams);
    }

    public Builder uri(@NonNull URI uri) {
      return uri(uri, Collections.emptyMap());
    }

    public Builder uri(@NonNull URI uri, @NonNull Map<String, String> queryParams) {
      try {
        final URIBuilder builder = new URIBuilder(uri);
        queryParams.forEach(builder::addParameter);
        httpConfig.setUrl(builder.build());
      } catch (URISyntaxException e) {
        throw new OpenLineageClientException(e);
      }
      return this;
    }

    public Builder http(@NonNull CloseableHttpClient httpClient) {
      this.httpClient = httpClient;
      return this;
    }

    public Builder tokenProvider(@Nullable TokenProvider tokenProvider) {
      httpConfig.setAuth(tokenProvider);
      return this;
    }

    public Builder apiKey(@Nullable String apiKey) {
      final ApiKeyTokenProvider apiKeyTokenProvider = new ApiKeyTokenProvider();
      apiKeyTokenProvider.setApiKey(apiKey);
      return tokenProvider(apiKeyTokenProvider);
    }

    /**
     * @return an {@link HttpTransport} object with the properties of this {@link
     *     HttpTransport.Builder}.
     */
    public HttpTransport build() {
      if (httpClient != null) {
        return new HttpTransport(httpClient, httpConfig);
      }
      return new HttpTransport(httpConfig);
    }
  }

  /**
   * A {@link DefaultProxyRoutePlanner} that skips the proxy for hosts matching a comma-separated
   * bypass list (e.g. {@code "localhost,*.internal"}).
   *
   * <p>Each pattern in the list is matched as a glob: a leading {@code *} matches any prefix. Host
   * comparison is case-insensitive. When {@code nonProxyHosts} is {@code null} or empty every
   * request is routed through the proxy.
   */
  private static final class NonProxyHostsAwareRoutePlanner extends DefaultProxyRoutePlanner {
    private final String[] nonProxyPatterns;

    NonProxyHostsAwareRoutePlanner(HttpHost proxy, @Nullable String nonProxyHosts) {
      super(proxy);
      if (nonProxyHosts != null && !nonProxyHosts.trim().isEmpty()) {
        String[] parts = nonProxyHosts.split(",");
        this.nonProxyPatterns = new String[parts.length];
        for (int i = 0; i < parts.length; i++) {
          this.nonProxyPatterns[i] = parts[i].trim().toLowerCase(java.util.Locale.ROOT);
        }
      } else {
        this.nonProxyPatterns = new String[0];
      }
    }

    @Override
    protected HttpHost determineProxy(
        HttpHost target, org.apache.hc.core5.http.protocol.HttpContext context)
        throws org.apache.hc.core5.http.HttpException {
      String host = target.getHostName().toLowerCase(java.util.Locale.ROOT);
      for (String pattern : nonProxyPatterns) {
        if (pattern.startsWith("*")) {
          if (host.endsWith(pattern.substring(1))) {
            return null; // direct connection
          }
        } else if (host.equals(pattern)) {
          return null; // direct connection
        }
      }
      return super.determineProxy(target, context);
    }
  }

  /**
   * Retries failed sends with exponential backoff and full jitter.
   *
   * <p>Retries 500, 502, 503 and 504 responses, and I/O errors such as a refused connection, a
   * reset or a timeout. The emitted POST is treated as idempotent: a duplicate lineage event is
   * better than a lost one.
   */
  static final class ExponentialJitterRetryStrategy extends DefaultHttpRequestRetryStrategy {
    private final long baseRetryIntervalMillis;
    private final double retryIntervalMultiplier;
    private final long maxRetryIntervalMillis;

    ExponentialJitterRetryStrategy(
        int maxRetries,
        long baseRetryIntervalMillis,
        double retryIntervalMultiplier,
        long maxRetryIntervalMillis) {
      super(
          maxRetries,
          // The wait is computed in getRetryInterval. The superclass also skips retrying when this
          // value exceeds the response timeout, so it must stay zero.
          TimeValue.ZERO_MILLISECONDS,
          // I/O errors NOT retried: retrying would fail the same way.
          Arrays.asList(UnknownHostException.class, SSLException.class),
          Arrays.asList(500, 502, 503, 504));
      this.baseRetryIntervalMillis = baseRetryIntervalMillis;
      this.retryIntervalMultiplier = retryIntervalMultiplier;
      this.maxRetryIntervalMillis = maxRetryIntervalMillis;
    }

    @Override
    public boolean retryRequest(
        HttpRequest request, IOException exception, int execCount, HttpContext context) {
      // A bare InterruptedIOException means the thread was interrupted, not that the server timed
      // out (timeouts are subclasses), so stop instead of retrying.
      if (exception.getClass() == InterruptedIOException.class
          || Thread.currentThread().isInterrupted()) {
        return false;
      }
      return super.retryRequest(request, exception, execCount, context);
    }

    @Override
    protected boolean handleAsIdempotent(final HttpRequest request) {
      return true;
    }

    @Override
    public TimeValue getRetryInterval(
        HttpRequest request, IOException exception, int execCount, HttpContext context) {
      return getExponentialBackoffWithJitter(
          baseRetryIntervalMillis, retryIntervalMultiplier, maxRetryIntervalMillis, execCount);
    }

    @Override
    public TimeValue getRetryInterval(HttpResponse response, int execCount, HttpContext context) {
      TimeValue retryAfter = getRetryAfterInterval(response);
      if (TimeValue.isPositive(retryAfter)) {
        // Never let the server hold the emitting thread longer than the configured maximum.
        return maxRetryIntervalMillis > 0 && retryAfter.toMilliseconds() > maxRetryIntervalMillis
            ? TimeValue.ofMilliseconds(maxRetryIntervalMillis)
            : retryAfter;
      }
      return getExponentialBackoffWithJitter(
          baseRetryIntervalMillis, retryIntervalMultiplier, maxRetryIntervalMillis, execCount);
    }

    static TimeValue getExponentialBackoffWithJitter(
        long baseRetryIntervalMillis,
        double retryIntervalMultiplier,
        long maxRetryIntervalMillis,
        int execCount) {
      if (baseRetryIntervalMillis <= 0
          || retryIntervalMultiplier <= 0
          || maxRetryIntervalMillis <= 0) {
        return TimeValue.ZERO_MILLISECONDS;
      }

      int retryNumber = Math.max(execCount - 1, 0);
      double exponentiatedDelay =
          baseRetryIntervalMillis * Math.pow(retryIntervalMultiplier, retryNumber);
      long cappedDelayMillis = (long) Math.min(exponentiatedDelay, maxRetryIntervalMillis);

      long jitteredDelay = ThreadLocalRandom.current().nextLong(cappedDelayMillis + 1);
      return TimeValue.ofMilliseconds(jitteredDelay);
    }

    static @Nullable TimeValue getRetryAfterInterval(HttpResponse response) {
      Header header = response.getFirstHeader(HttpHeaders.RETRY_AFTER);
      if (header == null) {
        return null;
      }

      String value = header.getValue();
      TimeValue retryAfter = null;
      try {
        retryAfter = TimeValue.ofSeconds(Long.parseLong(value));
      } catch (NumberFormatException ignore) {
        Instant retryAfterDate = DateUtils.parseStandardDate(value);
        if (retryAfterDate != null) {
          retryAfter =
              TimeValue.ofMilliseconds(retryAfterDate.toEpochMilli() - System.currentTimeMillis());
        }
      }
      return retryAfter;
    }
  }
}
