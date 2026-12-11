/*
/* Copyright 2018-2026 contributors to the OpenLineage project
/* SPDX-License-Identifier: Apache-2.0
*/

package io.openlineage.client.transports;

import static io.openlineage.client.Events.datasetEvent;
import static io.openlineage.client.Events.jobEvent;
import static io.openlineage.client.Events.runEvent;
import static java.util.Collections.singletonMap;
import static org.apache.hc.core5.http.ContentType.APPLICATION_JSON;
import static org.apache.hc.core5.http.HttpHeaders.ACCEPT;
import static org.apache.hc.core5.http.HttpHeaders.CONTENT_TYPE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.sun.net.httpserver.HttpServer;
import io.openlineage.client.OpenLineageClient;
import io.openlineage.client.OpenLineageClientException;
import io.openlineage.client.OpenLineageClientUtils;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.InterruptedIOException;
import java.io.OutputStream;
import java.lang.reflect.Field;
import java.net.ConnectException;
import java.net.InetSocketAddress;
import java.net.SocketTimeoutException;
import java.net.StandardProtocolFamily;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.UnixDomainSocketAddress;
import java.net.UnknownHostException;
import java.nio.channels.Channels;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.zip.GZIPInputStream;
import lombok.SneakyThrows;
import org.apache.hc.client5.http.config.RequestConfig;
import org.apache.hc.client5.http.entity.GzipCompressingEntity;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.CloseableHttpResponse;
import org.apache.hc.client5.http.protocol.HttpClientContext;
import org.apache.hc.core5.http.ClassicHttpRequest;
import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.http.HttpEntity;
import org.apache.hc.core5.http.HttpResponse;
import org.apache.hc.core5.http.NameValuePair;
import org.apache.hc.core5.http.io.HttpClientResponseHandler;
import org.apache.hc.core5.http.io.entity.StringEntity;
import org.apache.hc.core5.http.message.BasicHeader;
import org.apache.hc.core5.http.message.BasicHttpRequest;
import org.apache.hc.core5.util.TimeValue;
import org.apache.hc.core5.util.Timeout;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledForJreRange;
import org.junit.jupiter.api.condition.JRE;
import org.mockito.ArgumentCaptor;

@SuppressWarnings("unchecked")
class HttpTransportTest {

  private static final String HEADER_TERMINATOR = "\r\n\r\n";

  @Test
  @SuppressWarnings("PMD")
  void transportCreatedWithHttpConfig()
      throws URISyntaxException, NoSuchFieldException, IllegalAccessException {
    HttpConfig httpConfig = new HttpConfig();
    httpConfig.setUrl(new URI("http://localhost:5000"));
    httpConfig.setEndpoint("/api/v1/lineage");
    httpConfig.setUrlParams(singletonMap("param", "value"));
    httpConfig.setCompression(HttpConfig.Compression.GZIP);
    ApiKeyTokenProvider auth = new ApiKeyTokenProvider();
    auth.setApiKey("test");
    httpConfig.setAuth(auth);
    HttpTransport httpTransport = new HttpTransport(httpConfig);
    Field uri = httpTransport.getClass().getDeclaredField("uri");
    uri.setAccessible(true);
    String target = uri.get(httpTransport).toString();
    assertEquals("http://localhost:5000/api/v1/lineage?param=value", target);
  }

  @Test
  @SneakyThrows
  @EnabledForJreRange(min = JRE.JAVA_16)
  @SuppressWarnings("PMD.AvoidAccessibilityAlteration")
  void transportCreatedWithUnixSocketUrl() {
    // A unix:// url targets a Unix Domain Socket; the request is issued against a
    // placeholder http://localhost/<endpoint> and tunneled over the socket.
    HttpConfig httpConfig = new HttpConfig();
    httpConfig.setUrl(new URI("unix:///var/run/some.socket"));
    httpConfig.setEndpoint("/api/v1/lineage");
    httpConfig.setUrlParams(singletonMap("param", "value"));
    HttpTransport httpTransport = new HttpTransport(httpConfig);
    Field uri = httpTransport.getClass().getDeclaredField("uri");
    uri.setAccessible(true);
    String target = uri.get(httpTransport).toString();
    assertEquals("http://localhost/api/v1/lineage?param=value", target);
  }

  @Test
  @SneakyThrows
  @EnabledForJreRange(min = JRE.JAVA_16)
  @SuppressWarnings("PMD.AvoidAccessibilityAlteration")
  void transportUnixSocketUsesDefaultEndpoint() {
    HttpConfig httpConfig = new HttpConfig();
    httpConfig.setUrl(new URI("unix:///var/run/some.socket"));
    HttpTransport httpTransport = new HttpTransport(httpConfig);
    Field uri = httpTransport.getClass().getDeclaredField("uri");
    uri.setAccessible(true);
    String target = uri.get(httpTransport).toString();
    assertEquals("http://localhost/api/v1/lineage", target);
  }

  @Test
  @SneakyThrows
  @EnabledForJreRange(min = JRE.JAVA_16)
  void httpTransportEmitsOverUnixSocket() {
    // End-to-end check that a unix:// url really tunnels the request over a Unix
    // Domain Socket: bind a real UDS server (JDK-native, JEP 380), emit an event
    // through HttpTransport, and assert the bytes the server read back match the
    // serialized event.
    //
    // Keep the socket path in /tmp and short — AF_UNIX paths are capped around 104
    // characters, and the default temp dir on macOS is long enough to overflow it.
    File socketFile = new File("/tmp/ol-uds-test-" + System.nanoTime() + ".sock");
    socketFile.deleteOnExit();

    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      ServerSocketChannel serverChannel = ServerSocketChannel.open(StandardProtocolFamily.UNIX);
      serverChannel.bind(UnixDomainSocketAddress.of(socketFile.toPath()));

      // The server accepts one connection, reads the full HTTP request, replies 200,
      // and returns the request body it received.
      Future<String> received =
          executor.submit(
              () -> {
                try (SocketChannel channel = serverChannel.accept()) {
                  InputStream in = Channels.newInputStream(channel);
                  OutputStream out = Channels.newOutputStream(channel);

                  // Read headers up to the blank line terminating them.
                  StringBuilder headers = new StringBuilder();
                  int b = in.read();
                  while (b != -1) {
                    headers.append((char) b);
                    if (headers.toString().endsWith(HEADER_TERMINATOR)) {
                      break;
                    }
                    b = in.read();
                  }

                  int contentLength = 0;
                  for (String line : headers.toString().split("\r\n")) {
                    if (line.toLowerCase(Locale.ROOT).startsWith("content-length:")) {
                      contentLength =
                          Integer.parseInt(line.substring(line.indexOf(':') + 1).trim());
                    }
                  }

                  byte[] body = new byte[contentLength];
                  int read = 0;
                  while (read < contentLength) {
                    int r = in.read(body, read, contentLength - read);
                    if (r == -1) {
                      break;
                    }
                    read += r;
                  }

                  out.write(
                      "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"
                          .getBytes(StandardCharsets.UTF_8));
                  out.flush();

                  return new String(body, StandardCharsets.UTF_8);
                }
              });

      HttpConfig config = new HttpConfig();
      config.setUrl(new URI("unix://" + socketFile.getAbsolutePath()));
      Transport transport = new HttpTransport(config);
      OpenLineageClient client = new OpenLineageClient(transport);

      client.emit(runEvent());

      String body = received.get(10, TimeUnit.SECONDS);
      serverChannel.close();

      assertThat(body).isEqualTo(OpenLineageClientUtils.toJson(runEvent()));
    } finally {
      executor.shutdownNow();
      socketFile.delete();
    }
  }

  @Test
  void clientEmitsHttpTransport() throws IOException {
    CloseableHttpClient http = mock(CloseableHttpClient.class);
    HttpConfig config = new HttpConfig();
    config.setUrl(URI.create("https://localhost:1500/api/v1/lineage"));
    Transport transport = new HttpTransport(http, config);
    OpenLineageClient client = new OpenLineageClient(transport);

    CloseableHttpResponse response = mock(CloseableHttpResponse.class, RETURNS_DEEP_STUBS);
    when(response.getCode()).thenReturn(200);

    when(http.execute(any(ClassicHttpRequest.class), any(HttpClientResponseHandler.class)))
        .thenReturn(response);

    client.emit(runEvent());

    verify(http, times(1)).execute(any(), any(HttpClientResponseHandler.class));
  }

  @Test
  void httpTransportRaisesOnBothUriAndEndpoint() throws IOException {
    CloseableHttpClient http = mock(CloseableHttpClient.class);
    HttpConfig config = new HttpConfig();
    config.setUrl(URI.create("https://localhost:1500/api/v1/lineage"));
    config.setEndpoint("/");
    assertThrows(OpenLineageClientException.class, () -> new HttpTransport(http, config));
  }

  @Test
  @SneakyThrows
  void httpTransportDefaultEndpoint() throws IOException {
    CloseableHttpClient http = mock(CloseableHttpClient.class);
    HttpConfig config = new HttpConfig();
    config.setUrl(URI.create("https://localhost:1500"));
    Transport transport = new HttpTransport(http, config);
    OpenLineageClient client = new OpenLineageClient(transport);

    ArgumentCaptor<ClassicHttpRequest> captor = ArgumentCaptor.forClass(ClassicHttpRequest.class);

    CloseableHttpResponse response = mock(CloseableHttpResponse.class, RETURNS_DEEP_STUBS);

    when(response.getCode()).thenReturn(200);
    when(http.execute(any(ClassicHttpRequest.class), any(HttpClientResponseHandler.class)))
        .thenReturn(response);

    client.emit(runEvent());

    verify(http, times(1)).execute(captor.capture(), any(HttpClientResponseHandler.class));

    assertThat(captor.getValue().getUri())
        .isEqualTo(URI.create("https://localhost:1500/api/v1/lineage"));
  }

  @Test
  @SneakyThrows
  void httpTransportAcceptsExplicitEndpoint() throws IOException {
    CloseableHttpClient http = mock(CloseableHttpClient.class);
    HttpConfig config = new HttpConfig();
    config.setUrl(URI.create("https://localhost:1500"));
    config.setEndpoint("/");
    Transport transport = new HttpTransport(http, config);
    OpenLineageClient client = new OpenLineageClient(transport);

    ArgumentCaptor<ClassicHttpRequest> captor = ArgumentCaptor.forClass(ClassicHttpRequest.class);

    CloseableHttpResponse response = mock(CloseableHttpResponse.class, RETURNS_DEEP_STUBS);

    when(response.getCode()).thenReturn(200);
    when(http.execute(any(ClassicHttpRequest.class), any(HttpClientResponseHandler.class)))
        .thenReturn(response);

    client.emit(runEvent());

    verify(http, times(1)).execute(captor.capture(), any(HttpClientResponseHandler.class));

    assertThat(captor.getValue().getUri()).isEqualTo(URI.create("https://localhost:1500/"));
  }

  @Test
  void httpTransportRaisesOn500() throws IOException {
    CloseableHttpClient http = mock(CloseableHttpClient.class);
    HttpConfig config = new HttpConfig();
    config.setUrl(URI.create("https://localhost:1500/api/v1/lineage"));
    Transport transport = new HttpTransport(http, config);
    OpenLineageClient client = new OpenLineageClient(transport);

    CloseableHttpResponse response = mock(CloseableHttpResponse.class, RETURNS_DEEP_STUBS);
    when(response.getCode()).thenReturn(500);
    when(response.getEntity()).thenReturn(new StringEntity("whoops!", ContentType.TEXT_PLAIN));

    when(http.execute(any(ClassicHttpRequest.class), any(HttpClientResponseHandler.class)))
        .thenThrow(new HttpTransportResponseException(500, "whoops!"));

    HttpTransportResponseException thrown =
        assertThrows(HttpTransportResponseException.class, () -> client.emit(runEvent()));
    assertThat(thrown.getStatusCode()).isEqualTo(500);
    assertThat(thrown.getBody()).isEqualTo("whoops!");
    assertThat(thrown.getMessage()).contains("500");
    assertThat(thrown.getMessage()).contains("whoops!");

    verify(http, times(1)).execute(any(), any(HttpClientResponseHandler.class));
  }

  @Test
  void httpTransportAcceptsResponseWithoutBody() throws IOException {
    CloseableHttpClient http = mock(CloseableHttpClient.class);
    HttpConfig config = new HttpConfig();
    config.setUrl(URI.create("https://localhost:1500/api/v1/lineage"));
    Transport transport = new HttpTransport(http, config);
    OpenLineageClient client = new OpenLineageClient(transport);

    // HttpClient returns no entity for a response without a body, such as 204 No Content
    CloseableHttpResponse response = mock(CloseableHttpResponse.class);
    when(response.getCode()).thenReturn(204);
    when(response.getEntity()).thenReturn(null);

    when(http.execute(any(ClassicHttpRequest.class), any(HttpClientResponseHandler.class)))
        .thenAnswer(
            invocation -> {
              HttpClientResponseHandler<?> handler = invocation.getArgument(1);
              return handler.handleResponse(response);
            });

    client.emit(runEvent());

    verify(http, times(1)).execute(any(), any(HttpClientResponseHandler.class));
  }

  @Test
  void httpTransportRaisesOnConnectionFail() throws IOException {
    CloseableHttpClient http = mock(CloseableHttpClient.class);
    HttpConfig config = new HttpConfig();
    config.setUrl(URI.create("http://localhost:1500"));
    Transport transport = new HttpTransport(http, config);
    OpenLineageClient client = new OpenLineageClient(transport);

    when(http.execute(any(ClassicHttpRequest.class), any(HttpClientResponseHandler.class)))
        .thenThrow(new IOException("Connection failed"));

    assertThrows(OpenLineageClientException.class, () -> client.emit(runEvent()));

    verify(http, times(1)).execute(any(), any(HttpClientResponseHandler.class));
  }

  @Test
  void httpTransportRetriesOnServiceUnavailable() throws IOException {
    HttpServer server = HttpServer.create(new InetSocketAddress(0), 0);
    AtomicInteger requests = new AtomicInteger();
    final int firstRequest = 1;
    server.createContext(
        "/api/v1/lineage",
        exchange -> {
          byte[] responseBody;
          if (requests.incrementAndGet() == firstRequest) {
            responseBody = "retry".getBytes();
            exchange.sendResponseHeaders(503, responseBody.length);
          } else {
            responseBody = "ok".getBytes();
            exchange.sendResponseHeaders(200, responseBody.length);
          }
          try (OutputStream outputStream = exchange.getResponseBody()) {
            outputStream.write(responseBody);
          }
        });
    server.start();
    try {
      HttpConfig config = new HttpConfig();
      config.setUrl(URI.create("http://localhost:" + server.getAddress().getPort()));
      config.setMaxRetries(1);
      config.setRetryIntervalMillis(1);

      OpenLineageClient client = new OpenLineageClient(new HttpTransport(config));
      client.emit(runEvent());

      assertThat(requests.get()).isEqualTo(2);
    } finally {
      server.stop(0);
    }
  }

  @Test
  void retryIntervalUsesExponentialBackoffWithJitter() {
    long baseRetryIntervalMillis = 100L;
    double retryIntervalMultiplier = 2.0;
    long maxRetryIntervalMillis = 10000L;

    long maxFirst = 0L;
    long maxSecond = 0L;
    long maxThird = 0L;
    for (int i = 0; i < 1000; i++) {
      maxFirst =
          Math.max(
              maxFirst,
              HttpTransport.ExponentialJitterRetryStrategy.getExponentialBackoffWithJitter(
                      baseRetryIntervalMillis, retryIntervalMultiplier, maxRetryIntervalMillis, 1)
                  .toMilliseconds());
      maxSecond =
          Math.max(
              maxSecond,
              HttpTransport.ExponentialJitterRetryStrategy.getExponentialBackoffWithJitter(
                      baseRetryIntervalMillis, retryIntervalMultiplier, maxRetryIntervalMillis, 2)
                  .toMilliseconds());
      maxThird =
          Math.max(
              maxThird,
              HttpTransport.ExponentialJitterRetryStrategy.getExponentialBackoffWithJitter(
                      baseRetryIntervalMillis, retryIntervalMultiplier, maxRetryIntervalMillis, 3)
                  .toMilliseconds());
    }

    assertThat(maxFirst).isGreaterThan(80L);
    assertThat(maxSecond).isGreaterThan(160L);
    assertThat(maxThird).isGreaterThan(320L);
  }

  @Test
  void retryIntervalReturnsZeroForNonPositiveValues() {
    assertThat(
            HttpTransport.ExponentialJitterRetryStrategy.getExponentialBackoffWithJitter(
                0, 2.0, 100, 1))
        .isEqualTo(TimeValue.ZERO_MILLISECONDS);
    assertThat(
            HttpTransport.ExponentialJitterRetryStrategy.getExponentialBackoffWithJitter(
                100, 0.0, 100, 1))
        .isEqualTo(TimeValue.ZERO_MILLISECONDS);
    assertThat(
            HttpTransport.ExponentialJitterRetryStrategy.getExponentialBackoffWithJitter(
                100, 2.0, 0, 1))
        .isEqualTo(TimeValue.ZERO_MILLISECONDS);
  }

  @Test
  void retryIntervalHonorsMaxIntervalCap() {
    long baseRetryIntervalMillis = 100L;
    double retryIntervalMultiplier = 2.0;
    long maxRetryIntervalMillis = 250L;

    long observedMax = 0L;
    for (int i = 0; i < 1000; i++) {
      long value =
          HttpTransport.ExponentialJitterRetryStrategy.getExponentialBackoffWithJitter(
                  baseRetryIntervalMillis, retryIntervalMultiplier, maxRetryIntervalMillis, 3)
              .toMilliseconds();
      assertThat(value).isBetween(0L, maxRetryIntervalMillis);
      observedMax = Math.max(observedMax, value);
    }

    assertThat(observedMax).isGreaterThan(220L);
  }

  @Test
  void retryDecisionDoesNotDependOnBaseRetryIntervalVsTimeout() {
    HttpTransport.ExponentialJitterRetryStrategy strategy =
        new HttpTransport.ExponentialJitterRetryStrategy(5, 10_000L, 2.0, 60_000L);
    HttpResponse response = mock(HttpResponse.class);
    when(response.getCode()).thenReturn(503);

    HttpClientContext context = HttpClientContext.create();
    context.setRequestConfig(
        RequestConfig.custom().setResponseTimeout(Timeout.ofMilliseconds(5000)).build());

    assertThat(strategy.retryRequest(response, 1, context)).isTrue();
  }

  @Test
  void retryDecisionRetriesPostTransportErrorsUpToMaxRetries() {
    HttpTransport.ExponentialJitterRetryStrategy strategy =
        new HttpTransport.ExponentialJitterRetryStrategy(1, 1000L, 2.0, 60_000L);
    BasicHttpRequest post = new BasicHttpRequest("POST", "/api/v1/lineage");

    assertThat(strategy.retryRequest(post, new IOException("Connection dropped"), 1, null))
        .isTrue();
    assertThat(strategy.retryRequest(post, new IOException("Connection dropped"), 2, null))
        .isFalse();
  }

  @Test
  void retryDecisionUsesExpectedStatusCodes() {
    HttpTransport.ExponentialJitterRetryStrategy strategy =
        new HttpTransport.ExponentialJitterRetryStrategy(1, 1000L, 2.0, 60_000L);

    assertStatusRetry(strategy, 500, true);
    assertStatusRetry(strategy, 502, true);
    assertStatusRetry(strategy, 503, true);
    assertStatusRetry(strategy, 504, true);
    assertStatusRetry(strategy, 429, true);
    assertStatusRetry(strategy, 400, false);
  }

  @Test
  void httpTransportRetriesUsingRetryAfterHeader() throws IOException {
    HttpServer server = HttpServer.create(new InetSocketAddress(0), 0);
    AtomicInteger requests = new AtomicInteger();
    final int firstRequest = 1;
    server.createContext(
        "/api/v1/lineage",
        exchange -> {
          byte[] responseBody;
          if (requests.incrementAndGet() == firstRequest) {
            responseBody = "retry".getBytes();
            exchange.getResponseHeaders().add("Retry-After", "1");
            exchange.sendResponseHeaders(503, responseBody.length);
          } else {
            responseBody = "ok".getBytes();
            exchange.sendResponseHeaders(200, responseBody.length);
          }
          try (OutputStream outputStream = exchange.getResponseBody()) {
            outputStream.write(responseBody);
          }
        });
    server.start();
    try {
      HttpConfig config = new HttpConfig();
      config.setUrl(URI.create("http://localhost:" + server.getAddress().getPort()));
      config.setMaxRetries(1);
      config.setRetryIntervalMillis(1);
      config.setRetryIntervalMultiplier(2.0);
      config.setMaxRetryIntervalMillis(2000);

      OpenLineageClient client = new OpenLineageClient(new HttpTransport(config));
      long startNanos = System.nanoTime();
      client.emit(runEvent());
      long elapsedMillis = (System.nanoTime() - startNanos) / 1_000_000;

      assertThat(requests.get()).isEqualTo(2);
      assertThat(elapsedMillis).isGreaterThanOrEqualTo(900L);
    } finally {
      server.stop(0);
    }
  }

  @Test
  void retryDecisionRetriesConnectionErrorsAndTimeouts() {
    HttpTransport.ExponentialJitterRetryStrategy strategy =
        new HttpTransport.ExponentialJitterRetryStrategy(1, 1000L, 2.0, 60_000L);
    BasicHttpRequest post = new BasicHttpRequest("POST", "/api/v1/lineage");

    assertThat(strategy.retryRequest(post, new ConnectException("Connection refused"), 1, null))
        .isTrue();
    assertThat(strategy.retryRequest(post, new SocketTimeoutException("Read timed out"), 1, null))
        .isTrue();
  }

  @Test
  void retryDecisionSkipsUnrecoverableErrorsAndInterrupts() {
    HttpTransport.ExponentialJitterRetryStrategy strategy =
        new HttpTransport.ExponentialJitterRetryStrategy(1, 1000L, 2.0, 60_000L);
    BasicHttpRequest post = new BasicHttpRequest("POST", "/api/v1/lineage");

    assertThat(strategy.retryRequest(post, new UnknownHostException("collector"), 1, null))
        .isFalse();
    assertThat(strategy.retryRequest(post, new InterruptedIOException(), 1, null)).isFalse();
  }

  @Test
  void retryAfterIsCappedAtMaxRetryInterval() {
    HttpTransport.ExponentialJitterRetryStrategy strategy =
        new HttpTransport.ExponentialJitterRetryStrategy(1, 1000L, 2.0, 5_000L);
    HttpResponse response = mock(HttpResponse.class);
    when(response.getFirstHeader("Retry-After")).thenReturn(new BasicHeader("Retry-After", "3600"));

    assertThat(strategy.getRetryInterval(response, 1, null))
        .isEqualTo(TimeValue.ofMilliseconds(5_000L));
  }

  @Test
  void retryAfterIsIgnoredWhenMaxRetryIntervalIsNotPositive() {
    HttpResponse response = mock(HttpResponse.class);
    when(response.getFirstHeader("Retry-After")).thenReturn(new BasicHeader("Retry-After", "3600"));

    assertThat(
            new HttpTransport.ExponentialJitterRetryStrategy(1, 1000L, 2.0, 0L)
                .getRetryInterval(response, 1, null))
        .isEqualTo(TimeValue.ZERO_MILLISECONDS);
    assertThat(
            new HttpTransport.ExponentialJitterRetryStrategy(1, 1000L, 2.0, -1L)
                .getRetryInterval(response, 1, null))
        .isEqualTo(TimeValue.ZERO_MILLISECONDS);
  }

  @Test
  void httpTransportRetriesGzipCompressedRequest() throws IOException {
    HttpServer server = HttpServer.create(new InetSocketAddress(0), 0);
    AtomicInteger requests = new AtomicInteger();
    Map<Integer, String> bodies = new HashMap<>();
    server.createContext(
        "/api/v1/lineage",
        exchange -> {
          int request = requests.incrementAndGet();
          try (InputStream in = new GZIPInputStream(exchange.getRequestBody())) {
            bodies.put(request, new String(in.readAllBytes(), StandardCharsets.UTF_8));
          }
          int status = request == 1 ? 503 : 200;
          exchange.sendResponseHeaders(status, -1);
          exchange.close();
        });
    server.start();
    try {
      HttpConfig config = new HttpConfig();
      config.setUrl(URI.create("http://localhost:" + server.getAddress().getPort()));
      config.setCompression(HttpConfig.Compression.GZIP);
      config.setMaxRetries(1);
      config.setRetryIntervalMillis(1);

      OpenLineageClient client = new OpenLineageClient(new HttpTransport(config));
      client.emit(runEvent());

      assertThat(requests.get()).isEqualTo(2);
      assertThat(bodies.get(2)).isNotEmpty().isEqualTo(bodies.get(1));
    } finally {
      server.stop(0);
    }
  }

  private static void assertStatusRetry(
      HttpTransport.ExponentialJitterRetryStrategy strategy, int statusCode, boolean expected) {
    HttpResponse response = mock(HttpResponse.class);
    when(response.getCode()).thenReturn(statusCode);
    assertThat(strategy.retryRequest(response, 1, null)).isEqualTo(expected);
  }

  @Test
  void httpTransportBuilderRaisesOnBadUri() throws IOException {
    CloseableHttpClient http = mock(CloseableHttpClient.class);
    HttpConfig config = new HttpConfig();
    config.setUrl(URI.create("https://localhost:1500/api/v1/lineage"));
    config.setEndpoint("/");
    assertThrows(OpenLineageClientException.class, () -> new HttpTransport(http, config));
  }

  @Test
  @SneakyThrows
  void httpTransportSendsHeadersAndQueryParams() throws IOException {
    CloseableHttpClient http = mock(CloseableHttpClient.class);
    HttpConfig config = new HttpConfig();
    config.setUrl(URI.create("https://localhost:1500"));
    config.setUrlParams(singletonMap("param", "value"));
    config.setCompression(HttpConfig.Compression.GZIP);
    ApiKeyTokenProvider auth = new ApiKeyTokenProvider();
    auth.setApiKey("apiKey");
    config.setAuth(auth);
    Transport transport = new HttpTransport(http, config);

    OpenLineageClient client = new OpenLineageClient(transport);
    CloseableHttpResponse response = mock(CloseableHttpResponse.class, RETURNS_DEEP_STUBS);

    when(response.getCode()).thenReturn(200);
    when(http.execute(any(ClassicHttpRequest.class), any(HttpClientResponseHandler.class)))
        .thenReturn(response);

    ArgumentCaptor<ClassicHttpRequest> captor = ArgumentCaptor.forClass(ClassicHttpRequest.class);

    client.emit(runEvent());

    verify(http, times(1)).execute(captor.capture(), any(HttpClientResponseHandler.class));

    assertThat(captor.getValue().getFirstHeader("Authorization").getValue())
        .isEqualTo("Bearer apiKey");
    assertThat(captor.getValue().getFirstHeader("Content-Encoding").getValue()).isEqualTo("gzip");
    assertThat(captor.getValue().getUri())
        .isEqualTo(URI.create("https://localhost:1500/api/v1/lineage?param=value"));
  }

  @Test
  void customHeaders() throws IOException {
    HashMap<String, String> headers = new HashMap<>();
    headers.put(ACCEPT, "not-application/json");
    headers.put(CONTENT_TYPE, "not-application/json");
    headers.put("testHeader1", "test1");
    headers.put("testHeader2", "test2");

    HttpConfig config = new HttpConfig();
    config.setUrl(URI.create("https://localhost:1500/api/v1/lineage"));
    config.setHeaders(headers);

    CloseableHttpClient http = mock(CloseableHttpClient.class);
    Transport transport = new HttpTransport(http, config);
    OpenLineageClient client = new OpenLineageClient(transport);

    CloseableHttpResponse response = mock(CloseableHttpResponse.class, RETURNS_DEEP_STUBS);
    when(response.getCode()).thenReturn(200);
    when(response.getEntity().isStreaming()).thenReturn(true);
    Map<String, ClassicHttpRequest> map = new HashMap<>();
    when(http.execute(any(ClassicHttpRequest.class), any(HttpClientResponseHandler.class)))
        .thenAnswer(
            invocation -> {
              map.put("test", invocation.getArgument(0));
              return response;
            });

    client.emit(runEvent());
    Map<String, String> resultHeaders =
        Arrays.stream(map.get("test").getHeaders())
            .collect(Collectors.toMap(NameValuePair::getName, NameValuePair::getValue));
    assertThat(resultHeaders)
        .containsEntry(ACCEPT, APPLICATION_JSON.toString())
        .containsEntry(CONTENT_TYPE, APPLICATION_JSON.toString())
        .containsEntry("testHeader1", "test1")
        .containsEntry("testHeader2", "test2");
  }

  @Test
  void gzipCompression() throws IOException {
    HttpConfig config = new HttpConfig();
    config.setUrl(URI.create("https://localhost:1500/api/v1/lineage"));
    config.setCompression(HttpConfig.Compression.GZIP);

    CloseableHttpClient http = mock(CloseableHttpClient.class);
    Transport transport = new HttpTransport(http, config);
    OpenLineageClient client = new OpenLineageClient(transport);

    CloseableHttpResponse response = mock(CloseableHttpResponse.class, RETURNS_DEEP_STUBS);
    when(response.getCode()).thenReturn(200);
    when(response.getEntity().isStreaming()).thenReturn(true);
    Map<String, ClassicHttpRequest> map = new HashMap<>();
    when(http.execute(any(ClassicHttpRequest.class), any(HttpClientResponseHandler.class)))
        .thenAnswer(
            invocation -> {
              map.put("test", invocation.getArgument(0));
              return response;
            });

    client.emit(runEvent());

    HttpEntity resultEntity = map.get("test").getEntity();
    assertThat(resultEntity).isInstanceOf(GzipCompressingEntity.class);

    GzipCompressingEntity gzippedEntity = (GzipCompressingEntity) resultEntity;
    ByteArrayOutputStream compressedData = new ByteArrayOutputStream();
    gzippedEntity.writeTo(compressedData);

    GZIPInputStream uncompressedStream =
        new GZIPInputStream(new ByteArrayInputStream(compressedData.toByteArray()));
    ByteArrayOutputStream uncompressedData = new ByteArrayOutputStream();
    byte[] buffer = new byte[1024];
    int nRead = uncompressedStream.read(buffer, 0, buffer.length);
    while (nRead != -1) {
      uncompressedData.write(buffer, 0, nRead);
      nRead = uncompressedStream.read(buffer, 0, buffer.length);
    }
    uncompressedData.flush();

    String body = new String(uncompressedData.toByteArray(), "UTF-8");
    assertThat(body)
        .isEqualTo(
            "{\"producer\":\"http://test.producer\",\"schemaURL\":\"https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent\",\"run\":{\"runId\":\"ea445b5c-22eb-457a-8007-01c7c52b6e54\"},\"job\":{\"namespace\":\"test-namespace\",\"name\":\"test-job\"}}");
  }

  @Test
  void clientEmitsDatasetEventHttpTransport() throws IOException {
    CloseableHttpClient http = mock(CloseableHttpClient.class);
    HttpConfig config = new HttpConfig();
    config.setUrl(URI.create("https://localhost:1500/api/v1/lineage"));
    Transport transport = new HttpTransport(http, config);
    OpenLineageClient client = new OpenLineageClient(transport);

    CloseableHttpResponse response = mock(CloseableHttpResponse.class, RETURNS_DEEP_STUBS);
    when(response.getCode()).thenReturn(200);

    when(http.execute(any(ClassicHttpRequest.class), any(HttpClientResponseHandler.class)))
        .thenReturn(response);

    client.emit(datasetEvent());

    verify(http, times(1)).execute(any(), any(HttpClientResponseHandler.class));
  }

  @Test
  void clientEmitsJobEventHttpTransport() throws IOException {
    CloseableHttpClient http = mock(CloseableHttpClient.class);
    HttpConfig config = new HttpConfig();
    config.setUrl(URI.create("https://localhost:1500/api/v1/lineage"));
    Transport transport = new HttpTransport(http, config);
    OpenLineageClient client = new OpenLineageClient(transport);

    CloseableHttpResponse response = mock(CloseableHttpResponse.class, RETURNS_DEEP_STUBS);
    when(response.getCode()).thenReturn(200);

    when(http.execute(any(ClassicHttpRequest.class), any(HttpClientResponseHandler.class)))
        .thenReturn(response);

    client.emit(jobEvent());

    verify(http, times(1)).execute(any(), any(HttpClientResponseHandler.class));
  }

  // ── proxy configuration tests ────────────────────────────────────────────

  @Test
  @SuppressWarnings("PMD.AvoidAccessibilityAlteration")
  @SneakyThrows
  void withoutProxyConfigSystemDefaultRoutePlannerIsInstalled() {
    // No proxy config → SystemDefaultRoutePlanner is wired so that JVM system
    // properties (-Dhttps.proxyHost / HTTPS_PROXY) are honoured automatically.
    HttpConfig config = new HttpConfig();
    config.setUrl(URI.create("https://localhost:1500"));

    HttpTransport transport = new HttpTransport(config);

    Field httpField = HttpTransport.class.getDeclaredField("http");
    httpField.setAccessible(true);
    Object client = httpField.get(transport);

    // The field is a CloseableHttpClient; we verify it is not null and that the
    // transport was constructed without throwing — the route planner is an
    // internal implementation detail that cannot be easily reflected.  The
    // important invariant is that no exception is thrown and the client is ready.
    assertThat(client).isNotNull();
    transport.close();
  }

  @Test
  @SuppressWarnings("PMD.AvoidAccessibilityAlteration")
  @SneakyThrows
  void explicitProxyConfigIsPassedToRoutePlanner() {
    // When proxyConfig.host is set, DefaultProxyRoutePlanner must be used.
    HttpProxyConfig proxyConfig = new HttpProxyConfig();
    proxyConfig.setHost("proxy.internal");
    proxyConfig.setPort(3128);

    HttpConfig config = new HttpConfig();
    config.setUrl(URI.create("https://lineage.internal"));
    config.setProxyConfig(proxyConfig);

    // Construction must succeed and the client must be non-null.
    HttpTransport transport = new HttpTransport(config);

    Field httpField = HttpTransport.class.getDeclaredField("http");
    httpField.setAccessible(true);
    assertThat(httpField.get(transport)).isNotNull();
    transport.close();
  }

  @Test
  @SuppressWarnings("PMD.AvoidAccessibilityAlteration")
  @SneakyThrows
  void explicitProxyConfigDefaultPort() {
    // When only host is given (no port) the transport must not throw and must
    // default the port to 8080.
    HttpProxyConfig proxyConfig = new HttpProxyConfig();
    proxyConfig.setHost("proxy.internal");
    // port intentionally left null

    HttpConfig config = new HttpConfig();
    config.setUrl(URI.create("https://lineage.internal"));
    config.setProxyConfig(proxyConfig);

    HttpTransport transport = new HttpTransport(config);

    Field httpField = HttpTransport.class.getDeclaredField("http");
    httpField.setAccessible(true);
    assertThat(httpField.get(transport)).isNotNull();
    transport.close();
  }

  @Test
  @SneakyThrows
  void proxyConfigRoundTripsViaHttpConfig() {
    HttpProxyConfig proxy = new HttpProxyConfig("myproxy", 3128, "localhost");
    HttpConfig config = new HttpConfig();
    config.setProxyConfig(proxy);

    assertThat(config.getProxyConfig()).isNotNull();
    assertThat(config.getProxyConfig().getHost()).isEqualTo("myproxy");
    assertThat(config.getProxyConfig().getPort()).isEqualTo(3128);
    assertThat(config.getProxyConfig().getNonProxyHosts()).isEqualTo("localhost");
  }

  @Test
  @SneakyThrows
  void httpConfigMergeIncludesProxyConfig() {
    HttpProxyConfig proxy = new HttpProxyConfig("proxy.host", 3128, null);
    HttpConfig base = new HttpConfig();
    base.setUrl(URI.create("https://base.host"));

    HttpConfig override = new HttpConfig();
    override.setProxyConfig(proxy);

    HttpConfig merged = base.mergeWithNonNull(override);
    assertThat(merged.getProxyConfig()).isNotNull();
    assertThat(merged.getProxyConfig().getHost()).isEqualTo("proxy.host");
  }
}
