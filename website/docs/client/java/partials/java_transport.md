import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

**Tip:** See current list of [all supported transports](https://github.com/OpenLineage/OpenLineage/tree/main/client/java/src/main/java/io/openlineage/client/transports).

### [HTTP](https://github.com/OpenLineage/OpenLineage/tree/main/client/java/src/main/java/io/openlineage/client/transports/HttpTransport.java)

Allows sending events to HTTP endpoint, using [ApacheHTTPClient](https://hc.apache.org/index.html).

#### Configuration

- `type` - string, must be `"http"`. Required.
- `url` - string, base url for HTTP requests. Required. A `unix://` url (e.g. `unix:///var/run/some.socket`) sends events over a Unix Domain Socket instead of TCP (**requires Java 16 or later**) — see [Unix Domain Socket](#unix-domain-socket) below.
- `endpoint` - string specifying the endpoint to which events are sent, appended to `url`. Optional, default: `/api/v1/lineage`.
- `urlParams` - dictionary specifying query parameters send in HTTP requests. Optional.
- `timeoutInMillis` - integer specifying timeout (in milliseconds) value used while connecting to server. Optional, default: `5000`.
- `auth` - dictionary specifying authentication options. Optional, by default no authorization is used. If set, requires the `type` property.
  - `type` - string specifying value for one of the out-of-the-box available authentication methods (`api_key`, `jwt` or `oauth2`), or the fully qualified class name of your TokenProvider. Required if `auth` is provided.
  - Configuration options for `api_key` authentication: 
     - `apiKey` - string setting the Authentication HTTP header as the Bearer. Required if `type` is `api_key`.
  - Configuration options for `jwt` authentication are documented in the [JWT Token Provider](#jwt-token-provider) section.
  - Configuration options for `oauth2` authentication are documented in the [OAuth2 Token Provider](#oauth2-token-provider) section.
- `headers` - dictionary specifying HTTP request headers. Optional.
- `compression` - string, name of algorithm used by HTTP client to compress request body. Optional, default value `null`, allowed values: `gzip`. Added in v1.13.0.
- `proxy` - dictionary specifying outbound proxy settings. Optional. When omitted, JVM system properties (`-Dhttps.proxyHost` / `-Dhttps.proxyPort`) and the `HTTPS_PROXY` environment variable are honoured automatically — see [Proxy](#proxy) below.
  - `host` - string, proxy host name or IP address. Required if `proxy` is set.
  - `port` - integer, proxy port. Optional, default: `8080`.
  - `nonProxyHosts` - string, comma-separated list of host patterns that bypass the proxy (e.g. `"localhost,*.internal"`). Optional.
- `maxRetries` - integer, how many times a failed request is retried. Optional, default: `1`. Set to `0` to disable retries. Added in v1.57.0.
- `retryIntervalMillis` - integer, base wait (in milliseconds) before the first retry. Optional, default: `1000`. Added in v1.57.0.
- `retryIntervalMultiplier` - number, factor the wait grows by on each next retry. Optional, default: `2.0`. Added in v1.57.0.
- `maxRetryIntervalMillis` - integer, upper limit (in milliseconds) for a single wait, including one requested by a `Retry-After` header. Optional, default: `60000`. Added in v1.57.0.

#### Behavior

Events are serialized to JSON, and then are send as HTTP POST request with `Content-Type: application/json`.

Failed requests are retried up to `maxRetries` times. A request is retried when the server responds with `429`, `500`, `502`, `503` or `504`,
or when it fails with an I/O error such as a refused connection, a reset connection or a timeout. Unknown hosts, TLS errors and an interrupted emitting thread are not retried.
Retrying can deliver the same event twice; consumers are expected to tolerate duplicates.

The wait before retry `n` is chosen as follows:

- If the response carries a `Retry-After` header with a positive value (seconds or an HTTP date), the wait is that value, limited to `maxRetryIntervalMillis`. A zero or negative `maxRetryIntervalMillis` makes this wait zero.
- Otherwise (no response, or a missing, invalid, zero or past `Retry-After`), the wait is a random value between `0` and `min(retryIntervalMillis * retryIntervalMultiplier^(n-1), maxRetryIntervalMillis)`. If any of these three settings is zero or negative, this wait is zero.

#### Unix Domain Socket

:::info Requires Java 16 or later
Unix Domain Socket support uses the JDK-native UDS APIs introduced in Java 16 ([JEP 380](https://openjdk.org/jeps/380)).
It is available only when running on **Java 16 or later**. On an older JVM, configuring a `unix://`
url fails fast with a clear error, while `http(s)://` urls keep working on every supported Java version.
:::

When `url` uses the `unix://` scheme, the transport sends events over a Unix Domain Socket
instead of a TCP connection. This is useful when the collector is reachable only through a
local socket — for example a sidecar or daemon exposing an HTTP endpoint over a socket on a
Kubernetes node.

The path component of the URL is the socket path (`unix:///var/run/some.socket` →
`/var/run/some.socket`). The request is issued against a placeholder `http://localhost/<endpoint>`
and tunneled over the socket, so `endpoint`, `headers`, `auth`, `compression`, `urlParams` and
`timeoutInMillis` behave exactly as they do for a regular `http(s)` url. TLS is not applied over
the local socket.

Because it builds on the JDK-native UDS support, this feature needs no extra dependencies.

#### Proxy

The HTTP transport automatically honours the standard JVM proxy system properties when no explicit
`proxy` config is set:

| Property | Example |
|---|---|
| `-Dhttps.proxyHost=squid.internal` | Proxy host for HTTPS connections |
| `-Dhttps.proxyPort=3128` | Proxy port |
| `-Dhttp.proxyHost=squid.internal` | Proxy host for HTTP connections |
| `-Dhttp.proxyPort=3128` | Proxy port |
| `-Dhttp.nonProxyHosts=localhost\|*.internal` | Pipe-separated bypass list |

For Spark, set these on both driver and executors via `spark.driver.extraJavaOptions` and
`spark.executor.extraJavaOptions`.

If you need to override the proxy per-transport (e.g. when the JVM-wide setting points elsewhere),
use the explicit `proxy` config block instead:

```yaml
transport:
  type: http
  url: https://lineage-endpoint
  proxy:
    host: squid.internal
    port: 3128
```

#### Examples

<Tabs groupId="integrations">
<TabItem value="yaml" label="Yaml Config">

Anonymous connection:

```yaml
transport:
  type: http
  url: http://localhost:5000
```

Unix Domain Socket connection:

```yaml
transport:
  type: http
  url: unix:///var/run/some.socket
  endpoint: /api/v1/lineage
```

With authorization:

```yaml
transport:
  type: http
  url: http://localhost:5000
  auth:
    type: api_key
    api_key: f38d2189-c603-4b46-bdea-e573a3b5a7d5
```

Full example:

```yaml
transport:
  type: http
  url: http://localhost:5000
  endpoint: /api/v1/lineage
  urlParams:
    param0: value0
    param1: value1
  timeoutInMillis: 5000
  auth:
    type: api_key
    api_key: f38d2189-c603-4b46-bdea-e573a3b5a7d5
  headers:
    X-Some-Extra-Header: abc
  compression: gzip
```

With proxy:

```yaml
transport:
  type: http
  url: https://lineage-endpoint
  proxy:
    host: squid.internal
    port: 3128
```

</TabItem>
<TabItem value="spark" label="Spark Config">

Anonymous connection:

```ini
spark.openlineage.transport.type=http
spark.openlineage.transport.url=http://localhost:5000
```

Unix Domain Socket connection:

```ini
spark.openlineage.transport.type=http
spark.openlineage.transport.url=unix:///var/run/some.socket
spark.openlineage.transport.endpoint=/api/v1/lineage
```

With authorization:

```ini
spark.openlineage.transport.type=http
spark.openlineage.transport.url=http://localhost:5000
spark.openlineage.transport.auth.type=api_key
spark.openlineage.transport.auth.apiKey=f38d2189-c603-4b46-bdea-e573a3b5a7d5
```

Full example:

```ini
spark.openlineage.transport.type=http
spark.openlineage.transport.url=http://localhost:5000
spark.openlineage.transport.endpoint=/api/v1/lineage
spark.openlineage.transport.urlParams.param0=value0
spark.openlineage.transport.urlParams.param1=value1
spark.openlineage.transport.timeoutInMillis=5000
spark.openlineage.transport.auth.type=api_key
spark.openlineage.transport.auth.apiKey=f38d2189-c603-4b46-bdea-e573a3b5a7d5
spark.openlineage.transport.headers.X-Some-Extra-Header=abc
spark.openlineage.transport.compression=gzip
```

With SSL context:
```ini
spark.openlineage.transport.sslContext.storePassword=...
spark.openlineage.transport.sslContext.keyPassword=...
spark.openlineage.transport.sslContext.keyStoreType=...
spark.openlineage.transport.sslContext.keyStorePath=...
```
where the config contains location of the keystore file, keystore password and its type.
It should also contain key password.

With proxy:
```ini
spark.openlineage.transport.type=http
spark.openlineage.transport.url=https://lineage-endpoint
spark.openlineage.transport.proxy.host=squid.internal
spark.openlineage.transport.proxy.port=3128
```

Or, using JVM system properties (no config change needed):
```ini
spark.driver.extraJavaOptions=-Dhttps.proxyHost=squid.internal -Dhttps.proxyPort=3128
spark.executor.extraJavaOptions=-Dhttps.proxyHost=squid.internal -Dhttps.proxyPort=3128
```

<details>
<summary>URL parsing within Spark integration</summary>
<p>

You can supply http parameters using values in url, the parsed `spark.openlineage.*` properties are located in url as follows:

`{transport.url}/{transport.endpoint}/namespaces/{namespace}/jobs/{parentJobName}/runs/{parentRunId}?app_name={appName}&api_key={transport.apiKey}&timeout={transport.timeout}&xxx={transport.urlParams.xxx}`

example:

`http://localhost:5000/api/v1/namespaces/ns_name/jobs/job_name/runs/xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx?app_name=app&api_key=abc&timeout=5000&xxx=xxx`

</p>
</details>

</TabItem>
<TabItem value="flink" label="Flink Config">

Anonymous connection:

```ini
spark.openlineage.transport.type=http
spark.openlineage.transport.url=http://localhost:5000
```

With authorization:

```ini
openlineage.transport.type=http
openlineage.transport.url=http://localhost:5000
openlineage.transport.auth.type=api_key
openlineage.transport.auth.apiKey=f38d2189-c603-4b46-bdea-e573a3b5a7d5
```

Full example:

```ini
openlineage.transport.type=http
openlineage.transport.url=http://localhost:5000
openlineage.transport.endpoint=/api/v1/lineage
openlineage.transport.urlParams.param0=value0
openlineage.transport.urlParams.param1=value1
openlineage.transport.timeoutInMillis=5000
openlineage.transport.auth.type=api_key
openlineage.transport.auth.apiKey=f38d2189-c603-4b46-bdea-e573a3b5a7d5
openlineage.transport.headers.X-Some-Extra-Header=abc
openlineage.transport.compression=gzip
```

With SSL context:
```ini
openlineage.transport.sslContext.storePassword=...
openlineage.transport.sslContext.keyPassword=...
openlineage.transport.sslContext.keyStoreType=...
openlineage.transport.sslContext.keyStorePath=...
```
where the config contains location of the keystore file, keystore password and its type.
It should also contain key password.

With proxy:
```ini
openlineage.transport.type=http
openlineage.transport.url=https://lineage-endpoint
openlineage.transport.proxy.host=squid.internal
openlineage.transport.proxy.port=3128
```

</TabItem>
<TabItem value="java" label="Java Code">

Anonymous connection:

```java
import io.openlineage.client.OpenLineageClient;
import io.openlineage.client.transports.HttpConfig;
import io.openlineage.client.transports.HttpTransport;

HttpConfig httpConfig = new HttpConfig();
httpConfig.setUrl("http://localhost:5000");

OpenLineageClient client = OpenLineageClient.builder()
  .transport(
    new HttpTransport(httpConfig))
  .build();
```

With authorization:

```java
import io.openlineage.client.OpenLineageClient;
import io.openlineage.client.transports.ApiKeyTokenProvider;
import io.openlineage.client.transports.HttpConfig;
import io.openlineage.client.transports.HttpTransport;

ApiKeyTokenProvider apiKeyTokenProvider = new ApiKeyTokenProvider();
apiKeyTokenProvider.setApiKey("f38d2189-c603-4b46-bdea-e573a3b5a7d5");

HttpConfig httpConfig = new HttpConfig();
httpConfig.setUrl("http://localhost:5000");
httpConfig.setAuth(apiKeyTokenProvider);

OpenLineageClient client = OpenLineageClient.builder()
  .transport(
    new HttpTransport(httpConfig))
  .build();
```

Full example:

```java
import java.util.Map;

import io.openlineage.client.OpenLineageClient;
import io.openlineage.client.transports.ApiKeyTokenProvider;
import io.openlineage.client.transports.HttpConfig;
import io.openlineage.client.transports.HttpTransport;

Map<String, String> queryParams = Map.of(
    "param0", "value0",
    "param1", "value1"
);

Map<String, String> headers = Map.of(
  "X-Some-Extra-Header", "abc"
);

ApiKeyTokenProvider apiKeyTokenProvider = new ApiKeyTokenProvider();
apiKeyTokenProvider.setApiKey("f38d2189-c603-4b46-bdea-e573a3b5a7d5");

HttpConfig httpConfig = new HttpConfig();
httpConfig.setUrl("http://localhost:5000");
httpConfig.setEndpoint("/api/v1/lineage");
httpConfig.setUrlParams(queryParams);
httpConfig.setAuth(apiKeyTokenProvider);
httpConfig.setTimeoutInMillis(5000);
httpConfig.setHeaders(headers);
httpConfig.setCompression(HttpConfig.Compression.GZIP);

OpenLineageClient client = OpenLineageClient.builder()
  .transport(
    new HttpTransport(httpConfig))
  .build();
```

With SSL Context:
```java
 httpConfig.setSslContextConfig(new HttpSslContextConfig(keyStorePassword, keyPassword, keyStoreType, keyStoreFileName));
```
where the config contains location of the keystore file, keystore password and its type.
It should also contain key password.

With proxy:

```java
import java.net.URI;

import io.openlineage.client.OpenLineageClient;
import io.openlineage.client.transports.HttpConfig;
import io.openlineage.client.transports.HttpProxyConfig;
import io.openlineage.client.transports.HttpTransport;

HttpProxyConfig proxyConfig = new HttpProxyConfig();
proxyConfig.setHost("squid.internal");
proxyConfig.setPort(3128);

HttpConfig httpConfig = new HttpConfig();
httpConfig.setUrl(URI.create("https://lineage-endpoint"));
httpConfig.setProxyConfig(proxyConfig);

OpenLineageClient client = OpenLineageClient.builder()
  .transport(new HttpTransport(httpConfig))
  .build();
```

</TabItem>
</Tabs>

#### JWT Token Provider

The `JwtTokenProvider` is an authentication provider that exchanges an API key for a JWT token via a POST endpoint. This is useful for services that require OAuth-style authentication where you need to obtain a token before making API requests.

##### Configuration

When using JWT authentication with HTTP transport, configure the `auth` section as follows:

- `type` - string, must be `"jwt"`. Required.
- `apiKey` - string, the API key used to obtain the JWT token. Required.
- `tokenEndpoint` - string, the URL endpoint for token generation. Required.
- `tokenFields` - array of strings, JSON field names to search for the token in the response. The provider tries each field in order. Optional, default: `["token", "access_token"]`.
- `expiresInField` - string, JSON field name containing the token expiration time in seconds. Optional, default: `"expires_in"`.
- `grantType` - string, OAuth grant type parameter sent in the token request. Optional, default: `"urn:ietf:params:oauth:grant-type:jwt-bearer"`.
- `responseType` - string, OAuth response type parameter sent in the token request. Optional, default: `"token"`.
- `tokenRefreshBuffer` - integer, number of seconds before token expiry to trigger a refresh. Optional, default: `120`.

##### Behavior

- The provider sends a POST request with URL-encoded form data containing the API key and OAuth parameters.
- The response is expected to be JSON containing the JWT token and optionally an expiration time.
- Tokens are cached and automatically refreshed before expiration (default: 120 seconds before expiry, configurable via `tokenRefreshBuffer`).
- If no expiration is provided in the response, the provider attempts to extract it from the JWT payload's `exp` claim.
- The provider supports multiple JSON field names for the token, trying each in order until a match is found.
- Field matching is case-insensitive and handles both snake_case and camelCase variations (e.g., `expires_in` matches `expiresIn`).

##### Examples

<Tabs groupId="integrations">
<TabItem value="yaml" label="Yaml Config">

Standard OAuth configuration:

```yaml
transport:
  type: http
  url: https://api.example.com
  auth:
    type: jwt
    apiKey: your-api-key
    tokenEndpoint: https://auth.example.com/token
```

With custom field names:

```yaml
transport:
  type: http
  url: https://api.example.com
  auth:
    type: jwt
    apiKey: your-api-key
    tokenEndpoint: https://auth.example.com/token
    tokenFields: ["access_token", "token"]
    expiresInField: expires_in
```

IBM Cloud IAM configuration:

```yaml
transport:
  type: http
  url: https://api.example.com
  auth:
    type: jwt
    apiKey: your-ibm-api-key
    tokenEndpoint: https://iam.cloud.ibm.com/identity/token
    grantType: urn:ibm:params:oauth:grant-type:apikey
    responseType: cloud_iam
```

</TabItem>
<TabItem value="spark" label="Spark Config">

Standard OAuth configuration:

```ini
spark.openlineage.transport.type=http
spark.openlineage.transport.url=https://api.example.com
spark.openlineage.transport.auth.type=jwt
spark.openlineage.transport.auth.apiKey=your-api-key
spark.openlineage.transport.auth.tokenEndpoint=https://auth.example.com/token
```

IBM Cloud IAM configuration:

```ini
spark.openlineage.transport.type=http
spark.openlineage.transport.url=https://api.example.com
spark.openlineage.transport.auth.type=jwt
spark.openlineage.transport.auth.apiKey=your-ibm-api-key
spark.openlineage.transport.auth.tokenEndpoint=https://iam.cloud.ibm.com/identity/token
spark.openlineage.transport.auth.grantType=urn:ibm:params:oauth:grant-type:apikey
spark.openlineage.transport.auth.responseType=cloud_iam
```

</TabItem>
<TabItem value="flink" label="Flink Config">

Standard OAuth configuration:

```ini
openlineage.transport.type=http
openlineage.transport.url=https://api.example.com
openlineage.transport.auth.type=jwt
openlineage.transport.auth.apiKey=your-api-key
openlineage.transport.auth.tokenEndpoint=https://auth.example.com/token
```

IBM Cloud IAM configuration:

```ini
openlineage.transport.type=http
openlineage.transport.url=https://api.example.com
openlineage.transport.auth.type=jwt
openlineage.transport.auth.apiKey=your-ibm-api-key
openlineage.transport.auth.tokenEndpoint=https://iam.cloud.ibm.com/identity/token
openlineage.transport.auth.grantType=urn:ibm:params:oauth:grant-type:apikey
openlineage.transport.auth.responseType=cloud_iam
```

</TabItem>
<TabItem value="java" label="Java Code">

Standard OAuth configuration:

```java
import io.openlineage.client.OpenLineageClient;
import io.openlineage.client.transports.HttpConfig;
import io.openlineage.client.transports.HttpTransport;
import io.openlineage.client.transports.JwtTokenProvider;

JwtTokenProvider jwtTokenProvider = new JwtTokenProvider();
jwtTokenProvider.setApiKey("your-api-key");
jwtTokenProvider.setTokenEndpoint(URI.create("https://auth.example.com/token"));

HttpConfig httpConfig = new HttpConfig();
httpConfig.setUrl(URI.create("https://api.example.com"));
httpConfig.setAuth(jwtTokenProvider);

OpenLineageClient client = OpenLineageClient.builder()
  .transport(new HttpTransport(httpConfig))
  .build();
```

IBM Cloud IAM configuration:

```java
import io.openlineage.client.OpenLineageClient;
import io.openlineage.client.transports.HttpConfig;
import io.openlineage.client.transports.HttpTransport;
import io.openlineage.client.transports.JwtTokenProvider;

JwtTokenProvider jwtTokenProvider = new JwtTokenProvider();
jwtTokenProvider.setApiKey("your-ibm-api-key");
jwtTokenProvider.setTokenEndpoint(URI.create("https://iam.cloud.ibm.com/identity/token"));
jwtTokenProvider.setGrantType("urn:ibm:params:oauth:grant-type:apikey");
jwtTokenProvider.setResponseType("cloud_iam");

HttpConfig httpConfig = new HttpConfig();
httpConfig.setUrl(URI.create("https://api.example.com"));
httpConfig.setAuth(jwtTokenProvider);

OpenLineageClient client = OpenLineageClient.builder()
  .transport(new HttpTransport(httpConfig))
  .build();
```

</TabItem>
</Tabs>

#### OAuth2 Token Provider

The `OAuth2ClientCredentialsTokenProvider` obtains an access token with the OAuth 2.0 client credentials grant ([RFC 6749, section 4.4](https://datatracker.ietf.org/doc/html/rfc6749#section-4.4)). Use it when the OpenLineage backend is protected by an OAuth 2.0 authorization server that issues short-lived access tokens to a client ID and client secret.

##### Configuration

When using OAuth2 client credentials authentication with HTTP transport, configure the `auth` section as follows:

- `type` - string, must be `"oauth2"`. Required.
- `clientId` - string, the OAuth 2.0 client ID. Required.
- `clientSecret` - string, the OAuth 2.0 client secret. Required.
- `tokenEndpoint` - string, the URL of the token endpoint. Required.
- `scope` - string, space separated scopes to request. Optional.
- `clientAuthMethod` - string, how the client credentials are sent to the token endpoint: `"client_secret_basic"` (HTTP Basic `Authorization` header, with the credentials form-urlencoded as required by [RFC 6749, section 2.3.1](https://datatracker.ietf.org/doc/html/rfc6749#section-2.3.1)) or `"client_secret_post"` (request body). Optional, default: `"client_secret_basic"`.
- `tokenFields` - array of strings, JSON field names to search for the token in the response. Optional, default: `["access_token"]`.
- `expiresInField` - string, JSON field name containing the token expiration time in seconds. Optional, default: `"expires_in"`.
- `tokenRefreshBuffer` - integer, number of seconds before token expiry to trigger a refresh. Optional, default: `120`.

##### Behavior

- The provider sends a POST request with URL-encoded form data containing `grant_type=client_credentials` and, if configured, `scope`.
- Tokens are cached and automatically refreshed before expiration (default: 120 seconds before expiry, configurable via `tokenRefreshBuffer`). The client credentials grant does not issue refresh tokens, so every refresh is a new token request.
- If no expiration is provided in the response, the provider attempts to extract it from the JWT payload's `exp` claim.
- The provider supports multiple JSON field names for the token, trying each in order until a match is found.
- Field matching is case-insensitive and handles both snake_case and camelCase variations (e.g., `expires_in` matches `expiresIn`).
- If the response contains neither an expiry field nor a JWT `exp` claim, the token cannot be cached and a new one is requested for every event. A warning is logged when this happens.

##### Examples

<Tabs groupId="integrations">
<TabItem value="yaml" label="Yaml Config">

```yaml
transport:
  type: http
  url: https://api.example.com
  auth:
    type: oauth2
    clientId: your-client-id
    clientSecret: your-client-secret
    tokenEndpoint: https://auth.example.com/token
```

With the client credentials sent in the request body and a scope:

```yaml
transport:
  type: http
  url: https://api.example.com
  auth:
    type: oauth2
    clientId: your-client-id
    clientSecret: your-client-secret
    tokenEndpoint: https://auth.example.com/token
    clientAuthMethod: client_secret_post
    scope: openid
```

</TabItem>
<TabItem value="spark" label="Spark Config">

```ini
spark.openlineage.transport.type=http
spark.openlineage.transport.url=https://api.example.com
spark.openlineage.transport.auth.type=oauth2
spark.openlineage.transport.auth.clientId=your-client-id
spark.openlineage.transport.auth.clientSecret=your-client-secret
spark.openlineage.transport.auth.tokenEndpoint=https://auth.example.com/token
```

</TabItem>
<TabItem value="flink" label="Flink Config">

```ini
openlineage.transport.type=http
openlineage.transport.url=https://api.example.com
openlineage.transport.auth.type=oauth2
openlineage.transport.auth.clientId=your-client-id
openlineage.transport.auth.clientSecret=your-client-secret
openlineage.transport.auth.tokenEndpoint=https://auth.example.com/token
```

</TabItem>
<TabItem value="java" label="Java Code">

```java
import io.openlineage.client.OpenLineageClient;
import io.openlineage.client.transports.HttpConfig;
import io.openlineage.client.transports.HttpTransport;
import io.openlineage.client.transports.OAuth2ClientCredentialsTokenProvider;

OAuth2ClientCredentialsTokenProvider tokenProvider =
    new OAuth2ClientCredentialsTokenProvider(
        "your-client-id",
        "your-client-secret",
        URI.create("https://auth.example.com/token"));

HttpConfig httpConfig = new HttpConfig();
httpConfig.setUrl(URI.create("https://api.example.com"));
httpConfig.setAuth(tokenProvider);

OpenLineageClient client = OpenLineageClient.builder()
  .transport(new HttpTransport(httpConfig))
  .build();
```

</TabItem>
</Tabs>


### [Kafka](https://github.com/OpenLineage/OpenLineage/tree/main/client/java/src/main/java/io/openlineage/client/transports/KafkaTransport.java)
If a transport type is set to `kafka`, then the below parameters would be read and used when building KafkaProducer.
This transport requires the artifact `org.apache.kafka:kafka-clients:3.1.0` (or compatible) on your classpath.

#### Configuration

- `type` - string, must be `"kafka"`. Required.
- `topicName` - string specifying the topic on what events will be sent. Required.
- `properties` - a dictionary containing a Kafka producer config as in [Kafka producer config](http://kafka.apache.org/0100/documentation.html#producerconfigs). Required.
- `localServerId` - **deprecated**, renamed to `messageKey` since v1.13.0.
- `messageKey` - string, key for all Kafka messages produced by transport. Optional, default value described below. Added in v1.13.0.

  Default values for `messageKey` are:
  - `run:{rootJob.namespace}/{rootJob.name}` - for RunEvent with parent facet containing link to `root` job
  - `run:{parentJob.namespace}/{parentJob.name}` - for RunEvent with parent facet
  - `run:{rootJob.namespace}/{rootJob.name}` or `run:{parentJob.namespace}/{parentJob.name}` - for RunEvent with a `ParentJobFacet` on its job (and no `ParentRunFacet`), where the parent run is not known
  - `run:{job.namespace}/{job.name}` - for RunEvent
  - `job:{job.namespace}/{job.name}` - for JobEvent
  - `dataset:{dataset.namespace}/{dataset.name}` - for DatasetEvent

#### Behavior

Events are serialized to JSON, and then dispatched to the Kafka topic.

#### Notes

It is recommended to provide `messageKey` if Job hierarchy is used. It can be any string, but it should be the same for all jobs in
hierarchy, like `Airflow task -> Spark application -> Spark task runs`.

#### Examples

<Tabs groupId="integrations">
<TabItem value="yaml" label="Yaml Config">

```yaml
transport:
  type: kafka
  topicName: openlineage.events
  properties:
    bootstrap.servers: localhost:9092,another.host:9092
    acks: all
    retries: 3
    key.serializer: org.apache.kafka.common.serialization.StringSerializer
    value.serializer: org.apache.kafka.common.serialization.StringSerializer
  messageKey: some-value
```

</TabItem>
<TabItem value="spark" label="Spark Config">

```ini
spark.openlineage.transport.type=kafka
spark.openlineage.transport.topicName=openlineage.events
spark.openlineage.transport.properties.bootstrap.servers=localhost:9092,another.host:9092
spark.openlineage.transport.properties.acks=all
spark.openlineage.transport.properties.retries=3
spark.openlineage.transport.properties.key.serializer=org.apache.kafka.common.serialization.StringSerializer
spark.openlineage.transport.properties.value.serializer=org.apache.kafka.common.serialization.StringSerializer
spark.openlineage.transport.messageKey=some-value
```

</TabItem>
<TabItem value="flink" label="Flink Config">

```ini
openlineage.transport.type=kafka
openlineage.transport.topicName=openlineage.events
openlineage.transport.properties.bootstrap.servers=localhost:9092,another.host:9092
openlineage.transport.properties.acks=all
openlineage.transport.properties.retries=3
openlineage.transport.properties.key.serializer=org.apache.kafka.common.serialization.StringSerializer
openlineage.transport.properties.value.serializer=org.apache.kafka.common.serialization.StringSerializer
openlineage.transport.messageKey=some-value
```

</TabItem>
<TabItem value="java" label="Java Code">

```java
import java.util.Properties;

import io.openlineage.client.OpenLineageClient;
import io.openlineage.client.transports.KafkaConfig;
import io.openlineage.client.transports.KafkaTransport;

Properties kafkaProperties = new Properties();
kafkaProperties.setProperty("bootstrap.servers", "localhost:9092,another.host:9092");
kafkaProperties.setProperty("acks", "all");
kafkaProperties.setProperty("retries", "3");
kafkaProperties.setProperty("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
kafkaProperties.setProperty("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");

KafkaConfig kafkaConfig = new KafkaConfig();
KafkaConfig.setTopicName("openlineage.events");
KafkaConfig.setProperties(kafkaProperties);
KafkaConfig.setMessageKey("some-key");

OpenLineageClient client = OpenLineageClient.builder()
  .transport(
    new KafkaTransport(httpConfig))
  .build();
```

</TabItem>
</Tabs>

*Notes*:
It is recommended to provide `messageKey` if Job hierarchy is used. It can be any string, but it should be the same for all jobs in
hierarchy, like `Airflow task -> Spark application`.

Default values are:
- `run:{rootJob.namespace}/{rootJob.name}` - for RunEvent with parent facet containing link to `root` job
- `run:{parentJob.namespace}/{parentJob.name}/{parentRun.id}` - for RunEvent with parent facet
- `run:{rootJob.namespace}/{rootJob.name}` or `run:{parentJob.namespace}/{parentJob.name}` - for RunEvent with a `ParentJobFacet` on its job (and no `ParentRunFacet`), where the parent run is not known
- `run:{job.namespace}/{job.name}/{run.id}` - for RunEvent
- `job:{job.namespace}/{job.name}` - for JobEvent
- `dataset:{dataset.namespace}/{dataset.name}` - for DatasetEvent

### [Console](https://github.com/OpenLineage/OpenLineage/tree/main/client/java/src/main/java/io/openlineage/client/transports/ConsoleTransport.java)

This straightforward transport emits OpenLineage events directly to the console through a logger.
No additional configuration is required.

#### Behavior

Events are serialized to JSON. Then each event is logged with `INFO` level to logger with name `ConsoleTransport`.

#### Notes

Be cautious when using the `DEBUG` log level, as it might result in double-logging due to the `OpenLineageClient` also logging.

#### Configuration

- `type` - string, must be `"console"`. Required.

#### Examples

<Tabs groupId="integrations">
<TabItem value="yaml" label="Yaml Config">

```yaml
transport:
  type: console
```

</TabItem>
<TabItem value="spark" label="Spark Config">

```ini
spark.openlineage.transport.type=console
```

</TabItem>
<TabItem value="flink" label="Flink Config">

```ini
openlineage.transport.type=console
```

</TabItem>
<TabItem value="java" label="Java Code">

```java
import java.util.Properties;

import io.openlineage.client.OpenLineageClient;
import io.openlineage.client.transports.ConsoleTransport;

OpenLineageClient client = OpenLineageClient.builder()
  .transport(
    new ConsoleTransport())
  .build();
```

</TabItem>
</Tabs>

### [File](https://github.com/OpenLineage/OpenLineage/tree/main/client/java/src/main/java/io/openlineage/client/transports/FileTransport.java)

Designed mainly for integration testing, the `FileTransport` emits OpenLineage events to a given file.

#### Configuration

- `type` - string, must be `"file"`. Required.
- `location` - string specifying the path of the file. Required.

#### Behavior

- If the target file is absent, it's created.
- Events are serialized to JSON, and then appended to a file, separated by newlines.
- Intrinsic newline characters within the event JSON are eliminated to ensure one-line events.

#### Notes for Yarn/Kubernetes

This transport type is pretty useless on Spark/Flink applications deployed to Yarn or Kubernetes cluster:
- Each executor will write file to a local filesystem of Yarn container/K8s pod. So resulting file will be removed when such container/pod is destroyed.
- Kubernetes persistent volumes are not destroyed after pod removal. But all the executors will write to the same network disk in parallel, producing a broken file.

#### Examples

<Tabs groupId="integrations">
<TabItem value="yaml" label="Yaml Config">

```yaml
transport:
  type: file
  location: /path/to/your/file
```

</TabItem>
<TabItem value="spark" label="Spark Config">

```ini
spark.openlineage.transport.type=file
spark.openlineage.transport.location=/path/to/your/filext
```

</TabItem>
<TabItem value="flink" label="Flink Config">

```ini
openlineage.transport.type=file
openlineage.transport.location=/path/to/your/file
```

</TabItem>
<TabItem value="java" label="Java Code">

```java
import java.util.Properties;

import io.openlineage.client.OpenLineageClient;
import io.openlineage.client.transports.FileConfig;
import io.openlineage.client.transports.FileTransport;

FileConfig fileConfig = new FileConfig("/path/to/your/file");

OpenLineageClient client = OpenLineageClient.builder()
  .transport(
    new FileTransport(fileConfig))
  .build();
```

</TabItem>
</Tabs>

### [Composite](https://github.com/OpenLineage/OpenLineage/tree/main/client/java/src/main/java/io/openlineage/client/transports/CompositeTransport.java)

The `CompositeTransport` is designed to combine multiple transports, allowing event emission to several destinations. This is useful when events need to be sent to multiple targets, such as a logging system and an API endpoint. The events are delivered sequentially - one after another in a defined order.

#### Configuration

- `type` - string, must be "composite". Required.
- `transports` - a list or a map of transport configurations. Required.
- `continueOnFailure` - boolean flag, determines if the process should continue even when one of the transports fails. Default is `true`.
- `withThreadPool` - boolean flag, determines if a thread pool for parallel event emission should be kept between event emissions. Default is `true`.

#### Behavior

- The configured transports will be initialized and used in sequence (sorted by transport name) to emit OpenLineage events.
- If `continueOnFailure` is set to `false`, a failure in one transport will stop the event emission process, and an exception will be raised.
- If `continueOnFailure` is `true`, the failure will be logged, but the remaining transports will still attempt to send the event.

#### Notes for Multiple Transports
The composite transport can be used with any OpenLineage transport (e.g. `HttpTransport`, `KafkaTransport`, etc).
Ideal for scenarios where OpenLineage events need to reach multiple destinations for redundancy or different types of processing.

The `transports` configuration can be provided in two formats:

1. A list of transport configurations, where each transport may optionally include a `name` field.
2. A map of transport configurations, where the key acts as the name for each transport.
The map format is particularly useful for configurations set via environment variables or Java properties, providing a more convenient and flexible setup.

##### Why are transport names used?
Transport names are not required for basic functionality. Their primary purpose is to enable configuration of composite transports via environment variables, which is only supported when names are defined.

#### Examples

<Tabs groupId="integrations">
<TabItem value="yaml-list" label="Yaml Config (List)">

```yaml
transport:
  type: composite
  continueOnFailure: true
  transports:
    - type: http
      url: http://example.com/api
      name: my_http
    - type: kafka
      topicName: openlineage.events
      properties:
        bootstrap.servers: localhost:9092,another.host:9092
        acks: all
        retries: 3
        key.serializer: org.apache.kafka.common.serialization.StringSerializer
        value.serializer: org.apache.kafka.common.serialization.StringSerializer
      messageKey: some-value
      continueOnFailure: true
```
</TabItem>

<TabItem value="yaml-map" label="Yaml Config (Map)">

```yaml
transport:
  type: composite
  continueOnFailure: true
  transports:
    my_http:
      type: http
      url: http://example.com/api
      name: my_http
    my_kafka:
      type: kafka
      topicName: openlineage.events
      properties:
        bootstrap.servers: localhost:9092,another.host:9092
        acks: all
        retries: 3
        key.serializer: org.apache.kafka.common.serialization.StringSerializer
        value.serializer: org.apache.kafka.common.serialization.StringSerializer
      messageKey: some-value
      continueOnFailure: true
```

</TabItem>
<TabItem value="spark" label="Spark Config">

```ini
spark.openlineage.transport.type=composite
spark.openlineage.transport.continueOnFailure=true
spark.openlineage.transport.transports.my_http.type=http
spark.openlineage.transport.transports.my_http.url=http://example.com/api
spark.openlineage.transport.transports.my_kafka.type=kafka
spark.openlineage.transport.transports.my_kafka.topicName=openlineage.events
spark.openlineage.transport.transports.my_kafka.properties.bootstrap.servers=localhost:9092,another.host:9092
spark.openlineage.transport.transports.my_kafka.properties.acks=all
spark.openlineage.transport.transports.my_kafka.properties.retries=3
spark.openlineage.transport.transports.my_kafka.properties.key.serializer=org.apache.kafka.common.serialization.StringSerializer
spark.openlineage.transport.transports.my_kafka.properties.value.serializer=org.apache.kafka.common.serialization.StringSerializer
```

</TabItem>
<TabItem value="flink" label="Flink Config">

```ini
openlineage.transport.type=composite
openlineage.transport.continueOnFailure=true
openlineage.transport.transports.my_http.type=http
openlineage.transport.transports.my_http.url=http://example.com/api
openlineage.transport.transports.my_kafka.type=kafka
openlineage.transport.transports.my_kafka.topicName=openlineage.events
openlineage.transport.transports.my_kafka.properties.bootstrap.servers=localhost:9092,another.host:9092
openlineage.transport.transports.my_kafka.properties.acks=all
openlineage.transport.transports.my_kafka.properties.retries=3
openlineage.transport.transports.my_kafka.properties.key.serializer=org.apache.kafka.common.serialization.StringSerializer
openlineage.transport.transports.my_kafka.properties.value.serializer=org.apache.kafka.common.serialization.StringSerializer
```

</TabItem>
<TabItem value="java" label="Java Code">

```java
import java.util.Arrays;
import io.openlineage.client.OpenLineageClient;
import io.openlineage.client.transports.CompositeConfig;
import io.openlineage.client.transports.HttpConfig;
import io.openlineage.client.transports.HttpTransport;
import io.openlineage.client.transports.KafkaConfig;
import io.openlineage.client.transports.KafkaTransport;

HttpConfig httpConfig = new HttpConfig();
httpConfig.setUrl("http://example.com/api");
KafkaConfig kafkaConfig = new KafkaConfig();
KafkaConfig.setTopicName("openlineage.events");
KafkaConfig.setMessageKey("some-key");

CompositeConfig compositeConfig = new CompositeConfig(Arrays.asList(
  new HttpTransport(httpConfig),
  new KafkaTransport(kafkaConfig)
), true);

OpenLineageClient client = OpenLineageClient.builder()
  .transport(
    new CompositeTransport(compositeConfig))
  .build();
```

</TabItem>
</Tabs>

### [Transform](https://github.com/OpenLineage/OpenLineage/tree/main/client/java/src/main/java/io/openlineage/client/transports/transform/TransformTransport.java)

The `TransformTransport` is designed to enable event manipulation before emitting the event. Together with `CompositeTransport`, it can be used to
send different events into multiple backends.

#### Configuration

- `type` - string, must be "transform". Required.
- `transformerClass` - class name of the event transformer. Class has to implement `io.openlineage.client.transports.transform.EventTransformer` interface and provide public no-arg constructor. Class needs to be available on the classpath. Required.
- `transformerProperties` - Extra properties that can be passed into `transformerClass` based on the configuration. Optional.
- `transport` - Transport configuration to emit modified events. Required.

#### Behavior

- The configured `transformerClass` will be used to alter events before the emission.
- Modified events will be passed into the configured `transport` for further processing.
- In case of returning `null`, the event will be skipped.

#### `EventTransformer` interface

```java
public class CustomEventTransformer implements EventTransformer {
  @Override
  public void initialize(Map<String, String> properties) { ... }

  @Override
  public RunEvent transform(RunEvent event) { ... }

  @Override
  public DatasetEvent transform(DatasetEvent event) { .. }

  @Override
  public JobEvent transform(JobEvent event) { ... }
}
```

#### Examples

<Tabs groupId="integrations">
<TabItem value="yaml" label="Yaml Config">

```yaml
transport:
  type: transform
  transformerClass: io.openlineage.CustomEventTransformer
  transformerProperties:
    key1: value1
    key2: value2
  transport:
    type: http
    url: http://example.com/api
    name: my_http
```

</TabItem>
<TabItem value="spark" label="Spark Config">

```ini
spark.openlineage.transport.type=transform
spark.openlineage.transport.transformerClass=io.openlineage.CustomEventTransformer
spark.openlineage.transport.transformerProperties.key1=value1
spark.openlineage.transport.transformerProperties.key2=value2
spark.openlineage.transport.transport.type=http
spark.openlineage.transport.transport.url=http://example.com/api
```

</TabItem>
<TabItem value="flink" label="Flink Config">

```ini
openlineage.transport.type=transform
openlineage.transport.transformerClass=io.openlineage.CustomEventTransformer
openlineage.transport.transformerProperties.key1=value1
openlineage.transport.transformerProperties.key2=value2
openlineage.transport.transport.type=http
openlineage.transport.transport.url=http://example.com/api
```

</TabItem>
<TabItem value="java" label="Java Code">

```java
import java.util.Arrays;
import io.openlineage.client.OpenLineageClient;
import io.openlineage.client.transports.TransformConfig;
import io.openlineage.client.transports.HttpConfig;
import io.openlineage.client.transports.HttpTransport;

HttpConfig httpConfig = new HttpConfig();
httpConfig.setUrl(URI.create("http://example.com/api"));

TransformConfig transformConfig = new TransformConfig();
transformConfig.setTransformerClass(CustomEventTransformer.class.getName());
transformConfig.setTransport(httpConfig);

OpenLineageClient client = OpenLineageClient
    .builder()
    .transport(new TransformTransport(transformConfig))
    .build();
```

</TabItem>
</Tabs>

### [GcpLineage](https://github.com/OpenLineage/OpenLineage/blob/main/client/transports-dataplex/src/main/java/io/openlineage/client/transports/gcplineage/GcpLineageTransport.java)

To use this transport in your project, you need to include `io.openlineage:transports-gcplineage` artifact in
your build configuration. This is particularly important for environments like `Spark`, where this transport must be on
the classpath for lineage events to be emitted correctly.

#### Configuration

- `type` - string, must be `"gcplineage"`. Required.
- `endpoint` - string, specifies the endpoint to which events are sent, default value is
  `datalineage.googleapis.com:443`. Optional.
- `projectId` - string, the project quota identifier. If not provided, it is determined based on user credentials.
  Optional.
- `location` - string, [Dataplex location](https://cloud.google.com/dataplex/docs/locations). Optional, default:
  `"us"`.
- `credentialsFile` - string, path
  to
  the [Service Account credentials JSON file](https://developers.google.com/workspace/guides/create-credentials#create_credentials_for_a_service_account).
  Optional, if not
  provided [Application Default Credentials](https://cloud.google.com/docs/authentication/application-default-credentials)
  are used
- `mode` - enum that specifies the type of client used for publishing OpenLineage events to GCP Lineage service. Possible values:
  `sync` (synchronous) or `async` (asynchronous). Optional, default: `async`.

#### Behavior

- Events are serialized to JSON, included as part of a `gRPC` request, and then dispatched to the `GCP Lineage service` endpoint.
- Depending on the `mode` chosen, requests are sent using either a synchronous or asynchronous client.

#### Examples

<Tabs groupId="integrations">
<TabItem value="yaml" label="Yaml Config">

```yaml
transport:
  type: gcplineage
  projectId: your_gcp_project_id
  location: us
  mode: sync
  credentialsFile: path/to/credentials.json
```

</TabItem>
<TabItem value="spark" label="Spark Config">

```ini
spark.openlineage.transport.type=gcplineage
spark.openlineage.transport.projectId=your_gcp_project_id
spark.openlineage.transport.location=us
spark.openlineage.transport.mode=sync
spark.openlineage.transport.credentialsFile=path/to/credentials.json
```

</TabItem>
<TabItem value="flink" label="Flink Config">

```ini
openlineage.transport.type=gcplineage
openlineage.transport.projectId=your_gcp_project_id
openlineage.transport.location=us
openlineage.transport.mode=sync
openlineage.transport.credentialsFile=path/to/credentials.json
```

</TabItem>
<TabItem value="java" label="Java Code">

```java
import io.openlineage.client.OpenLineageClient;
import io.openlineage.client.transports.gcplineage.GcpLineageTransportConfig;
import io.openlineage.client.transports.dataplex.GcpLineageTransport;


GcpLineageTransportConfig gcplineageConfig = new GcpLineageTransportConfig();

gcplineageConfig.setProjectId("your_gcp_project_id");
gcplineageConfig.setLocation("your_gcp_location");
gcplineageConfig.setMode(MODE.SYNC);
gcplineageConfig.setCredentialsFile("path/to/credentials.json");

OpenLineageClient client = OpenLineageClient.builder()
        .transport(
                new GcpLineageTransport(gcplineageConfig))
        .build();
```

</TabItem>
</Tabs>

### [Google Cloud Storage](https://github.com/OpenLineage/OpenLineage/blob/main/client/java/transports-gcs/src/main/java/io/openlineage/client/transports/gcs/GcsTransport.java)

To use this transport in your project, you need to include `io.openlineage:transports-gcs` artifact in
your build configuration. This is particularly important for environments like `Spark`, where this transport must be on
the classpath for lineage events to be emitted correctly.

#### Configuration

- `type` - string, must be `"gcs"`. Required.
- `projectId` - string, the project quota identifier. Required.
- `credentialsFile` - string, path
  to the [Service Account credentials JSON file](https://developers.google.com/workspace/guides/create-credentials#create_credentials_for_a_service_account).
  Optional, if not
  provided [Application Default Credentials](https://cloud.google.com/docs/authentication/application-default-credentials)
  are used
- `bucketName` - string, the GCS bucket name. Required
- `fileNamePrefix` - string, prefix for the event file names. Optional.

#### Behavior

- Events are serialized to JSON and stored in the specified GCS bucket.
- Each event file is named based on its `eventTime`, converted to epoch milliseconds, with an optional prefix if configured.
- Two constructors are available: one accepting both `Storage` and `GcsTransportConfig` and another solely accepting
  `GcsTransportConfig`.

#### Examples

<Tabs groupId="integrations">
<TabItem value="yaml" label="Yaml Config">

```yaml
transport:
  type: gcs
  bucketName: my-gcs-bucket
  fileNamePrefix: /file/name/prefix/
  credentialsFile: path/to/credentials.json
```

</TabItem>
<TabItem value="spark" label="Spark Config">

```ini
spark.openlineage.transport.type=gcs
spark.openlineage.transport.bucketName=my-gcs-bucket
spark.openlineage.transport.credentialsFile=path/to/credentials.json
spark.openlineage.transport.credentialsFile=file/name/prefix/
```

</TabItem>
<TabItem value="flink" label="Flink Config">

```ini
openlineage.transport.type=gcs
openlineage.transport.bucketName=my-gcs-bucket
openlineage.transport.credentialsFile=path/to/credentials.json
openlineage.transport.credentialsFile=file/name/prefix/
```

</TabItem>
<TabItem value="java" label="Java Code">

```java
import io.openlineage.client.OpenLineageClient;
import io.openlineage.client.transports.gcs.GcsTransportConfig;
import io.openlineage.client.transports.dataplex.GcsTransport;


DataplexConfig gcsConfig = new GcsTransportConfig();

gcsConfig.setBucketName("my-bucket-name");
gcsConfig.setFileNamePrefix("/file/name/prefix/");
gcsConfig.setCredentialsFile("path/to/credentials.json");

OpenLineageClient client = OpenLineageClient.builder()
        .transport(
                new GcsTransport(dataplexConfig))
        .build();
```

</TabItem>
</Tabs>

### [DataZone Transport](https://github.com/OpenLineage/OpenLineage/blob/main/client/java/transports-datazone/src/main/java/io/openlineage/client/transports/datazone/AmazonDataZoneTransport.java)

To use this transport in your project, you need to include `io.openlineage:transports-datazone` artifact in
your build configuration. This is particularly important for environments like `Spark`, where this transport must be on
the classpath for lineage events to be emitted correctly.

#### Configuration

- `type` - string, must be `"amazon_datazone_api"`. Required.
- `domainId` - string, specifies the DataZone / SageMaker Unified Studio domain id. The lineage events will be then sent to the following domain. Required.
- `region` - string. When provided, the DataZone client will be configured to use this specific region. If endpointOverride is also provided, this value is not used. Optional, default: None (uses AWS SDK default region resolution).
- `endpointOverride` - string, overrides the default HTTP endpoint for Amazon DataZone client.
  Default value will be set by AWS SDK to [following endpoints](https://docs.aws.amazon.com/general/latest/gr/datazone.html#datazone_region) based on the region.
  Optional, default: None

#### Behavior

- Events are serialized to JSON, and then dispatched to the `DataZone` / `SageMaker Unified Studio` endpoint.

#### Examples

<Tabs groupId="integrations">
<TabItem value="yaml" label="Yaml Config">

```yaml
transport:
  type: amazon_datazone_api
  domainId: dzd-domain-id
```

</TabItem>
<TabItem value="spark" label="Spark Config">

```ini
spark.openlineage.transport.type=amazon_datazone_api
spark.openlineage.transport.domainId=dzd-domain-id
```

</TabItem>
<TabItem value="flink" label="Flink Config">

```ini
openlineage.transport.type=amazon_datazone_api
openlineage.transport.domainId=dzd-domain-id
```

</TabItem>
<TabItem value="java" label="Java Code">

```java
import io.openlineage.client.OpenLineageClient;
import io.openlineage.client.transports.datazone.AmazonDataZoneTransportConfig;
import io.openlineage.client.transports.datazone.AmazonDataZoneTransport;

AmazonDataZoneTransportConfig datazoneConfig = new AmazonDataZoneTransportConfig();

datazoneConfig.setDomainId("dzd-domain-id");

OpenLineageClient client = OpenLineageClient.builder()
        .transport(
                new AmazonDataZoneTransport(datazoneConfig))
        .build();
```

</TabItem>
</Tabs>


import S3Transport from './s3_transport.md';

<S3Transport/>