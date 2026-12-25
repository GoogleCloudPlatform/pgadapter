// Copyright 2022 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package com.google.cloud.spanner.pgadapter;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.api.client.json.GenericJson;
import com.google.api.client.json.JsonObjectParser;
import com.google.api.client.json.gson.GsonFactory;
import com.google.api.gax.grpc.GrpcTransportChannel;
import com.google.api.gax.rpc.FixedTransportChannelProvider;
import com.google.api.gax.rpc.TransportChannelProvider;
import com.google.cloud.spanner.Dialect;
import com.google.cloud.spanner.MockSpannerServiceImpl;
import com.google.cloud.spanner.MockSpannerServiceImpl.StatementResult;
import com.google.cloud.spanner.Statement;
import com.google.cloud.spanner.connection.ConnectionOptions.ExternalChannelProvider;
import com.google.cloud.spanner.connection.SpannerPool;
import com.google.cloud.spanner.pgadapter.ProxyServer.ShutdownMode;
import com.google.cloud.spanner.pgadapter.metadata.TestOptionsMetadataBuilder;
import com.google.cloud.spanner.pgadapter.wireprotocol.StartupMessage;
import com.google.protobuf.ListValue;
import com.google.protobuf.Value;
import com.google.spanner.v1.ResultSetMetadata;
import com.google.spanner.v1.StructType;
import com.google.spanner.v1.StructType.Field;
import com.google.spanner.v1.Type;
import com.google.spanner.v1.TypeCode;
import com.sun.net.httpserver.HttpServer;
import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerCall;
import io.grpc.ServerCall.Listener;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.opentelemetry.api.OpenTelemetry;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.StringReader;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.NoSuchAlgorithmException;
import java.security.PrivateKey;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Base64;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.postgresql.util.PSQLException;

/**
 * End-to-end authentication tests for PGAdapter in {@code -a} mode.
 *
 * <p>Uses an in-process gRPC Spanner mock server without {@code usePlainText=true} so that real
 * client-supplied credentials pass through {@code ConnectionOptions}, {@code SpannerPool}, and gRPC
 * call credentials all the way to the mock Spanner server, while a local HTTP trap server verifies
 * that no outbound HTTP requests are made.
 */
@RunWith(JUnit4.class)
public class AuthMockServerTest {

  static final String CREDENTIALS_ERROR =
      "ERROR: Invalid credentials received.\n"
          + "  Hint: PGAdapter expects credentials to be one of the following:\n"
          + "1. Username contains the fixed string 'oauth2' and the password field contains a valid OAuth2 token.\n"
          + "2. Username contains any string and the password field contains the JSON payload of a service account credentials file. Note: Only service account JSON files are supported; use an OAuth2 access token with username 'oauth2' for user accounts.\n"
          + "3. Username contains the email address of a service account and the password contains the corresponding private key for the service account.";

  private static final Statement SELECT1 = Statement.of("SELECT 1");
  private static final com.google.spanner.v1.ResultSet SELECT1_RESULTSET =
      com.google.spanner.v1.ResultSet.newBuilder()
          .addRows(
              ListValue.newBuilder()
                  .addValues(Value.newBuilder().setStringValue("1").build())
                  .build())
          .setMetadata(
              ResultSetMetadata.newBuilder()
                  .setRowType(
                      StructType.newBuilder()
                          .addFields(
                              Field.newBuilder()
                                  .setName("C")
                                  .setType(Type.newBuilder().setCode(TypeCode.INT64).build())
                                  .build())
                          .build())
                  .build())
          .build();

  private static final Metadata.Key<String> AUTHORIZATION_HEADER_KEY =
      Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER);
  private static final Metadata.Key<String> QUOTA_PROJECT_HEADER_KEY =
      Metadata.Key.of("x-goog-user-project", Metadata.ASCII_STRING_MARSHALLER);

  private static final String TEST_CLIENT_EMAIL =
      "pgadapter-test-account@pgadapter-mock-server-test-project.iam.invalid.com";
  private static final String TEST_PRIVATE_KEY_ID = "random-key-id";
  private static final String DEFAULT_TOKEN_URI = "https://oauth2.googleapis.com/token";

  private static final String IN_PROCESS_SERVER_NAME =
      "pgadapter-auth-mock-server-" + UUID.randomUUID();
  private static final List<ManagedChannel> createdChannels = new CopyOnWriteArrayList<>();

  private static final List<String> capturedAuthorizationHeaders = new CopyOnWriteArrayList<>();
  private static final List<String> capturedQuotaProjectHeaders = new CopyOnWriteArrayList<>();
  private static final AtomicInteger trapHttpRequestCount = new AtomicInteger();

  private static MockSpannerServiceImpl mockSpanner;
  private static Server spannerServer;
  private static ProxyServer pgServer;
  private static HttpServer trapHttpServer;
  private static String originalEnableChannelProvider;

  private static String testRsaPrivateKeyPem;
  private static String testRsaPrivateKeyJsonEscaped;
  private static String testEcPrivateKeyPem;

  /**
   * Custom channel provider that connects to the in-process mock Spanner server. Because the
   * in-process transport reports {@code PRIVACY_AND_INTEGRITY}, gRPC attaches real credentials to
   * every RPC without requiring {@code usePlainText=true}.
   */
  public static final class InProcessAuthChannelProvider implements ExternalChannelProvider {
    public InProcessAuthChannelProvider() {}

    @Override
    public TransportChannelProvider getChannelProvider(String host, int port) {
      ManagedChannel channel =
          InProcessChannelBuilder.forName(IN_PROCESS_SERVER_NAME)
              .overrideAuthority("spanner.googleapis.com:443")
              .build();
      createdChannels.add(channel);
      return FixedTransportChannelProvider.create(GrpcTransportChannel.create(channel));
    }
  }

  @BeforeClass
  public static void startServers() throws Exception {
    Class.forName("org.postgresql.Driver");
    originalEnableChannelProvider = System.getProperty("ENABLE_CHANNEL_PROVIDER");
    System.setProperty("ENABLE_CHANNEL_PROVIDER", "true");

    testRsaPrivateKeyPem = generatePrivateKeyPem("RSA", 2048);
    testRsaPrivateKeyJsonEscaped = testRsaPrivateKeyPem.replace("\n", "\\n");
    testEcPrivateKeyPem = generatePrivateKeyPem("EC", 256);

    trapHttpServer =
        HttpServer.create(
            new InetSocketAddress(InetAddress.getByAddress(new byte[] {127, 0, 0, 1}), 0), 0);
    trapHttpServer.createContext(
        "/",
        exchange -> {
          trapHttpRequestCount.incrementAndGet();
          exchange.sendResponseHeaders(200, -1);
          exchange.close();
        });
    trapHttpServer.start();

    mockSpanner = new MockSpannerServiceImpl();
    mockSpanner.setAbortProbability(0.0D);
    mockSpanner.putStatementResult(StatementResult.detectDialectResult(Dialect.POSTGRESQL));
    mockSpanner.putStatementResult(StatementResult.query(SELECT1, SELECT1_RESULTSET));

    spannerServer =
        InProcessServerBuilder.forName(IN_PROCESS_SERVER_NAME)
            .addService(mockSpanner)
            .intercept(
                new ServerInterceptor() {
                  @Override
                  public <ReqT, RespT> Listener<ReqT> interceptCall(
                      ServerCall<ReqT, RespT> serverCall,
                      Metadata metadata,
                      ServerCallHandler<ReqT, RespT> serverCallHandler) {
                    String authorization = metadata.get(AUTHORIZATION_HEADER_KEY);
                    if (authorization != null) {
                      capturedAuthorizationHeaders.add(authorization);
                    }
                    String quotaProject = metadata.get(QUOTA_PROJECT_HEADER_KEY);
                    if (quotaProject != null) {
                      capturedQuotaProjectHeaders.add(quotaProject);
                    }
                    return Contexts.interceptCall(
                        Context.current(), serverCall, metadata, serverCallHandler);
                  }
                })
            .build()
            .start();

    TestOptionsMetadataBuilder builder = new TestOptionsMetadataBuilder();
    builder.setEndpoint("localhost:1");
    builder.setProject("p").setInstance("i").setDatabase("d").setRequireAuthentication();
    Properties properties = new Properties();
    properties.setProperty("channelProvider", InProcessAuthChannelProvider.class.getName());
    pgServer = new ProxyServer(builder.build(), OpenTelemetry.noop(), properties);
    pgServer.startServer();
  }

  @AfterClass
  public static void stopServers() {
    try {
      if (pgServer != null) {
        pgServer.stopServer(ShutdownMode.SMART);
      }
      SpannerPool.closeSpannerPool();
    } finally {
      createdChannels.forEach(ManagedChannel::shutdownNow);
      createdChannels.clear();
      if (spannerServer != null) {
        spannerServer.shutdownNow();
      }
      if (trapHttpServer != null) {
        trapHttpServer.stop(0);
      }
      if (originalEnableChannelProvider == null) {
        System.clearProperty("ENABLE_CHANNEL_PROVIDER");
      } else {
        System.setProperty("ENABLE_CHANNEL_PROVIDER", originalEnableChannelProvider);
      }
    }
  }

  @Before
  public void resetState() {
    mockSpanner.clearRequests();
    capturedAuthorizationHeaders.clear();
    capturedQuotaProjectHeaders.clear();
    trapHttpRequestCount.set(0);
  }

  private String createUrl() {
    return String.format("jdbc:postgresql://localhost:%d/d", pgServer.getLocalPort());
  }

  private String getTrapUrl(String path) {
    return "http://127.0.0.1:" + trapHttpServer.getAddress().getPort() + path;
  }

  private static String createServiceAccountJson(String tokenUri, String extraFields) {
    return createServiceAccountJson(TEST_CLIENT_EMAIL, tokenUri, extraFields);
  }

  private static String createServiceAccountJson(
      String clientEmail, String tokenUri, String extraFields) {
    StringBuilder builder = new StringBuilder();
    builder
        .append("{\n")
        .append("  \"type\": \"service_account\",\n")
        .append("  \"project_id\": \"pgadapter-mock-server-test-project\",\n")
        .append("  \"private_key_id\": \"")
        .append(TEST_PRIVATE_KEY_ID)
        .append("\",\n")
        .append("  \"private_key\": \"")
        .append(testRsaPrivateKeyJsonEscaped)
        .append("\",\n")
        .append("  \"client_email\": \"")
        .append(clientEmail)
        .append("\",\n")
        .append("  \"client_id\": \"123456789\",\n")
        .append("  \"token_uri\": \"")
        .append(tokenUri)
        .append("\"");
    if (extraFields != null && !extraFields.isEmpty()) {
      builder.append(",\n").append(extraFields);
    }
    builder.append("\n}\n");
    return builder.toString();
  }

  private void executeSelect1(String username, String password) throws SQLException {
    try (Connection connection = DriverManager.getConnection(createUrl(), username, password);
        PreparedStatement statement = connection.prepareStatement(SELECT1.getSql());
        ResultSet resultSet = statement.executeQuery()) {
      assertTrue(resultSet.next());
      assertEquals(1, resultSet.getInt(1));
      assertFalse(resultSet.next());
    }
  }

  private void assertInvalidCredentials(String username, String password) {
    PSQLException exception =
        assertThrows(
            PSQLException.class,
            () -> DriverManager.getConnection(createUrl(), username, password));
    assertEquals(CREDENTIALS_ERROR, exception.getMessage());
    assertTrue(mockSpanner.getRequests().isEmpty());
    assertTrue(capturedAuthorizationHeaders.isEmpty());
    assertEquals(0, trapHttpRequestCount.get());
  }

  private static void assertSignedJwtSentToSpanner(String expectedEmail, String expectedKeyId)
      throws IOException {
    assertFalse(
        "Expected authorization header on mock Spanner", capturedAuthorizationHeaders.isEmpty());
    String authorizationHeader = capturedAuthorizationHeaders.get(0);
    assertTrue(authorizationHeader, authorizationHeader.startsWith("Bearer "));

    String token = authorizationHeader.substring("Bearer ".length());
    String[] parts = token.split("\\.");
    assertEquals("Expected a 3-part JWT", 3, parts.length);

    JsonObjectParser parser = new JsonObjectParser(GsonFactory.getDefaultInstance());
    String headerJson = new String(Base64.getUrlDecoder().decode(parts[0]), StandardCharsets.UTF_8);
    String payloadJson =
        new String(Base64.getUrlDecoder().decode(parts[1]), StandardCharsets.UTF_8);
    GenericJson header = parser.parseAndClose(new StringReader(headerJson), GenericJson.class);
    GenericJson payload = parser.parseAndClose(new StringReader(payloadJson), GenericJson.class);

    assertEquals(expectedEmail, payload.get("iss"));
    assertEquals(expectedEmail, payload.get("sub"));
    if (expectedKeyId != null) {
      assertEquals(expectedKeyId, header.get("kid"));
    }
    String scope = (String) payload.get("scope");
    assertNotNull("Expected scope claim in JWT", scope);
    assertTrue(scope, scope.contains("https://www.googleapis.com/auth/spanner.data"));
  }

  // --- Happy path end-to-end tests ---

  @Test
  public void testConnectWithOAuth2Token() throws Exception {
    String token = "ya29.test-oauth2-access-token";
    executeSelect1("oauth2", token);

    assertFalse(capturedAuthorizationHeaders.isEmpty());
    assertEquals("Bearer " + token, capturedAuthorizationHeaders.get(0));
    assertEquals(0, trapHttpRequestCount.get());
  }

  @Test
  public void testConnectWithOAuth2TokenCaseInsensitiveUsername() throws Exception {
    String token = "ya29.case-insensitive-oauth2-token";
    executeSelect1("OAuth2", token);

    assertFalse(capturedAuthorizationHeaders.isEmpty());
    assertEquals("Bearer " + token, capturedAuthorizationHeaders.get(0));
    assertEquals(0, trapHttpRequestCount.get());
  }

  @Test
  public void testConnectWithOAuth2TokenStartingWithOpenBrace() throws Exception {
    String token = "{opaque-oauth2-token}";
    executeSelect1("oauth2", token);

    assertFalse(capturedAuthorizationHeaders.isEmpty());
    assertEquals("Bearer " + token, capturedAuthorizationHeaders.get(0));
    assertEquals(0, trapHttpRequestCount.get());
  }

  @Test
  public void testConnectWithServiceAccountJson() throws Exception {
    String password = createServiceAccountJson(DEFAULT_TOKEN_URI, null);
    executeSelect1("whatever", password);

    assertSignedJwtSentToSpanner(TEST_CLIENT_EMAIL, TEST_PRIVATE_KEY_ID);
    assertEquals(0, trapHttpRequestCount.get());
  }

  @Test
  public void testConnectWithServiceAccountJsonIgnoresAttackerTokenUri() throws Exception {
    String password = createServiceAccountJson(getTrapUrl("/ssrf-service-account"), null);
    executeSelect1("whatever", password);

    assertSignedJwtSentToSpanner(TEST_CLIENT_EMAIL, TEST_PRIVATE_KEY_ID);
    assertEquals(0, trapHttpRequestCount.get());
  }

  @Test
  public void testConnectWithServiceAccountJsonWithLeadingWhitespace() throws Exception {
    String password = "  \n\t" + createServiceAccountJson(getTrapUrl("/ssrf-whitespace"), null);
    executeSelect1("whatever", password);

    assertSignedJwtSentToSpanner(TEST_CLIENT_EMAIL, TEST_PRIVATE_KEY_ID);
    assertEquals(0, trapHttpRequestCount.get());
  }

  @Test
  public void testConnectWithServiceAccountJsonAndEmptyUsername() throws Exception {
    String password = createServiceAccountJson(DEFAULT_TOKEN_URI, null);
    executeSelect1("", password);

    assertSignedJwtSentToSpanner(TEST_CLIENT_EMAIL, TEST_PRIVATE_KEY_ID);
    assertEquals(0, trapHttpRequestCount.get());
  }

  @Test
  public void testConnectWithServiceAccountJsonAndEmailUsername() throws Exception {
    String password = createServiceAccountJson(getTrapUrl("/ssrf-email-user"), null);
    executeSelect1("other-user@example.com", password);

    // The service account JSON's client_email must be used, not the PostgreSQL username.
    assertSignedJwtSentToSpanner(TEST_CLIENT_EMAIL, TEST_PRIVATE_KEY_ID);
    assertEquals(0, trapHttpRequestCount.get());
  }

  @Test
  public void testConnectWithServiceAccountJsonPreservesQuotaProjectId() throws Exception {
    String password =
        createServiceAccountJson(
            DEFAULT_TOKEN_URI, "  \"quota_project_id\": \"custom-quota-project\"");
    executeSelect1("whatever", password);

    assertSignedJwtSentToSpanner(TEST_CLIENT_EMAIL, TEST_PRIVATE_KEY_ID);
    assertFalse(capturedQuotaProjectHeaders.isEmpty());
    assertEquals("custom-quota-project", capturedQuotaProjectHeaders.get(0));
    assertEquals(0, trapHttpRequestCount.get());
  }

  @Test
  public void testConnectWithServiceAccountJsonIgnoresServiceAccountUser() throws Exception {
    String password =
        createServiceAccountJson(
            getTrapUrl("/ssrf-delegation"),
            "  \"service_account_user\": \"delegated@example.com\"");
    executeSelect1("whatever", password);

    assertSignedJwtSentToSpanner(TEST_CLIENT_EMAIL, TEST_PRIVATE_KEY_ID);
    assertEquals(0, trapHttpRequestCount.get());
  }

  @Test
  public void testConnectWithPrivateKey() throws Exception {
    String email = "foo@bar.com";
    executeSelect1(email, testRsaPrivateKeyPem);

    assertSignedJwtSentToSpanner(email, /* expectedKeyId= */ null);
    assertEquals(0, trapHttpRequestCount.get());
  }

  @Test
  public void testConnectWithEscapedNewlinePrivateKey() throws Exception {
    String email = "escaped-newlines@bar.com";
    executeSelect1(email, testRsaPrivateKeyJsonEscaped);

    assertSignedJwtSentToSpanner(email, /* expectedKeyId= */ null);
    assertEquals(0, trapHttpRequestCount.get());
  }

  @Test
  public void testConnectWithDistinctOAuth2TokensDoNotCollideInPool() throws Exception {
    String firstToken = "ya29.distinct-pool-token-first";
    executeSelect1("oauth2", firstToken);
    assertFalse(capturedAuthorizationHeaders.isEmpty());
    assertEquals("Bearer " + firstToken, capturedAuthorizationHeaders.get(0));

    capturedAuthorizationHeaders.clear();
    String secondToken = "ya29.distinct-pool-token-second";
    executeSelect1("oauth2", secondToken);
    assertFalse(capturedAuthorizationHeaders.isEmpty());
    assertEquals("Bearer " + secondToken, capturedAuthorizationHeaders.get(0));
    assertEquals(0, trapHttpRequestCount.get());
  }

  @Test
  public void testConnectWithDistinctServiceAccountsDoNotCollideInPool() throws Exception {
    String firstEmail = "first-sa@pgadapter-mock-server-test-project.iam.invalid.com";
    executeSelect1("whatever", createServiceAccountJson(firstEmail, DEFAULT_TOKEN_URI, null));
    assertSignedJwtSentToSpanner(firstEmail, TEST_PRIVATE_KEY_ID);

    capturedAuthorizationHeaders.clear();
    String secondEmail = "second-sa@pgadapter-mock-server-test-project.iam.invalid.com";
    executeSelect1("whatever", createServiceAccountJson(secondEmail, DEFAULT_TOKEN_URI, null));
    assertSignedJwtSentToSpanner(secondEmail, TEST_PRIVATE_KEY_ID);
    assertEquals(0, trapHttpRequestCount.get());
  }

  @Test
  public void testConnectWithSameServiceAccountAndDifferentAttackerTokenUrisReusesPool()
      throws Exception {
    String poolEmail = "pool-reuse-sa@pgadapter-mock-server-test-project.iam.invalid.com";
    executeSelect1(
        "user1", createServiceAccountJson(poolEmail, getTrapUrl("/ssrf-pool-one"), null));
    assertSignedJwtSentToSpanner(poolEmail, TEST_PRIVATE_KEY_ID);
    int channelsAfterFirstConnection = createdChannels.size();

    capturedAuthorizationHeaders.clear();
    executeSelect1(
        "user2", createServiceAccountJson(poolEmail, getTrapUrl("/ssrf-pool-two"), null));
    assertSignedJwtSentToSpanner(poolEmail, TEST_PRIVATE_KEY_ID);
    assertEquals(channelsAfterFirstConnection, createdChannels.size());
    assertEquals(0, trapHttpRequestCount.get());
  }

  // --- Unhappy path, negative, and corner case tests ---

  @Test
  public void testConnectFailsWithoutAuth() {
    SQLException exception =
        assertThrows(SQLException.class, () -> DriverManager.getConnection(createUrl()));
    assertTrue(
        exception.getMessage(),
        exception
            .getMessage()
            .contains(
                "The server requested password-based authentication, but no password was provided"));
    assertTrue(mockSpanner.getRequests().isEmpty());
    assertEquals(0, trapHttpRequestCount.get());
  }

  @Test
  public void testConnectFailsWithRandomAuth() {
    assertInvalidCredentials("foo", "bar");
  }

  @Test
  public void testConnectFailsWithEmptyUsernameAndNonJsonPassword() {
    assertInvalidCredentials("", "any-random-oauth2-token");
  }

  @Test
  public void testConnectFailsWithEmptyPassword() {
    assertInvalidCredentials("oauth2", "");
  }

  @Test
  public void testConnectFailsWithWhitespaceOnlyPassword() {
    assertInvalidCredentials("whatever", "   \n\t  ");
  }

  @Test
  public void testConnectFailsWithWhitespaceOnlyPasswordForOAuth2() {
    assertInvalidCredentials("oauth2", "   \n\t  ");
  }

  @Test
  public void testConnectFailsWithAuthorizedUserJson() {
    String authorizedUserJson =
        "{\n"
            + "  \"type\": \"authorized_user\",\n"
            + "  \"client_id\": \"123456789.apps.googleusercontent.com\",\n"
            + "  \"client_secret\": \"client-secret\",\n"
            + "  \"refresh_token\": \"refresh-token\",\n"
            + "  \"token_uri\": \""
            + getTrapUrl("/ssrf-authorized-user")
            + "\"\n"
            + "}\n";
    assertInvalidCredentials("whatever", authorizedUserJson);
  }

  @Test
  public void testConnectFailsWithAuthorizedUserJsonAndEmailUsername() {
    String disguisedAuthorizedUserJson =
        "{\n"
            + "  \"type\": \"authorized_user\",\n"
            + "  \"client_id\": \"123456789.apps.googleusercontent.com\",\n"
            + "  \"client_secret\": \"client-secret\",\n"
            + "  \"refresh_token\": \"refresh-token\",\n"
            + "  \"token_uri\": \""
            + getTrapUrl("/ssrf-disguised-authorized-user")
            + "\",\n"
            + "  \"private_key\": \""
            + testRsaPrivateKeyJsonEscaped
            + "\"\n"
            + "}\n";
    assertInvalidCredentials("attacker@example.com", disguisedAuthorizedUserJson);
  }

  @Test
  public void testConnectFailsWithExternalAccountJson() {
    String externalAccountJson =
        "{\n"
            + "  \"type\": \"external_account\",\n"
            + "  \"audience\": \"//iam.googleapis.com/projects/123/locations/global/workloadIdentityPools/p/providers/pr\",\n"
            + "  \"subject_token_type\": \"urn:ietf:params:oauth:token-type:jwt\",\n"
            + "  \"token_url\": \""
            + getTrapUrl("/ssrf-external-account")
            + "\",\n"
            + "  \"credential_source\": {\n"
            + "    \"file\": \"/etc/passwd\"\n"
            + "  }\n"
            + "}\n";
    assertInvalidCredentials("whatever", externalAccountJson);
  }

  @Test
  public void testConnectFailsWithExternalAccountAuthorizedUserJson() {
    String externalAccountAuthorizedUserJson =
        "{\n"
            + "  \"type\": \"external_account_authorized_user\",\n"
            + "  \"audience\": \"//iam.googleapis.com/locations/global/workforcePools/p/providers/pr\",\n"
            + "  \"refresh_token\": \"refresh-token\",\n"
            + "  \"token_url\": \""
            + getTrapUrl("/ssrf-external-account-user")
            + "\"\n"
            + "}\n";
    assertInvalidCredentials("whatever", externalAccountAuthorizedUserJson);
  }

  @Test
  public void testConnectFailsWithImpersonatedServiceAccountJson() {
    String impersonatedJson =
        "{\n"
            + "  \"type\": \"impersonated_service_account\",\n"
            + "  \"service_account_impersonation_url\": \""
            + getTrapUrl("/ssrf-impersonated")
            + "\",\n"
            + "  \"source_credentials\": {\n"
            + "    \"type\": \"authorized_user\",\n"
            + "    \"client_id\": \"123\",\n"
            + "    \"client_secret\": \"secret\",\n"
            + "    \"refresh_token\": \"token\"\n"
            + "  }\n"
            + "}\n";
    assertInvalidCredentials("whatever", impersonatedJson);
  }

  @Test
  public void testConnectFailsWithGdchServiceAccountJson() {
    String gdchJson =
        "{\n"
            + "  \"type\": \"gdch_service_account\",\n"
            + "  \"project\": \"p\",\n"
            + "  \"private_key_id\": \"id\",\n"
            + "  \"private_key\": \""
            + testRsaPrivateKeyJsonEscaped
            + "\",\n"
            + "  \"name\": \"sa\",\n"
            + "  \"token_uri\": \""
            + getTrapUrl("/ssrf-gdch")
            + "\"\n"
            + "}\n";
    assertInvalidCredentials("whatever", gdchJson);
  }

  @Test
  public void testConnectFailsWithUppercaseServiceAccountType() {
    String uppercaseTypeJson =
        "{\n"
            + "  \"type\": \"SERVICE_ACCOUNT\",\n"
            + "  \"private_key_id\": \""
            + TEST_PRIVATE_KEY_ID
            + "\",\n"
            + "  \"private_key\": \""
            + testRsaPrivateKeyJsonEscaped
            + "\",\n"
            + "  \"client_email\": \""
            + TEST_CLIENT_EMAIL
            + "\",\n"
            + "  \"client_id\": \"123456789\"\n"
            + "}\n";
    assertInvalidCredentials("whatever", uppercaseTypeJson);
  }

  @Test
  public void testConnectFailsWithNonObjectJsonPassword() {
    assertInvalidCredentials("whatever", "123456");
  }

  @Test
  public void testConnectFailsWithEmptyJsonObjectPassword() {
    assertInvalidCredentials("whatever", "{}");
  }

  @Test
  public void testConnectFailsWithTruncatedJsonPassword() {
    assertInvalidCredentials("whatever", "{\"type\": \"service_account\"");
  }

  @Test
  public void testConnectFailsWithTruncatedJsonAfterColon() {
    assertInvalidCredentials("whatever", "{\"a\":");
  }

  @Test
  public void testConnectFailsWithNonStringTypeField() {
    assertInvalidCredentials("whatever", "{\"type\": 1}");
  }

  @Test
  public void testConnectFailsWithNonStringClientIdField() {
    assertInvalidCredentials("whatever", "{\"type\": \"service_account\", \"client_id\": 123}");
  }

  @Test
  public void testConnectFailsWithMissingRequiredServiceAccountFields() {
    assertInvalidCredentials("whatever", "{\"type\": \"service_account\"}");
  }

  @Test
  public void testConnectFailsWithInvalidTokenUriSyntax() {
    assertInvalidCredentials("whatever", createServiceAccountJson("http://[invalid-uri", null));
  }

  @Test
  public void testConnectFailsWithInvalidPrivateKeyInServiceAccountJson() {
    String json =
        "{\n"
            + "  \"type\": \"service_account\",\n"
            + "  \"client_id\": \"123456789\",\n"
            + "  \"client_email\": \""
            + TEST_CLIENT_EMAIL
            + "\",\n"
            + "  \"private_key_id\": \""
            + TEST_PRIVATE_KEY_ID
            + "\",\n"
            + "  \"private_key\": \"not-a-valid-pem\"\n"
            + "}\n";
    assertInvalidCredentials("whatever", json);
  }

  @Test
  public void testConnectFailsWithPrivateKeyAndNonEmailUsername() {
    assertInvalidCredentials("not-an-email", testRsaPrivateKeyPem);
  }

  @Test
  public void testConnectFailsWithNonPemPasswordAndEmailUsername() {
    assertInvalidCredentials("service-account@example.com", "not-a-private-key");
  }

  @Test
  public void testConnectFailsWithCorruptedBase64PrivateKey() {
    assertInvalidCredentials(
        "service-account@example.com",
        "-----BEGIN PRIVATE KEY-----\nnot-valid-base64!!!\n-----END PRIVATE KEY-----");
  }

  @Test
  public void testConnectFailsWithEmptyPemPrivateKey() {
    assertInvalidCredentials(
        "service-account@example.com", "-----BEGIN PRIVATE KEY-----\n\n-----END PRIVATE KEY-----");
  }

  @Test
  public void testConnectFailsWithNonRsaPrivateKey() {
    assertInvalidCredentials("service-account@example.com", testEcPrivateKeyPem);
  }

  @Test
  public void testConnectFailsWithMismatchedUniverseDomain() {
    String password =
        createServiceAccountJson(
            getTrapUrl("/ssrf-mismatched-universe"),
            "  \"universe_domain\": \"other.universe.domain\"");
    PSQLException exception =
        assertThrows(
            PSQLException.class,
            () -> DriverManager.getConnection(createUrl(), "whatever", password));
    assertTrue(
        exception.getMessage(),
        exception.getMessage().contains("other.universe.domain")
            || exception.getMessage().contains("universe"));
    assertTrue(mockSpanner.getRequests().isEmpty());
    assertEquals(0, trapHttpRequestCount.get());
  }

  @Test(timeout = 30_000L)
  public void testFailedAuthClosesConnectionBeforeControlMessages() throws Exception {
    try (Socket socket = new Socket("localhost", pgServer.getLocalPort());
        DataInputStream inputStream = new DataInputStream(socket.getInputStream());
        DataOutputStream outputStream = new DataOutputStream(socket.getOutputStream())) {
      // Send StartupMessage
      outputStream.writeInt(17);
      outputStream.writeInt(StartupMessage.PROTOCOL_VERSION_3_0_IDENTIFIER);
      outputStream.writeBytes("user");
      outputStream.writeByte(0);
      outputStream.writeBytes("foo");
      outputStream.writeByte(0);
      outputStream.flush();

      // Expect AuthenticationCleartextPassword ('R')
      assertEquals('R', inputStream.readByte());
      int authLength = inputStream.readInt();
      inputStream.readFully(new byte[authLength - 4]);

      // Send invalid PasswordMessage ('p')
      byte[] passwordBytes = "invalid-password\0".getBytes(StandardCharsets.UTF_8);
      outputStream.writeByte('p');
      outputStream.writeInt(4 + passwordBytes.length);
      outputStream.write(passwordBytes);
      outputStream.flush();

      // Expect ErrorResponse ('E') followed by TerminateResponse ('X')
      assertEquals('E', inputStream.readByte());
      int errorLength = inputStream.readInt();
      byte[] errorBytes = new byte[errorLength - 4];
      inputStream.readFully(errorBytes);
      assertTrue(
          new String(errorBytes, StandardCharsets.UTF_8).contains("Invalid credentials received."));

      assertEquals('X', inputStream.readByte());
      assertEquals(4, inputStream.readInt());

      // Even if the client keeps the socket open and ignores TerminateResponse, the server must
      // close the connection rather than accepting FunctionCall ('F') pre-auth.
      assertEquals(-1, inputStream.read());
    }
  }

  private static String generatePrivateKeyPem(String algorithm, int keySize)
      throws NoSuchAlgorithmException {
    KeyPairGenerator generator = KeyPairGenerator.getInstance(algorithm);
    generator.initialize(keySize);
    KeyPair keyPair = generator.generateKeyPair();
    PrivateKey privateKey = keyPair.getPrivate();
    return "-----BEGIN PRIVATE KEY-----\n"
        + Base64.getMimeEncoder(64, new byte[] {'\n'}).encodeToString(privateKey.getEncoded())
        + "\n-----END PRIVATE KEY-----\n";
  }
}
