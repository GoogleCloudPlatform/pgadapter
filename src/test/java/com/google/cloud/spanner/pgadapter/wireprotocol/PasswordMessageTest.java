// Copyright 2026 Google LLC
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

package com.google.cloud.spanner.pgadapter.wireprotocol;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.auth.Credentials;
import com.google.auth.oauth2.ServiceAccountCredentials;
import com.google.common.collect.ImmutableList;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.NoSuchAlgorithmException;
import java.security.PrivateKey;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/**
 * Focused unit tests for {@link PasswordMessage#checkCredentials(String, String)} covering direct
 * {@link Credentials} behaviors that cannot be triggered solely over JDBC connections, such as
 * direct {@code refreshAccessToken()} calls, null inputs, and {@code equals}/{@code hashCode}
 * caching contracts.
 */
@RunWith(JUnit4.class)
public class PasswordMessageTest {

  private static final URI DEFAULT_TOKEN_URI = URI.create("https://oauth2.googleapis.com/token");
  private static final URI SPANNER_SERVICE_URI = URI.create("https://spanner.googleapis.com/");
  private static final List<String> SPANNER_SCOPES =
      ImmutableList.of(
          "https://www.googleapis.com/auth/spanner.admin",
          "https://www.googleapis.com/auth/spanner.data");
  private static final String TEST_CLIENT_EMAIL =
      "pgadapter-test-account@pgadapter-test-project.iam.gserviceaccount.com";

  private static final AtomicInteger trapHttpRequestCount = new AtomicInteger();

  private static HttpServer trapHttpServer;
  private static String testPrivateKeyPem;
  private static String testPrivateKeyJsonEscaped;

  @BeforeClass
  public static void setUpClass() throws NoSuchAlgorithmException, IOException {
    KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
    generator.initialize(2048);
    KeyPair keyPair = generator.generateKeyPair();
    PrivateKey privateKey = keyPair.getPrivate();
    testPrivateKeyPem =
        "-----BEGIN PRIVATE KEY-----\n"
            + Base64.getMimeEncoder(64, new byte[] {'\n'}).encodeToString(privateKey.getEncoded())
            + "\n-----END PRIVATE KEY-----\n";
    testPrivateKeyJsonEscaped = testPrivateKeyPem.replace("\n", "\\n");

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
  }

  @AfterClass
  public static void tearDownClass() {
    if (trapHttpServer != null) {
      trapHttpServer.stop(0);
    }
  }

  @Before
  public void resetRequestCount() {
    trapHttpRequestCount.set(0);
  }

  private static String getTrapUrl(String path) {
    return "http://127.0.0.1:" + trapHttpServer.getAddress().getPort() + path;
  }

  private static String createServiceAccountJson(String tokenUri, String extraFields) {
    StringBuilder builder = new StringBuilder();
    builder
        .append("{\n")
        .append("  \"type\": \"service_account\",\n")
        .append("  \"project_id\": \"pgadapter-test-project\",\n")
        .append("  \"private_key_id\": \"test-key-id\",\n")
        .append("  \"private_key\": \"")
        .append(testPrivateKeyJsonEscaped)
        .append("\",\n")
        .append("  \"client_email\": \"")
        .append(TEST_CLIENT_EMAIL)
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

  private static void assertBearerTokenPresent(Map<String, List<String>> metadata) {
    assertNotNull(metadata);
    List<String> authorizationHeaders = metadata.get("Authorization");
    assertNotNull(authorizationHeaders);
    assertEquals(1, authorizationHeaders.size());
    assertTrue(authorizationHeaders.get(0).startsWith("Bearer "));
  }

  @Test
  public void testCheckCredentials_nullPasswordWithOAuth2UsernameReturnsNull() {
    assertNull(PasswordMessage.checkCredentials("oauth2", null));
  }

  @Test
  public void testCheckCredentials_nullPasswordWithEmailUsernameReturnsNull() {
    assertNull(PasswordMessage.checkCredentials("user@example.com", null));
  }

  @Test
  public void testCheckCredentials_nullUsernameWithServiceAccountJsonSucceeds() {
    String serviceAccountJson = createServiceAccountJson(DEFAULT_TOKEN_URI.toString(), null);
    Credentials credentials = PasswordMessage.checkCredentials(null, serviceAccountJson);
    assertTrue(credentials instanceof ServiceAccountCredentials);
    assertEquals(TEST_CLIENT_EMAIL, ((ServiceAccountCredentials) credentials).getClientEmail());
  }

  @Test
  public void testCheckCredentials_nullUsernameWithPrivateKeyReturnsNull() {
    assertNull(PasswordMessage.checkCredentials(null, testPrivateKeyPem));
  }

  @Test
  public void testCheckCredentials_embeddedNullInOAuth2TokenReturnsNull() {
    assertNull(PasswordMessage.checkCredentials("oauth2", "ya29.token\0suffix"));
  }

  @Test
  public void testCheckCredentials_embeddedNullInJsonReturnsNull() {
    String jsonWithNull =
        createServiceAccountJson(DEFAULT_TOKEN_URI.toString(), null).replace("123456789", "123\0");
    assertNull(PasswordMessage.checkCredentials("whatever", jsonWithNull));
  }

  @Test
  public void testCheckCredentials_serviceAccountJsonResetsAttackerTokenUri() {
    String serviceAccountJson = createServiceAccountJson(getTrapUrl("/ssrf"), null);
    Credentials credentials = PasswordMessage.checkCredentials("whatever", serviceAccountJson);
    assertTrue(credentials instanceof ServiceAccountCredentials);
    assertEquals(DEFAULT_TOKEN_URI, ((ServiceAccountCredentials) credentials).getTokenServerUri());
    assertEquals(0, trapHttpRequestCount.get());
  }

  @Test
  public void testCheckCredentials_serviceAccountJsonBlocksRefreshAccessToken() {
    String serviceAccountJson = createServiceAccountJson(getTrapUrl("/ssrf"), null);
    ServiceAccountCredentials credentials =
        (ServiceAccountCredentials)
            PasswordMessage.checkCredentials("whatever", serviceAccountJson);

    IOException exception = assertThrows(IOException.class, credentials::refreshAccessToken);
    assertTrue(
        exception.getMessage(),
        exception.getMessage().contains("Outbound HTTP requests are disabled"));
    assertEquals(0, trapHttpRequestCount.get());
  }

  @Test
  public void testCheckCredentials_scopedServiceAccountJsonBlocksRefreshAccessToken() {
    String serviceAccountJson = createServiceAccountJson(getTrapUrl("/ssrf"), null);
    ServiceAccountCredentials credentials =
        (ServiceAccountCredentials)
            PasswordMessage.checkCredentials("whatever", serviceAccountJson);
    ServiceAccountCredentials scopedCredentials =
        (ServiceAccountCredentials) credentials.createScoped(SPANNER_SCOPES);

    assertEquals(DEFAULT_TOKEN_URI, scopedCredentials.getTokenServerUri());
    IOException exception = assertThrows(IOException.class, scopedCredentials::refreshAccessToken);
    assertTrue(
        exception.getMessage(),
        exception.getMessage().contains("Outbound HTTP requests are disabled"));
    assertEquals(0, trapHttpRequestCount.get());
  }

  @Test
  public void testCheckCredentials_scopedServiceAccountJsonSignsJwtLocally() throws IOException {
    String serviceAccountJson = createServiceAccountJson(getTrapUrl("/ssrf"), null);
    ServiceAccountCredentials credentials =
        (ServiceAccountCredentials)
            PasswordMessage.checkCredentials("whatever", serviceAccountJson);
    ServiceAccountCredentials scopedCredentials =
        (ServiceAccountCredentials) credentials.createScoped(SPANNER_SCOPES);

    assertBearerTokenPresent(scopedCredentials.getRequestMetadata(SPANNER_SERVICE_URI));
    assertEquals(0, trapHttpRequestCount.get());
  }

  @Test
  public void testCheckCredentials_unscopedServiceAccountJsonSignsJwtLocally() throws IOException {
    String serviceAccountJson = createServiceAccountJson(getTrapUrl("/ssrf"), null);
    ServiceAccountCredentials credentials =
        (ServiceAccountCredentials)
            PasswordMessage.checkCredentials("whatever", serviceAccountJson);

    assertBearerTokenPresent(credentials.getRequestMetadata(SPANNER_SERVICE_URI));
    assertEquals(0, trapHttpRequestCount.get());
  }

  @Test
  public void testCheckCredentials_privateKeyBlocksRefreshAccessToken() {
    ServiceAccountCredentials credentials =
        (ServiceAccountCredentials)
            PasswordMessage.checkCredentials(TEST_CLIENT_EMAIL, testPrivateKeyPem);

    assertEquals(DEFAULT_TOKEN_URI, credentials.getTokenServerUri());
    IOException exception = assertThrows(IOException.class, credentials::refreshAccessToken);
    assertTrue(
        exception.getMessage(),
        exception.getMessage().contains("Outbound HTTP requests are disabled"));
  }

  @Test
  public void testCheckCredentials_scopedPrivateKeySignsJwtLocally() throws IOException {
    ServiceAccountCredentials credentials =
        (ServiceAccountCredentials)
            PasswordMessage.checkCredentials(TEST_CLIENT_EMAIL, testPrivateKeyPem);
    ServiceAccountCredentials scopedCredentials =
        (ServiceAccountCredentials) credentials.createScoped(SPANNER_SCOPES);

    assertBearerTokenPresent(scopedCredentials.getRequestMetadata(SPANNER_SERVICE_URI));
  }

  @Test
  public void testCheckCredentials_serviceAccountJsonPreservesMetadata() throws IOException {
    String extraFields =
        "  \"quota_project_id\": \"custom-quota-project\",\n"
            + "  \"universe_domain\": \"example.universe.domain\"";
    String serviceAccountJson =
        createServiceAccountJson("https://oauth2.example.universe.domain/token", extraFields);

    ServiceAccountCredentials credentials =
        (ServiceAccountCredentials)
            PasswordMessage.checkCredentials("whatever", serviceAccountJson);
    assertEquals("pgadapter-test-project", credentials.getProjectId());
    assertEquals("custom-quota-project", credentials.getQuotaProjectId());
    assertEquals("test-key-id", credentials.getPrivateKeyId());
    assertEquals("123456789", credentials.getClientId());
    assertEquals(TEST_CLIENT_EMAIL, credentials.getClientEmail());
    assertEquals("example.universe.domain", credentials.getUniverseDomain());
    assertEquals(DEFAULT_TOKEN_URI, credentials.getTokenServerUri());
  }

  @Test
  public void testCheckCredentials_customUniverseDomainSignsJwtLocally() throws IOException {
    String extraFields = "  \"universe_domain\": \"example.universe.domain\"";
    String serviceAccountJson =
        createServiceAccountJson(getTrapUrl("/ssrf-custom-universe"), extraFields);

    ServiceAccountCredentials credentials =
        (ServiceAccountCredentials)
            PasswordMessage.checkCredentials("whatever", serviceAccountJson);
    ServiceAccountCredentials scopedCredentials =
        (ServiceAccountCredentials) credentials.createScoped(SPANNER_SCOPES);

    assertEquals("example.universe.domain", scopedCredentials.getUniverseDomain());
    assertBearerTokenPresent(
        scopedCredentials.getRequestMetadata(
            URI.create("https://spanner.example.universe.domain/")));
    assertEquals(0, trapHttpRequestCount.get());
  }

  @Test
  public void testCheckCredentials_identicalServiceAccountJsonProducesEqualCredentials() {
    String serviceAccountJson = createServiceAccountJson(DEFAULT_TOKEN_URI.toString(), null);
    Credentials first = PasswordMessage.checkCredentials("user1", serviceAccountJson);
    Credentials second = PasswordMessage.checkCredentials("user2", serviceAccountJson);

    assertEquals(first, second);
    assertEquals(first.hashCode(), second.hashCode());
  }

  @Test
  public void testCheckCredentials_differentAttackerTokenUrisProduceEqualCredentials() {
    String firstJson = createServiceAccountJson(getTrapUrl("/ssrf-one"), null);
    String secondJson = createServiceAccountJson(getTrapUrl("/ssrf-two"), null);

    Credentials first = PasswordMessage.checkCredentials("user1", firstJson);
    Credentials second = PasswordMessage.checkCredentials("user2", secondJson);

    assertEquals(first, second);
    assertEquals(first.hashCode(), second.hashCode());
  }
}
