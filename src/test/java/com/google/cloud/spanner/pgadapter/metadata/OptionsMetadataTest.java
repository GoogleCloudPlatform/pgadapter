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

package com.google.cloud.spanner.pgadapter.metadata;

import static com.google.cloud.spanner.pgadapter.metadata.OptionsMetadata.DEFAULT_STARTUP_TIMEOUT;
import static com.google.cloud.spanner.pgadapter.metadata.OptionsMetadata.parseSslMode;
import static com.google.cloud.spanner.pgadapter.metadata.OptionsMetadata.toServerVersionNum;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeTrue;

import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.OAuth2Credentials;
import com.google.cloud.NoCredentials;
import com.google.cloud.spanner.DatabaseId;
import com.google.cloud.spanner.ErrorCode;
import com.google.cloud.spanner.InstanceId;
import com.google.cloud.spanner.SessionPoolOptions;
import com.google.cloud.spanner.SpannerException;
import com.google.cloud.spanner.pgadapter.metadata.OptionsMetadata.DdlTransactionMode;
import com.google.cloud.spanner.pgadapter.metadata.OptionsMetadata.SslMode;
import com.google.cloud.spanner.pgadapter.metadata.OptionsMetadata.TextFormat;
import com.google.common.collect.ImmutableMap;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.PrintStream;
import java.time.Duration;
import java.time.ZoneId;
import java.util.Collections;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class OptionsMetadataTest {

  @Test
  public void testDefaultDomainSocketFile() {
    for (String os : new String[] {"ubuntu", "windows"}) {
      OptionsMetadata options =
          new OptionsMetadata(
              Collections.emptyMap(),
              os,
              DEFAULT_STARTUP_TIMEOUT,
              new String[] {"-p", "p", "-i", "i", "-c", "credentials.json"});
      if (options.isWindows()) {
        assertEquals("", options.getSocketFile(5432));
        assertFalse(options.isDomainSocketEnabled());
      } else {
        assertEquals("/tmp" + File.separator + ".s.PGSQL.5432", options.getSocketFile(5432));
        assertTrue(options.isDomainSocketEnabled());
      }
    }
  }

  @Test
  public void testCustomDomainSocketFile() {
    for (String os : new String[] {"ubuntu", "windows"}) {
      OptionsMetadata options =
          new OptionsMetadata(
              Collections.emptyMap(),
              os,
              DEFAULT_STARTUP_TIMEOUT,
              new String[] {"-p p", "-i i", "-c \"\"", "-dir /pgadapter"});
      assertEquals(
          "/pgadapter" + File.separatorChar + ".s.PGSQL.5432", options.getSocketFile(5432));
      assertTrue(options.isDomainSocketEnabled());
    }
  }

  @Test
  public void testDefaultMaxBacklog() {
    OptionsMetadata options =
        new OptionsMetadata(new String[] {"-p", "p", "-i", "i", "-c", "credentials.json"});
    assertEquals(1000, options.getMaxBacklog());
  }

  @Test
  public void testCustomMaxBacklog() {
    OptionsMetadata options =
        new OptionsMetadata(
            new String[] {"-p", "p", "-i", "i", "-max_backlog", "100", "-c", "credentials.json"});
    assertEquals(100, options.getMaxBacklog());
  }

  @Test
  public void testDefaultDescribeCacheOptions() {
    OptionsMetadata options =
        new OptionsMetadata(new String[] {"-p", "p", "-i", "i", "-c", "credentials.json"});
    assertEquals(
        Duration.ofSeconds(Long.MAX_VALUE).toMinutes(), options.getDescribeCacheExpireMinutes());
    assertEquals(5000L, options.getDescribeCacheMaxSize());
  }

  @Test
  public void testCustomDescribeCacheOptions() {
    OptionsMetadata options =
        new OptionsMetadata(
            new String[] {
              "-p",
              "p",
              "-i",
              "i",
              "-describe_cache_expire_minutes",
              "10",
              "-describe_cache_max_size",
              "1000",
              "-c",
              "credentials.json"
            });
    assertEquals(10L, options.getDescribeCacheExpireMinutes());
    assertEquals(1000L, options.getDescribeCacheMaxSize());
  }

  @Test
  public void testDatabaseName() {
    assertFalse(
        new OptionsMetadata(new String[] {"-c", "credentials.json"}).hasDefaultConnectionUrl());
    assertFalse(
        new OptionsMetadata(new String[] {"-p", "p", "-c", "credentials.json"})
            .hasDefaultConnectionUrl());
    assertFalse(
        new OptionsMetadata(new String[] {"-i", "i", "-c", "credentials.json"})
            .hasDefaultConnectionUrl());
    assertFalse(
        new OptionsMetadata(new String[] {"-p", "p", "-i", "i", "-c", "credentials.json"})
            .hasDefaultConnectionUrl());
    assertTrue(
        new OptionsMetadata(
                new String[] {"-p", "p", "-i", "i", "-d", "d", "-c", "credentials.json"})
            .hasDefaultConnectionUrl());
    assertThrows(
        SpannerException.class,
        () -> new OptionsMetadata(new String[] {"-d", "d", "-c", "credentials.json"}));
    assertThrows(
        SpannerException.class,
        () -> new OptionsMetadata(new String[] {"-i", "i", "-d", "d", "-c", "credentials.json"}));
  }

  @Test
  public void testBuildConnectionUrlWithFullPath() {
    assumeTrue(
        System.getProperty(OptionsMetadata.USE_VIRTUAL_THREADS_SYSTEM_PROPERTY_NAME) == null);
    assumeTrue(
        System.getProperty(OptionsMetadata.USE_VIRTUAL_GRPC_TRANSPORT_THREADS_SYSTEM_PROPERTY_NAME)
            == null);

    assertEquals(
        "cloudspanner:/projects/test-project/instances/test-instance/databases/test-database;userAgent=pg-adapter;credentials=credentials.json",
        new OptionsMetadata(new String[] {"-c", "credentials.json"})
            .buildConnectionURL(
                "projects/test-project/instances/test-instance/databases/test-database"));
    assertEquals(
        "cloudspanner:/projects/test-project/instances/test-instance/databases/test-database;userAgent=pg-adapter;credentials=credentials.json",
        new OptionsMetadata(
                new String[] {
                  "-p", "test-project", "-i", "test-instance", "-c", "credentials.json"
                })
            .buildConnectionURL("test-database"));
  }

  @Test
  public void testMissingProjectId() {
    SpannerException spannerException =
        assertThrows(
            SpannerException.class,
            () -> new OptionsMetadata(new String[] {"-i", "my-instance", "-d", "my-db"}));
    assertEquals(ErrorCode.INVALID_ARGUMENT, spannerException.getErrorCode());
  }

  @Test
  public void testMissingInstanceId() {
    SpannerException spannerException =
        assertThrows(
            SpannerException.class,
            () -> new OptionsMetadata(new String[] {"-p", "my-project", "-d", "my-db"}));
    assertEquals(ErrorCode.INVALID_ARGUMENT, spannerException.getErrorCode());
  }

  @Test
  public void testBuildConnectionUrlWithDefaultProjectId() {
    assumeTrue(
        System.getProperty(OptionsMetadata.USE_VIRTUAL_THREADS_SYSTEM_PROPERTY_NAME) == null);
    assumeTrue(
        System.getProperty(OptionsMetadata.USE_VIRTUAL_GRPC_TRANSPORT_THREADS_SYSTEM_PROPERTY_NAME)
            == null);

    OptionsMetadata useDefaultProjectIdOptions =
        new OptionsMetadata(new String[] {"-i", "test-instance", "-c", "credentials.json"}) {
          @Override
          String getDefaultProjectId() {
            return "custom-test-project";
          }
        };
    assertEquals(
        "cloudspanner:/projects/custom-test-project/instances/test-instance/databases/test-database;userAgent=pg-adapter;credentials=credentials.json",
        useDefaultProjectIdOptions.buildConnectionURL("test-database"));
    OptionsMetadata noProjectIdOptions =
        new OptionsMetadata(new String[] {"-i", "test-instance", "-c", "credentials.json"}) {
          @Override
          String getDefaultProjectId() {
            return null;
          }
        };
    SpannerException spannerException =
        assertThrows(
            SpannerException.class, () -> noProjectIdOptions.buildConnectionURL("test-database"));
    assertEquals(ErrorCode.FAILED_PRECONDITION, spannerException.getErrorCode());
  }

  @Test
  public void testBuildConnectionUrlWithDefaultCredentials() {
    assumeTrue(
        System.getProperty(OptionsMetadata.USE_VIRTUAL_THREADS_SYSTEM_PROPERTY_NAME) == null);
    assumeTrue(
        System.getProperty(OptionsMetadata.USE_VIRTUAL_GRPC_TRANSPORT_THREADS_SYSTEM_PROPERTY_NAME)
            == null);

    OptionsMetadata useDefaultCredentials =
        new OptionsMetadata(new String[] {"-p", "test-project", "-i", "test-instance"}) {
          @Override
          void tryGetDefaultCredentials() {}
        };
    assertEquals(
        "cloudspanner:/projects/test-project/instances/test-instance/databases/test-database;userAgent=pg-adapter",
        useDefaultCredentials.buildConnectionURL("test-database"));
    OptionsMetadata noDefaultCredentialsOptions =
        new OptionsMetadata(new String[] {"-p", "test-project", "-i", "test-instance"}) {
          @Override
          void tryGetDefaultCredentials() throws IOException {
            throw new IOException("test exception");
          }
        };
    SpannerException spannerException =
        assertThrows(
            SpannerException.class,
            () -> noDefaultCredentialsOptions.buildConnectionURL("test-database"));
    assertEquals(ErrorCode.FAILED_PRECONDITION, spannerException.getErrorCode());
  }

  @Test
  public void testAuthenticationAndCredentialsNotAllowed() {
    SpannerException exception =
        assertThrows(
            SpannerException.class,
            () -> new OptionsMetadata(new String[] {"-c", "credentials.json", "-a"}));
    assertEquals(ErrorCode.INVALID_ARGUMENT, exception.getErrorCode());
  }

  @Test
  public void testShouldAuthenticate() {
    OptionsMetadata options = new OptionsMetadata(new String[] {"-a"});
    assertTrue(options.shouldAuthenticate());
  }

  @Test
  public void testCredentials() {
    OptionsMetadata options = new OptionsMetadata(new String[] {"-c", "credentials.json"});
    assertFalse(options.shouldAuthenticate());
    assertEquals("credentials.json", options.buildCredentialsFile());
  }

  @Test
  public void testDisableAutoDetectClient() {
    OptionsMetadata options = new OptionsMetadata(new String[] {"-p p", "-i i"});
    assertTrue(options.shouldAutoDetectClient());

    options = new OptionsMetadata(new String[] {"-p p", "-i i", "-disable_auto_detect_client"});
    assertFalse(options.shouldAutoDetectClient());
  }

  @Test
  public void testDeprecatedBinaryFormat() {
    PrintStream originalOut = System.out;
    try {
      ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
      System.setOut(new PrintStream(outputStream));
      OptionsMetadata options = new OptionsMetadata(new String[] {"-p p", "-i i", "-b"});
      assertTrue(options.isBinaryFormat());

      assertEquals(
          "Forcing the server to return results using the binary format is a violation "
              + "of the PostgreSQL wire-protocol. Using this option can cause unexpected errors.\nIt is "
              + "recommended not to use the -b option."
              + System.lineSeparator(),
          outputStream.toString());
    } finally {
      System.setOut(originalOut);
    }
  }

  @Test
  public void testDisablePgCatalogReplacements() {
    OptionsMetadata options = new OptionsMetadata(new String[] {"-p p", "-i i"});
    assertTrue(options.replacePgCatalogTables());

    options =
        new OptionsMetadata(new String[] {"-p p", "-i i", "-disable_pg_catalog_replacements"});
    assertFalse(options.replacePgCatalogTables());
  }

  @Test
  public void testToServerVersionNum() {
    assertEquals("10000", toServerVersionNum("1.0"));
    assertEquals("140001", toServerVersionNum("14.1"));
    assertEquals("80004", toServerVersionNum("8.4"));
    assertEquals("10000", toServerVersionNum("1.0.1"));
    assertEquals("10000", toServerVersionNum("1.0 custom build"));
    assertEquals("10010", toServerVersionNum("1.10 custom build"));
  }

  @Test
  public void testParseSslMode() {
    assertEquals(SslMode.Disable, parseSslMode(null));
    assertEquals(SslMode.Disable, parseSslMode("Disable"));
    assertEquals(SslMode.Disable, parseSslMode("disable"));
    assertEquals(SslMode.Disable, parseSslMode("DISABLE"));
    assertEquals(SslMode.Enable, parseSslMode("Enable"));
    assertEquals(SslMode.Enable, parseSslMode("enable"));
    assertEquals(SslMode.Enable, parseSslMode("ENABLE"));
    assertEquals(SslMode.Require, parseSslMode("Require"));
    assertEquals(SslMode.Require, parseSslMode("require"));
    assertEquals(SslMode.Require, parseSslMode("REQUIRE"));
    assertThrows(IllegalArgumentException.class, () -> parseSslMode("foo"));
  }

  @Test
  public void testSslEnabled() {
    assertFalse(SslMode.Disable.isSslEnabled());
    assertTrue(SslMode.Enable.isSslEnabled());
    assertTrue(SslMode.Require.isSslEnabled());
  }

  @Test
  public void testBuilder() {
    assumeTrue(
        System.getProperty(OptionsMetadata.USE_VIRTUAL_THREADS_SYSTEM_PROPERTY_NAME) == null);
    assumeTrue(
        System.getProperty(OptionsMetadata.USE_VIRTUAL_GRPC_TRANSPORT_THREADS_SYSTEM_PROPERTY_NAME)
            == null);

    assertFalse(
        OptionsMetadata.newBuilder()
            .setProject("my-project")
            .setCredentials(NoCredentials.getInstance())
            .build()
            .hasDefaultInstanceId());
    assertEquals(
        InstanceId.of("my-project", "my-instance"),
        OptionsMetadata.newBuilder()
            .setProject("my-project")
            .setInstance("my-instance")
            .setCredentials(NoCredentials.getInstance())
            .build()
            .getDefaultInstanceId());
    assertEquals(
        DatabaseId.of("my-project", "my-instance", "my-database"),
        OptionsMetadata.newBuilder()
            .setProject("my-project")
            .setInstance("my-instance")
            .setDatabase("my-database")
            .setCredentials(NoCredentials.getInstance())
            .build()
            .getDefaultDatabaseId());
    assertEquals(
        "/path/to/credentials.json",
        OptionsMetadata.newBuilder()
            .setCredentialsFile("/path/to/credentials.json")
            .build()
            .buildCredentialsFile());
    assertNull(OptionsMetadata.newBuilder().build().getCredentials());
    assertEquals(
        NoCredentials.getInstance(),
        OptionsMetadata.newBuilder()
            .setCredentials(NoCredentials.getInstance())
            .build()
            .getCredentials());
    assertNull(
        OptionsMetadata.newBuilder()
            .setCredentials(NoCredentials.getInstance())
            .build()
            .getSessionPoolOptions());
    assertEquals(
        SessionPoolOptions.newBuilder().setMinSessions(500).setMaxSessions(1000).build(),
        OptionsMetadata.newBuilder()
            .setSessionPoolOptions(
                SessionPoolOptions.newBuilder().setMinSessions(500).setMaxSessions(1000).build())
            .setCredentials(NoCredentials.getInstance())
            .build()
            .getSessionPoolOptions());
    assertNull(
        OptionsMetadata.newBuilder()
            .setCredentials(NoCredentials.getInstance())
            .build()
            .getPropertyMap()
            .get("numChannels"));
    assertEquals(
        "4",
        OptionsMetadata.newBuilder()
            .setNumChannels(4)
            .setCredentials(NoCredentials.getInstance())
            .build()
            .getPropertyMap()
            .get("numChannels"));
    assertEquals(
        "16",
        OptionsMetadata.newBuilder()
            .setNumChannels(16)
            .setCredentials(NoCredentials.getInstance())
            .build()
            .getPropertyMap()
            .get("numChannels"));
    assertNull(
        OptionsMetadata.newBuilder()
            .setCredentials(NoCredentials.getInstance())
            .build()
            .getPropertyMap()
            .get("databaseRole"));
    assertEquals(
        "my-role",
        OptionsMetadata.newBuilder()
            .setDatabaseRole("my-role")
            .setCredentials(NoCredentials.getInstance())
            .build()
            .getPropertyMap()
            .get("databaseRole"));
    assertNull(
        OptionsMetadata.newBuilder()
            .setCredentials(NoCredentials.getInstance())
            .build()
            .getPropertyMap()
            .get("usePlainText"));
    assertEquals(
        "true",
        OptionsMetadata.newBuilder()
            .setUsePlainText()
            .setCredentials(NoCredentials.getInstance())
            .build()
            .getPropertyMap()
            .get("usePlainText"));
    assertNull(
        OptionsMetadata.newBuilder()
            .setCredentials(NoCredentials.getInstance())
            .build()
            .getPropertyMap()
            .get("useVirtualThreads"));
    // Virtual threads should not be carried over to the underlying connection. Instead, this
    // option only determines the type of thread that is used for a connection handler.
    assertNull(
        OptionsMetadata.newBuilder()
            .useVirtualThreads()
            .setCredentials(NoCredentials.getInstance())
            .build()
            .getPropertyMap()
            .get("useVirtualThreads"));
    assertNull(
        OptionsMetadata.newBuilder()
            .setCredentials(NoCredentials.getInstance())
            .build()
            .getPropertyMap()
            .get("useVirtualGrpcTransportThreads"));
    assertEquals(
        "true",
        OptionsMetadata.newBuilder()
            .useVirtualGrpcTransportThreads()
            .setCredentials(NoCredentials.getInstance())
            .build()
            .getPropertyMap()
            .get("useVirtualGrpcTransportThreads"));
    assertFalse(OptionsMetadata.newBuilder().build().isUseGrpcTransportVirtualThreads());
    assertTrue(
        OptionsMetadata.newBuilder()
            .useVirtualGrpcTransportThreads()
            .build()
            .isUseGrpcTransportVirtualThreads());
    assertNull(
        OptionsMetadata.newBuilder()
            .setCredentials(NoCredentials.getInstance())
            .build()
            .getPropertyMap()
            .get("enableEndToEndTracing"));
    assertEquals(
        "true",
        OptionsMetadata.newBuilder()
            .setEnableEndToEndTracing(true)
            .setCredentials(NoCredentials.getInstance())
            .build()
            .getPropertyMap()
            .get("enableEndToEndTracing"));
    assertFalse(OptionsMetadata.newBuilder().build().isEnableEndToEndTracing());
    assertTrue(
        OptionsMetadata.newBuilder()
            .setEnableEndToEndTracing(true)
            .build()
            .isEnableEndToEndTracing());
    assertFalse(
        OptionsMetadata.newBuilder()
            .setEnableEndToEndTracing(false)
            .build()
            .isEnableEndToEndTracing());

    assertEquals(
        DdlTransactionMode.Batch,
        OptionsMetadata.newBuilder()
            .setCredentials(NoCredentials.getInstance())
            .build()
            .getDdlTransactionMode());
    assertEquals(
        DdlTransactionMode.AutocommitImplicitTransaction,
        OptionsMetadata.newBuilder()
            .setDdlTransactionMode(DdlTransactionMode.AutocommitImplicitTransaction)
            .setCredentials(NoCredentials.getInstance())
            .build()
            .getDdlTransactionMode());
    assertFalse(
        OptionsMetadata.newBuilder()
            .setCredentials(NoCredentials.getInstance())
            .build()
            .shouldAuthenticate());
    assertTrue(
        OptionsMetadata.newBuilder()
            .setRequireAuthentication()
            .setCredentials(NoCredentials.getInstance())
            .build()
            .shouldAuthenticate());
    assertFalse(
        OptionsMetadata.newBuilder()
            .setCredentials(NoCredentials.getInstance())
            .build()
            .disableLocalhostCheck());
    assertTrue(
        OptionsMetadata.newBuilder()
            .setDisableLocalhostCheck()
            .setCredentials(NoCredentials.getInstance())
            .build()
            .disableLocalhostCheck());
    assertEquals(
        SslMode.Disable,
        OptionsMetadata.newBuilder()
            .setCredentials(NoCredentials.getInstance())
            .build()
            .getSslMode());
    assertEquals(
        SslMode.Require,
        OptionsMetadata.newBuilder()
            .setSslMode(SslMode.Require)
            .setCredentials(NoCredentials.getInstance())
            .build()
            .getSslMode());
    assertEquals(
        0,
        OptionsMetadata.newBuilder()
            .setCredentials(NoCredentials.getInstance())
            .build()
            .getProxyPort());
    assertEquals(
        9999,
        OptionsMetadata.newBuilder()
            .setPort(9999)
            .setCredentials(NoCredentials.getInstance())
            .build()
            .getProxyPort());
    boolean isWindows =
        OptionsMetadata.newBuilder()
            .setCredentials(NoCredentials.getInstance())
            .build()
            .isWindows();
    assertEquals(
        isWindows ? "" : "/tmp/.s.PGSQL.9999",
        OptionsMetadata.newBuilder()
            .setCredentials(NoCredentials.getInstance())
            .build()
            .getSocketFile(9999));
    if (!isWindows) {
      assertEquals(
          "/var/pg/.s.PGSQL.5432",
          OptionsMetadata.newBuilder()
              .setUnixDomainSocketDirectory("/var/pg")
              .setCredentials(NoCredentials.getInstance())
              .build()
              .getSocketFile(5432));
    }
    assertEquals(
        "",
        OptionsMetadata.newBuilder()
            .disableUnixDomainSockets()
            .setCredentials(NoCredentials.getInstance())
            .build()
            .getSocketFile(5432));

    assertThrows(
        SpannerException.class,
        () -> OptionsMetadata.newBuilder().setInstance("my-instance").build());
    assertThrows(
        SpannerException.class,
        () -> OptionsMetadata.newBuilder().setDatabase("my-database").build());
    assertThrows(
        SpannerException.class,
        () ->
            OptionsMetadata.newBuilder()
                .setCredentialsFile("/path/to/credentials.json")
                .setRequireAuthentication()
                .build());
    assertThrows(
        SpannerException.class,
        () ->
            OptionsMetadata.newBuilder()
                .setCredentials(OAuth2Credentials.create(AccessToken.newBuilder().build()))
                .setRequireAuthentication()
                .build());
  }

  @Test
  public void testStripJdbcPrefix() {
    assertEquals(
        "cloudspanner:/projects/my-project/instances/my-instance/databases/my-database",
        new OptionsMetadata(
                Collections.emptyMap(),
                "linux",
                "jdbc:cloudspanner:/projects/my-project/instances/my-instance/databases/my-database",
                5432,
                TextFormat.POSTGRESQL,
                false,
                false,
                false,
                false,
                null)
            .getDefaultConnectionUrl());
  }

  @Test
  public void testBuildConnectionUrlWithEmulator() {
    assertEquals(
        "cloudspanner://localhost:9010/projects/my-project/instances/my-instance/databases/my-database;userAgent=pg-adapter;usePlainText=true",
        OptionsMetadata.newBuilder()
            .setEnvironment(ImmutableMap.of("SPANNER_EMULATOR_HOST", "localhost:9010"))
            .build()
            .buildConnectionURL("projects/my-project/instances/my-instance/databases/my-database"));
    assertEquals(
        "cloudspanner://localhost:9010/projects/my-project/instances/my-instance/databases/my-database;userAgent=pg-adapter;usePlainText=true",
        OptionsMetadata.newBuilder()
            .setRequireAuthentication()
            .setEnvironment(ImmutableMap.of("SPANNER_EMULATOR_HOST", "localhost:9010"))
            .build()
            .buildConnectionURL("projects/my-project/instances/my-instance/databases/my-database"));
  }

  @Test
  public void testSecurityDatabaseNameValidation() {
    OptionsMetadata pinnedOptions =
        OptionsMetadata.newBuilder()
            .setProject("pinned-project")
            .setInstance("pinned-instance")
            .setCredentials(NoCredentials.getInstance())
            .build();

    // Null or empty database name is rejected.
    SpannerException nullException =
        assertThrows(SpannerException.class, () -> pinnedOptions.buildConnectionURL(null));
    assertEquals(ErrorCode.INVALID_ARGUMENT, nullException.getErrorCode());

    SpannerException emptyException =
        assertThrows(SpannerException.class, () -> pinnedOptions.buildConnectionURL(""));
    assertEquals(ErrorCode.INVALID_ARGUMENT, emptyException.getErrorCode());

    // Semicolon / query injection in database name is rejected.
    SpannerException semicolonException =
        assertThrows(
            SpannerException.class,
            () -> pinnedOptions.buildConnectionURL("test_db;endpoint=attacker.com:443"));
    assertEquals(ErrorCode.INVALID_ARGUMENT, semicolonException.getErrorCode());

    SpannerException questionMarkException =
        assertThrows(
            SpannerException.class,
            () -> pinnedOptions.buildConnectionURL("test_db?endpoint=attacker.com:443"));
    assertEquals(ErrorCode.INVALID_ARGUMENT, questionMarkException.getErrorCode());

    // Control character injection in database name is rejected.
    SpannerException newlineException =
        assertThrows(SpannerException.class, () -> pinnedOptions.buildConnectionURL("test_db\n"));
    assertEquals(ErrorCode.INVALID_ARGUMENT, newlineException.getErrorCode());

    SpannerException carriageReturnException =
        assertThrows(SpannerException.class, () -> pinnedOptions.buildConnectionURL("test_db\r"));
    assertEquals(ErrorCode.INVALID_ARGUMENT, carriageReturnException.getErrorCode());

    SpannerException nullByteException =
        assertThrows(SpannerException.class, () -> pinnedOptions.buildConnectionURL("test_db\0"));
    assertEquals(ErrorCode.INVALID_ARGUMENT, nullByteException.getErrorCode());

    // Semicolon injection in fully qualified database name is rejected.
    SpannerException fqSemicolonException =
        assertThrows(
            SpannerException.class,
            () ->
                pinnedOptions.buildConnectionURL(
                    "projects/pinned-project/instances/pinned-instance/databases/test_db;endpoint=attacker.com:443"));
    assertEquals(ErrorCode.INVALID_ARGUMENT, fqSemicolonException.getErrorCode());

    // Invalid characters in database name are rejected.
    SpannerException invalidCharsException =
        assertThrows(SpannerException.class, () -> pinnedOptions.buildConnectionURL("../test_db"));
    assertEquals(ErrorCode.INVALID_ARGUMENT, invalidCharsException.getErrorCode());

    // Invalid characters in fully qualified database name are rejected.
    SpannerException invalidFqProjectException =
        assertThrows(
            SpannerException.class,
            () ->
                pinnedOptions.buildConnectionURL(
                    "projects/invalid*project/instances/pinned-instance/databases/test_db"));
    assertEquals(ErrorCode.INVALID_ARGUMENT, invalidFqProjectException.getErrorCode());

    SpannerException invalidFqInstanceException =
        assertThrows(
            SpannerException.class,
            () ->
                pinnedOptions.buildConnectionURL(
                    "projects/pinned-project/instances/invalid*instance/databases/test_db"));
    assertEquals(ErrorCode.INVALID_ARGUMENT, invalidFqInstanceException.getErrorCode());

    SpannerException invalidFqDatabaseException =
        assertThrows(
            SpannerException.class,
            () ->
                pinnedOptions.buildConnectionURL(
                    "projects/pinned-project/instances/pinned-instance/databases/test*db"));
    assertEquals(ErrorCode.INVALID_ARGUMENT, invalidFqDatabaseException.getErrorCode());

    // Fully qualified database name on another project/instance succeeds (as documented in
    // OptionsMetadata and tested in EmulatedPsqlMockServerTest).
    assertEquals(
        "cloudspanner:/projects/other-project/instances/other-instance/databases/test_db;userAgent=pg-adapter",
        pinnedOptions.buildConnectionURL(
            "projects/other-project/instances/other-instance/databases/test_db"));

    // Domain-scoped GCP projects succeed.
    assertEquals(
        "cloudspanner:/projects/example.com:custom-project/instances/pinned-instance/databases/test_db;userAgent=pg-adapter",
        pinnedOptions.buildConnectionURL(
            "projects/example.com:custom-project/instances/pinned-instance/databases/test_db"));

    // Matching project and instance succeed.
    assertEquals(
        "cloudspanner:/projects/pinned-project/instances/pinned-instance/databases/test_db;userAgent=pg-adapter",
        pinnedOptions.buildConnectionURL(
            "projects/pinned-project/instances/pinned-instance/databases/test_db"));

    // Simple database name using default project/instance options succeeds.
    assertEquals(
        "cloudspanner:/projects/pinned-project/instances/pinned-instance/databases/test_db;userAgent=pg-adapter",
        pinnedOptions.buildConnectionURL("test_db"));
  }

  @Test
  public void testUseClientCertParameters() {
    OptionsMetadata options =
        OptionsMetadata.newBuilder().useClientCert("client.crt", "client.key").build();
    assertEquals("client.crt", options.getPropertyMap().get("clientCertificate"));
    assertEquals("client.key", options.getPropertyMap().get("clientKey"));
  }

  @Test
  public void testExperimentalHostConfigurations() {
    assertEquals(
        DatabaseId.of("default", "default", "test_db"),
        (new OptionsMetadata(
                new String[] {
                  "-d", "test_db", "-e", "localhost:8000", "-r", "isExperimentalHost=true"
                }))
            .getDefaultDatabaseId());
    SpannerException spannerException =
        assertThrows(
            SpannerException.class,
            () ->
                new OptionsMetadata(
                    new String[] {
                      "-d", "test_db", "-e", "spanner.googleapis.com:443", "-c", "credentials.json"
                    }));
    assertEquals(ErrorCode.INVALID_ARGUMENT, spannerException.getErrorCode());
    assertEquals(
        DatabaseId.of("default", "default", "test_db"),
        OptionsMetadata.newBuilder()
            .setEndpoint("localhost:8000")
            .setType("omni")
            .setDatabase("test_db")
            .build()
            .getDefaultDatabaseId());
    spannerException =
        assertThrows(
            SpannerException.class,
            () ->
                OptionsMetadata.newBuilder()
                    .setEndpoint("spanner.googleapis.com")
                    .setDatabase("test_db")
                    .build());
    assertEquals(ErrorCode.INVALID_ARGUMENT, spannerException.getErrorCode());
    spannerException =
        assertThrows(
            SpannerException.class,
            () ->
                OptionsMetadata.newBuilder()
                    .setEnvironment(ImmutableMap.of("SPANNER_EMULATOR_HOST", "localhost:9010"))
                    .setEndpoint("localhost:8000")
                    .setDatabase("test_db")
                    .build());
    assertEquals(ErrorCode.INVALID_ARGUMENT, spannerException.getErrorCode());
    assertEquals(
        DatabaseId.of("default", "default", "test_db"),
        OptionsMetadata.newBuilder()
            .setEnvironment(ImmutableMap.of("SPANNER_EMULATOR_HOST", "localhost:9010"))
            .setEndpoint("localhost:8000")
            .setType("omni")
            .setDatabase("test_db")
            .build()
            .getDefaultDatabaseId());
  }

  @Test
  public void testSpannerOmniConfigurations() {
    assertEquals(
        DatabaseId.of("default", "default", "test_db"),
        (new OptionsMetadata(
                new String[] {"-d", "test_db", "-e", "localhost:8000", "-r", "type=omni"}))
            .getDefaultDatabaseId());
    assertEquals(
        DatabaseId.of("default", "default", "test_db"),
        (new OptionsMetadata(
                new String[] {"-d", "test_db", "-e", "localhost:8000", "-r", "Type=OMNI"}))
            .getDefaultDatabaseId());
    assertEquals(
        DatabaseId.of("default", "default", "test_db"),
        (new OptionsMetadata(
                new String[] {
                  "-d", "test_db", "-e", "localhost:8000", "-r", "IsExperimentalHost=true"
                }))
            .getDefaultDatabaseId());
    SpannerException spannerException =
        assertThrows(
            SpannerException.class,
            () ->
                new OptionsMetadata(
                    new String[] {
                      "-d", "test_db", "-e", "spanner.googleapis.com:443", "-c", "credentials.json"
                    }));
    assertEquals(ErrorCode.INVALID_ARGUMENT, spannerException.getErrorCode());
    assertEquals(
        DatabaseId.of("default", "default", "test_db"),
        OptionsMetadata.newBuilder()
            .setEndpoint("localhost:8000")
            .setType("OMNI")
            .setDatabase("test_db")
            .build()
            .getDefaultDatabaseId());
    spannerException =
        assertThrows(
            SpannerException.class,
            () ->
                OptionsMetadata.newBuilder()
                    .setEndpoint("spanner.googleapis.com")
                    .setDatabase("test_db")
                    .build());
    assertEquals(ErrorCode.INVALID_ARGUMENT, spannerException.getErrorCode());
    spannerException =
        assertThrows(
            SpannerException.class,
            () ->
                OptionsMetadata.newBuilder()
                    .setEnvironment(ImmutableMap.of("SPANNER_EMULATOR_HOST", "localhost:9010"))
                    .setEndpoint("localhost:8000")
                    .setDatabase("test_db")
                    .build());
    assertEquals(ErrorCode.INVALID_ARGUMENT, spannerException.getErrorCode());
    assertEquals(
        DatabaseId.of("default", "default", "test_db"),
        OptionsMetadata.newBuilder()
            .setEnvironment(ImmutableMap.of("SPANNER_EMULATOR_HOST", "localhost:9010"))
            .setEndpoint("localhost:8000")
            .setType("OMNI")
            .setDatabase("test_db")
            .build()
            .getDefaultDatabaseId());
  }

  @Test
  public void testDefaultTimeZone() {
    OptionsMetadata options =
        new OptionsMetadata(new String[] {"-p", "p", "-i", "i", "-c", "credentials.json"});
    assertFalse(options.hasDefaultTimeZone());
    assertEquals("UTC", options.getDefaultTimeZone());
  }

  @Test
  public void testCustomTimeZoneShortOption() {
    OptionsMetadata options =
        new OptionsMetadata(
            new String[] {"-p", "p", "-i", "i", "-c", "credentials.json", "-z", "Europe/Berlin"});
    assertTrue(options.hasDefaultTimeZone());
    assertEquals("Europe/Berlin", options.getDefaultTimeZone());
  }

  @Test
  public void testCustomTimeZoneLongOption() {
    OptionsMetadata options =
        new OptionsMetadata(
            new String[] {
              "-p",
              "p",
              "-i",
              "i",
              "-c",
              "credentials.json",
              "-default_time_zone",
              "America/New_York"
            });
    assertTrue(options.hasDefaultTimeZone());
    assertEquals("America/New_York", options.getDefaultTimeZone());
  }

  @Test
  public void testCustomTimeZoneKebabCaseOption() {
    OptionsMetadata options =
        new OptionsMetadata(
            new String[] {
              "-p",
              "p",
              "-i",
              "i",
              "-c",
              "credentials.json",
              "--default-time-zone",
              "America/New_York"
            });
    assertTrue(options.hasDefaultTimeZone());
    assertEquals("America/New_York", options.getDefaultTimeZone());
  }

  @Test
  public void testCustomTimeZoneNormalized() {
    OptionsMetadata optionsUtc =
        new OptionsMetadata(
            new String[] {"-p", "p", "-i", "i", "-c", "credentials.json", "-z", "utc"});
    assertTrue(optionsUtc.hasDefaultTimeZone());
    assertEquals("UTC", optionsUtc.getDefaultTimeZone());

    OptionsMetadata optionsLocal =
        new OptionsMetadata(
            new String[] {"-p", "p", "-i", "i", "-c", "credentials.json", "-z", "localtime"});
    assertTrue(optionsLocal.hasDefaultTimeZone());
    assertEquals(ZoneId.systemDefault().getId(), optionsLocal.getDefaultTimeZone());
  }

  @Test
  public void testCustomTimeZoneSystemProperty() {
    String original = System.getProperty(OptionsMetadata.DEFAULT_TIME_ZONE_SYSTEM_PROPERTY_NAME);
    try {
      System.setProperty(OptionsMetadata.DEFAULT_TIME_ZONE_SYSTEM_PROPERTY_NAME, "Asia/Tokyo");
      OptionsMetadata options =
          new OptionsMetadata(new String[] {"-p", "p", "-i", "i", "-c", "credentials.json"});
      assertTrue(options.hasDefaultTimeZone());
      assertEquals("Asia/Tokyo", options.getDefaultTimeZone());
    } finally {
      if (original != null) {
        System.setProperty(OptionsMetadata.DEFAULT_TIME_ZONE_SYSTEM_PROPERTY_NAME, original);
      } else {
        System.clearProperty(OptionsMetadata.DEFAULT_TIME_ZONE_SYSTEM_PROPERTY_NAME);
      }
    }
  }

  @Test
  public void testInvalidTimeZone() {
    IllegalArgumentException exception =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                new OptionsMetadata(
                    new String[] {
                      "-p", "p", "-i", "i", "-c", "credentials.json", "-z", "Invalid/TimeZone"
                    }));
    assertTrue(
        exception
            .getMessage()
            .contains("Invalid timezone 'Invalid/TimeZone' for default timezone"));
  }

  @Test
  public void testInvalidTimeZoneSystemProperty() {
    String original = System.getProperty(OptionsMetadata.DEFAULT_TIME_ZONE_SYSTEM_PROPERTY_NAME);
    try {
      System.setProperty(
          OptionsMetadata.DEFAULT_TIME_ZONE_SYSTEM_PROPERTY_NAME, "Invalid/TimeZone");
      IllegalArgumentException exception =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  new OptionsMetadata(
                      new String[] {"-p", "p", "-i", "i", "-c", "credentials.json"}));
      assertTrue(
          exception
              .getMessage()
              .contains("Invalid timezone 'Invalid/TimeZone' for default timezone"));
    } finally {
      if (original != null) {
        System.setProperty(OptionsMetadata.DEFAULT_TIME_ZONE_SYSTEM_PROPERTY_NAME, original);
      } else {
        System.clearProperty(OptionsMetadata.DEFAULT_TIME_ZONE_SYSTEM_PROPERTY_NAME);
      }
    }
  }

  @Test
  public void testBuilderDefaultTimeZone() {
    OptionsMetadata options =
        OptionsMetadata.newBuilder()
            .setProject("p")
            .setInstance("i")
            .setCredentials(NoCredentials.getInstance())
            .setDefaultTimeZone("Europe/London")
            .build();
    assertTrue(options.hasDefaultTimeZone());
    assertEquals("Europe/London", options.getDefaultTimeZone());
  }

  @Test
  public void testAllowStartupConnectionOptions() {
    OptionsMetadata defaultOptions =
        new OptionsMetadata(new String[] {"-p", "p", "-i", "i", "-c", "credentials.json"});
    assertNull(defaultOptions.getAllowStartupConnectionOptions());
    assertFalse(defaultOptions.isAllowStartupConnectionOptions());
    assertFalse(defaultOptions.shouldRejectStartupConnectionOptions());

    OptionsMetadata authOptions = new OptionsMetadata(new String[] {"-p", "p", "-i", "i", "-a"});
    assertNull(authOptions.getAllowStartupConnectionOptions());
    assertFalse(authOptions.isAllowStartupConnectionOptions());
    assertTrue(authOptions.shouldRejectStartupConnectionOptions());

    OptionsMetadata sslOptions =
        new OptionsMetadata(
            new String[] {"-p", "p", "-i", "i", "-c", "credentials.json", "-ssl", "Enable"});
    assertNull(sslOptions.getAllowStartupConnectionOptions());
    assertFalse(sslOptions.isAllowStartupConnectionOptions());
    assertTrue(sslOptions.shouldRejectStartupConnectionOptions());

    OptionsMetadata cliEnabledOptions =
        new OptionsMetadata(
            new String[] {
              "-p",
              "p",
              "-i",
              "i",
              "-c",
              "credentials.json",
              "-ssl",
              "Require",
              "-allow_startup_connection_options"
            });
    assertEquals(Boolean.TRUE, cliEnabledOptions.getAllowStartupConnectionOptions());
    assertTrue(cliEnabledOptions.isAllowStartupConnectionOptions());
    assertFalse(cliEnabledOptions.shouldRejectStartupConnectionOptions());

    OptionsMetadata longCliEnabledOptions =
        new OptionsMetadata(
            new String[] {"-p", "p", "-i", "i", "-a", "--allow-startup-connection-options"});
    assertEquals(Boolean.TRUE, longCliEnabledOptions.getAllowStartupConnectionOptions());
    assertTrue(longCliEnabledOptions.isAllowStartupConnectionOptions());
    assertFalse(longCliEnabledOptions.shouldRejectStartupConnectionOptions());

    OptionsMetadata cliEnabledBeforeOtherFlags =
        new OptionsMetadata(
            new String[] {"-allow_startup_connection_options", "-p", "p", "-i", "i", "-a"});
    assertEquals(Boolean.TRUE, cliEnabledBeforeOtherFlags.getAllowStartupConnectionOptions());
    assertTrue(cliEnabledBeforeOtherFlags.isAllowStartupConnectionOptions());
    assertFalse(cliEnabledBeforeOtherFlags.shouldRejectStartupConnectionOptions());

    OptionsMetadata cliExplicitTrueOptions =
        new OptionsMetadata(
            new String[] {"-allow_startup_connection_options", "true", "-p", "p", "-i", "i", "-a"});
    assertEquals(Boolean.TRUE, cliExplicitTrueOptions.getAllowStartupConnectionOptions());
    assertTrue(cliExplicitTrueOptions.isAllowStartupConnectionOptions());
    assertFalse(cliExplicitTrueOptions.shouldRejectStartupConnectionOptions());

    OptionsMetadata cliExplicitFalseOptions =
        new OptionsMetadata(
            new String[] {
              "-p",
              "p",
              "-i",
              "i",
              "-c",
              "credentials.json",
              "-allow_startup_connection_options",
              "false"
            });
    assertEquals(Boolean.FALSE, cliExplicitFalseOptions.getAllowStartupConnectionOptions());
    assertFalse(cliExplicitFalseOptions.isAllowStartupConnectionOptions());
    assertTrue(cliExplicitFalseOptions.shouldRejectStartupConnectionOptions());

    OptionsMetadata longCliExplicitFalseOptions =
        new OptionsMetadata(
            new String[] {
              "-p",
              "p",
              "-i",
              "i",
              "-c",
              "credentials.json",
              "--allow-startup-connection-options=false"
            });
    assertEquals(Boolean.FALSE, longCliExplicitFalseOptions.getAllowStartupConnectionOptions());
    assertFalse(longCliExplicitFalseOptions.isAllowStartupConnectionOptions());
    assertTrue(longCliExplicitFalseOptions.shouldRejectStartupConnectionOptions());

    assertThrows(
        IllegalArgumentException.class,
        () ->
            new OptionsMetadata(
                new String[] {
                  "-p",
                  "p",
                  "-i",
                  "i",
                  "-c",
                  "credentials.json",
                  "-allow_startup_connection_options",
                  "foo"
                }));

    assertThrows(
        IllegalArgumentException.class,
        () ->
            new OptionsMetadata(
                new String[] {
                  "-p",
                  "p",
                  "-i",
                  "i",
                  "-c",
                  "credentials.json",
                  "-allow_startup_connection_options",
                  ""
                }));

    OptionsMetadata mixedCaseTrueOptions =
        new OptionsMetadata(
            new String[] {"-allow_startup_connection_options", "TRUE", "-p", "p", "-i", "i", "-a"});
    assertEquals(Boolean.TRUE, mixedCaseTrueOptions.getAllowStartupConnectionOptions());
    assertFalse(mixedCaseTrueOptions.shouldRejectStartupConnectionOptions());

    OptionsMetadata mixedCaseFalseOptions =
        new OptionsMetadata(
            new String[] {
              "-p",
              "p",
              "-i",
              "i",
              "-c",
              "credentials.json",
              "-allow_startup_connection_options",
              "False"
            });
    assertEquals(Boolean.FALSE, mixedCaseFalseOptions.getAllowStartupConnectionOptions());
    assertTrue(mixedCaseFalseOptions.shouldRejectStartupConnectionOptions());

    OptionsMetadata builderDefaultOptions = OptionsMetadata.newBuilder().build();
    assertNull(builderDefaultOptions.getAllowStartupConnectionOptions());
    assertFalse(builderDefaultOptions.isAllowStartupConnectionOptions());
    assertFalse(builderDefaultOptions.shouldRejectStartupConnectionOptions());

    OptionsMetadata builderExplicitFalseOptions =
        OptionsMetadata.newBuilder().setAllowStartupConnectionOptions(false).build();
    assertEquals(Boolean.FALSE, builderExplicitFalseOptions.getAllowStartupConnectionOptions());
    assertFalse(builderExplicitFalseOptions.isAllowStartupConnectionOptions());
    assertTrue(builderExplicitFalseOptions.shouldRejectStartupConnectionOptions());

    OptionsMetadata builderSslOptions =
        OptionsMetadata.newBuilder().setSslMode(SslMode.Enable).build();
    assertNull(builderSslOptions.getAllowStartupConnectionOptions());
    assertTrue(builderSslOptions.shouldRejectStartupConnectionOptions());

    OptionsMetadata builderSslRequireOptions =
        OptionsMetadata.newBuilder().setSslMode(SslMode.Require).build();
    assertNull(builderSslRequireOptions.getAllowStartupConnectionOptions());
    assertTrue(builderSslRequireOptions.shouldRejectStartupConnectionOptions());

    OptionsMetadata builderEnabledOptions =
        OptionsMetadata.newBuilder()
            .setSslMode(SslMode.Enable)
            .setAllowStartupConnectionOptions(true)
            .build();
    assertEquals(Boolean.TRUE, builderEnabledOptions.getAllowStartupConnectionOptions());
    assertTrue(builderEnabledOptions.isAllowStartupConnectionOptions());
    assertFalse(builderEnabledOptions.shouldRejectStartupConnectionOptions());

    OptionsMetadata builderAuthAllowedOptions =
        OptionsMetadata.newBuilder()
            .setRequireAuthentication()
            .setAllowStartupConnectionOptions(true)
            .build();
    assertEquals(Boolean.TRUE, builderAuthAllowedOptions.getAllowStartupConnectionOptions());
    assertFalse(builderAuthAllowedOptions.shouldRejectStartupConnectionOptions());

    OptionsMetadata builderAuthRejectedOptions =
        OptionsMetadata.newBuilder()
            .setRequireAuthentication()
            .setAllowStartupConnectionOptions(false)
            .build();
    assertEquals(Boolean.FALSE, builderAuthRejectedOptions.getAllowStartupConnectionOptions());
    assertTrue(builderAuthRejectedOptions.shouldRejectStartupConnectionOptions());

    @SuppressWarnings("deprecation")
    OptionsMetadata deprecatedUnauthenticated =
        new OptionsMetadata(
            "cloudspanner:/projects/p/instances/i/databases/d",
            5432,
            TextFormat.POSTGRESQL,
            false,
            false,
            false,
            false,
            null);
    assertNull(deprecatedUnauthenticated.getAllowStartupConnectionOptions());
    assertFalse(deprecatedUnauthenticated.shouldRejectStartupConnectionOptions());

    @SuppressWarnings("deprecation")
    OptionsMetadata deprecatedAuthenticated =
        new OptionsMetadata(
            "cloudspanner:/projects/p/instances/i/databases/d",
            5432,
            TextFormat.POSTGRESQL,
            false,
            true,
            false,
            false,
            null);
    assertNull(deprecatedAuthenticated.getAllowStartupConnectionOptions());
    assertTrue(deprecatedAuthenticated.shouldRejectStartupConnectionOptions());
  }

  @Test
  public void testDefaultMaxMessageLength() {
    OptionsMetadata options =
        new OptionsMetadata(new String[] {"-p", "p", "-i", "i", "-c", "credentials.json"});
    assertEquals(OptionsMetadata.DEFAULT_MAX_MESSAGE_LENGTH, options.getMaxMessageLength());
  }

  @Test
  public void testCustomMaxMessageLength() {
    OptionsMetadata cliOptions =
        new OptionsMetadata(
            new String[] {
              "-p", "p", "-i", "i", "-max_message_length", "200000000", "-c", "credentials.json"
            });
    assertEquals(200_000_000, cliOptions.getMaxMessageLength());

    OptionsMetadata minBoundaryOptions =
        new OptionsMetadata(
            new String[] {
              "-p", "p", "-i", "i", "-max_message_length", "4", "-c", "credentials.json"
            });
    assertEquals(4, minBoundaryOptions.getMaxMessageLength());

    OptionsMetadata maxBoundaryOptions =
        OptionsMetadata.newBuilder()
            .setProject("p")
            .setInstance("i")
            .setCredentials(NoCredentials.getInstance())
            .setMaxMessageLength(OptionsMetadata.MAX_ALLOWED_MESSAGE_LENGTH)
            .build();
    assertEquals(
        OptionsMetadata.MAX_ALLOWED_MESSAGE_LENGTH, maxBoundaryOptions.getMaxMessageLength());

    OptionsMetadata builderOptions =
        OptionsMetadata.newBuilder()
            .setProject("p")
            .setInstance("i")
            .setCredentials(NoCredentials.getInstance())
            .setMaxMessageLength(1024)
            .build();
    assertEquals(1024, builderOptions.getMaxMessageLength());
  }

  @Test
  public void testInvalidMaxMessageLength() {
    for (String invalidCliValue :
        new String[] {"abc", "0", "-1", "3", String.valueOf(Integer.MAX_VALUE)}) {
      assertThrows(
          IllegalArgumentException.class,
          () ->
              new OptionsMetadata(
                  new String[] {
                    "-p",
                    "p",
                    "-i",
                    "i",
                    "-max_message_length",
                    invalidCliValue,
                    "-c",
                    "credentials.json"
                  }));
    }
    assertThrows(
        IllegalArgumentException.class, () -> OptionsMetadata.newBuilder().setMaxMessageLength(-1));
    assertThrows(
        IllegalArgumentException.class, () -> OptionsMetadata.newBuilder().setMaxMessageLength(0));
    assertThrows(
        IllegalArgumentException.class, () -> OptionsMetadata.newBuilder().setMaxMessageLength(3));
    assertThrows(
        IllegalArgumentException.class,
        () -> OptionsMetadata.newBuilder().setMaxMessageLength(Integer.MAX_VALUE));
  }
}
