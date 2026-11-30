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

import static com.google.cloud.spanner.pgadapter.ITPsqlTest.POSTGRES_DATABASE;
import static com.google.cloud.spanner.pgadapter.ITPsqlTest.POSTGRES_HOST;
import static com.google.cloud.spanner.pgadapter.ITPsqlTest.POSTGRES_PASSWORD;
import static com.google.cloud.spanner.pgadapter.ITPsqlTest.POSTGRES_PORT;
import static com.google.cloud.spanner.pgadapter.ITPsqlTest.POSTGRES_USER;
import static com.google.cloud.spanner.pgadapter.ProxyServer.CONNECTION_HANDLERS;
import static com.google.cloud.spanner.pgadapter.statements.CopyToStatement.COPY_BINARY_HEADER;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.junit.Assume.assumeFalse;
import static org.junit.Assume.assumeTrue;

import com.google.cloud.spanner.MockSpannerServiceImpl;
import com.google.cloud.spanner.MockSpannerServiceImpl.SimulatedExecutionTime;
import com.google.cloud.spanner.MockSpannerServiceImpl.StatementResult;
import com.google.cloud.spanner.pgadapter.error.SQLState;
import com.google.cloud.spanner.pgadapter.metadata.OptionsMetadata;
import com.google.cloud.spanner.pgadapter.statements.CopyToStatement;
import com.google.cloud.spanner.pgadapter.wireprotocol.StartupMessage;
import com.google.common.base.Stopwatch;
import com.google.common.base.Strings;
import com.google.common.collect.ImmutableList;
import com.google.common.hash.Hashing;
import com.google.protobuf.ListValue;
import com.google.protobuf.NullValue;
import com.google.protobuf.Value;
import com.google.protobuf.Value.KindCase;
import com.google.protobuf.util.JsonFormat;
import com.google.spanner.v1.CommitRequest;
import com.google.spanner.v1.ExecuteSqlRequest;
import com.google.spanner.v1.Mutation;
import com.google.spanner.v1.Mutation.OperationCase;
import com.google.spanner.v1.RequestOptions.Priority;
import com.google.spanner.v1.ResultSetMetadata;
import com.google.spanner.v1.RollbackRequest;
import com.google.spanner.v1.StructType;
import com.google.spanner.v1.StructType.Field;
import com.google.spanner.v1.Type;
import com.google.spanner.v1.TypeCode;
import io.grpc.Status;
import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.StringReader;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Base64;
import java.util.List;
import java.util.Scanner;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.commons.codec.DecoderException;
import org.apache.commons.codec.binary.Hex;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.Timeout;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.Parameter;
import org.junit.runners.Parameterized.Parameters;
import org.postgresql.PGConnection;
import org.postgresql.copy.CopyIn;
import org.postgresql.copy.CopyManager;
import org.postgresql.core.BaseConnection;
import org.postgresql.core.PGStream;
import org.postgresql.core.QueryExecutorBase;
import org.postgresql.core.v3.QueryExecutorImpl;
import org.postgresql.jdbc.PgConnection;
import org.postgresql.util.PSQLException;

@RunWith(Parameterized.class)
public class CopyInMockServerTest extends AbstractMockServerTest {
  @Rule public Timeout globalTimeout = Timeout.seconds(30);

  @Parameter public boolean useDomainSocket;

  @Parameters(name = "useDomainSocket = {0}")
  public static Object[] data() {
    OptionsMetadata options = new OptionsMetadata(new String[] {"-p p", "-i i"});
    return options.isDomainSocketEnabled() ? new Object[] {true, false} : new Object[] {false};
  }

  @BeforeClass
  public static void loadPgJdbcDriver() throws Exception {
    // Make sure the PG JDBC driver is loaded.
    Class.forName("org.postgresql.Driver");
  }

  /**
   * Creates a JDBC connection string that instructs the PG JDBC driver to use the default extended
   * mode for queries and DML statements.
   */
  private String createUrl() {
    return createUrl("extended");
  }

  private String createUrl(String queryMode) {
    if (useDomainSocket) {
      return String.format(
          "jdbc:postgresql://localhost/?"
              + "socketFactory=org.newsclub.net.unix.AFUNIXSocketFactory$FactoryArg"
              + "&socketFactoryArg=/tmp/.s.PGSQL.%d"
              + "&preferQueryMode=%s",
          pgServer.getLocalPort(), queryMode);
    }
    return String.format(
        "jdbc:postgresql://localhost:%d/?preferQueryMode=%s", pgServer.getLocalPort(), queryMode);
  }

  @Test
  public void testCopyIn() throws SQLException, IOException {
    setupCopyInformationSchemaResults();

    try (Connection connection = DriverManager.getConnection(createUrl())) {
      CopyManager copyManager = new CopyManager(connection.unwrap(BaseConnection.class));
      copyManager.copyIn("COPY users FROM STDIN;", new StringReader("5\t5\t5\n6\t6\t6\n7\t7\t7\n"));

      // Verify that we can use the connection for normal queries.
      try (ResultSet resultSet = connection.createStatement().executeQuery("SELECT 1")) {
        assertTrue(resultSet.next());
        assertEquals(1L, resultSet.getLong(1));
        assertFalse(resultSet.next());
      }
    }

    List<CommitRequest> commitRequests = mockSpanner.getRequestsOfType(CommitRequest.class);
    assertEquals(1, commitRequests.size());
    CommitRequest commitRequest = commitRequests.get(0);
    assertEquals(1, commitRequest.getMutationsCount());
    assertEquals(Priority.PRIORITY_MEDIUM, commitRequest.getRequestOptions().getPriority());

    Mutation mutation = commitRequest.getMutations(0);
    assertEquals(OperationCase.INSERT, mutation.getOperationCase());
    assertEquals(3, mutation.getInsert().getValuesCount());
    assertEquals(3, mutation.getInsert().getColumnsCount());
  }

  @Test
  public void testEndRecord() throws SQLException, IOException {
    setupCopyInformationSchemaResults();

    try (Connection connection = DriverManager.getConnection(createUrl())) {
      CopyManager copyManager = new CopyManager(connection.unwrap(BaseConnection.class));
      copyManager.copyIn("COPY users FROM STDIN;", new StringReader("5\t5\t5\n\\.\n7\t7\t7\n"));
    }

    List<CommitRequest> commitRequests = mockSpanner.getRequestsOfType(CommitRequest.class);
    assertEquals(1, commitRequests.size());
    CommitRequest commitRequest = commitRequests.get(0);
    assertEquals(1, commitRequest.getMutationsCount());

    Mutation mutation = commitRequest.getMutations(0);
    assertEquals(OperationCase.INSERT, mutation.getOperationCase());
    // We should only receive 1 row, as there is an end record in the middle of the stream.
    assertEquals(1, mutation.getInsert().getValuesCount());
    assertEquals(3, mutation.getInsert().getColumnsCount());
  }

  @Test
  public void testCopyUpsert() throws SQLException, IOException {
    setupCopyInformationSchemaResults();

    try (Connection connection = DriverManager.getConnection(createUrl())) {
      connection.createStatement().execute("set spanner.copy_upsert=true");
      CopyManager copyManager = new CopyManager(connection.unwrap(BaseConnection.class));
      copyManager.copyIn("COPY users FROM STDIN;", new StringReader("5\t5\t5\n6\t6\t6\n7\t7\t7\n"));
    }

    List<CommitRequest> commitRequests = mockSpanner.getRequestsOfType(CommitRequest.class);
    assertEquals(1, commitRequests.size());
    CommitRequest commitRequest = commitRequests.get(0);
    assertEquals(1, commitRequest.getMutationsCount());
    assertEquals(1, commitRequest.getMutationsCount());

    Mutation mutation = commitRequest.getMutations(0);
    assertEquals(OperationCase.INSERT_OR_UPDATE, mutation.getOperationCase());
    assertEquals(3, mutation.getInsertOrUpdate().getValuesCount());
    assertEquals(3, mutation.getInsertOrUpdate().getColumnsCount());
  }

  @Test
  public void testCopyInWithPriority() throws SQLException, IOException {
    setupCopyInformationSchemaResults();

    try (Connection connection = DriverManager.getConnection(createUrl())) {
      connection.createStatement().execute("set spanner.copy_commit_priority=low");
      CopyManager copyManager = new CopyManager(connection.unwrap(BaseConnection.class));
      copyManager.copyIn("COPY users FROM STDIN;", new StringReader("5\t5\t5\n"));
    }

    List<CommitRequest> commitRequests = mockSpanner.getRequestsOfType(CommitRequest.class);
    assertEquals(1, commitRequests.size());
    CommitRequest commitRequest = commitRequests.get(0);
    assertEquals(Priority.PRIORITY_LOW, commitRequest.getRequestOptions().getPriority());
  }

  @Test
  public void testCopyInWithMaxCommitDelay() throws SQLException, IOException {
    setupCopyInformationSchemaResults();

    try (Connection connection = DriverManager.getConnection(createUrl())) {
      connection.createStatement().execute("set spanner.max_commit_delay='20ms'");
      CopyManager copyManager = new CopyManager(connection.unwrap(BaseConnection.class));
      copyManager.copyIn("COPY users FROM STDIN;", new StringReader("5\t5\t5\n"));
    }

    List<CommitRequest> commitRequests = mockSpanner.getRequestsOfType(CommitRequest.class);
    assertEquals(1, commitRequests.size());
    CommitRequest commitRequest = commitRequests.get(0);
    assertTrue(commitRequest.hasMaxCommitDelay());
    assertEquals(TimeUnit.MILLISECONDS.toNanos(20), commitRequest.getMaxCommitDelay().getNanos());
  }

  @Test
  public void testCopyInWithColumnNames() throws SQLException, IOException {
    setupCopyInformationSchemaResults();

    try (Connection connection = DriverManager.getConnection(createUrl())) {
      CopyManager copyManager = new CopyManager(connection.unwrap(BaseConnection.class));
      copyManager.copyIn(
          "COPY users (id, name) FROM STDIN;", new StringReader("5\t5\n6\t6\n7\t7\n"));
    }

    List<CommitRequest> commitRequests = mockSpanner.getRequestsOfType(CommitRequest.class);
    assertEquals(1, commitRequests.size());
    CommitRequest commitRequest = commitRequests.get(0);
    assertEquals(1, commitRequest.getMutationsCount());

    Mutation mutation = commitRequest.getMutations(0);
    assertEquals(OperationCase.INSERT, mutation.getOperationCase());
    assertEquals(3, mutation.getInsert().getValuesCount());
    assertEquals(2, mutation.getInsert().getColumnsCount());
    assertEquals("id", mutation.getInsert().getColumns(0));
    assertEquals("name", mutation.getInsert().getColumns(1));
  }

  @Test
  public void testCopyInWithInvalidColumnNames() throws SQLException {
    setupCopyInformationSchemaResults();

    try (Connection connection = DriverManager.getConnection(createUrl())) {
      CopyManager copyManager = new CopyManager(connection.unwrap(BaseConnection.class));
      SQLException sqlException =
          assertThrows(
              SQLException.class,
              () ->
                  copyManager.copyIn(
                      "COPY users (id, foo) FROM STDIN;", new StringReader("5\t5\n6\t6\n7\t7\n")));
      assertEquals("ERROR: Column foo of relation users does not exist", sqlException.getMessage());
    }

    assertEquals(0, mockSpanner.countRequestsOfType(CommitRequest.class));
  }

  @Test
  public void testCopyInNullValues() throws SQLException, IOException {
    setupCopyInformationSchemaResults();

    try (Connection connection = DriverManager.getConnection(createUrl())) {
      CopyManager copyManager = new CopyManager(connection.unwrap(BaseConnection.class));
      copyManager.copyIn(
          "COPY users FROM STDIN;", new StringReader("5\t\\N\t\\N\n6\t\\N\t\\N\n7\t\\N\t\\N\n"));

      // Verify that we can use the connection for normal queries.
      try (ResultSet resultSet = connection.createStatement().executeQuery("SELECT 1")) {
        assertTrue(resultSet.next());
        assertEquals(1L, resultSet.getLong(1));
        assertFalse(resultSet.next());
      }
    }

    List<CommitRequest> commitRequests = mockSpanner.getRequestsOfType(CommitRequest.class);
    assertEquals(1, commitRequests.size());
    CommitRequest commitRequest = commitRequests.get(0);
    assertEquals(1, commitRequest.getMutationsCount());

    Mutation mutation = commitRequest.getMutations(0);
    assertEquals(OperationCase.INSERT, mutation.getOperationCase());
    assertEquals(3, mutation.getInsert().getValuesCount());
    Value nullValue = Value.newBuilder().setNullValue(NullValue.NULL_VALUE).build();
    assertEquals("5", mutation.getInsert().getValues(0).getValues(0).getStringValue());
    assertEquals(nullValue, mutation.getInsert().getValues(0).getValues(1));
    assertEquals(nullValue, mutation.getInsert().getValues(0).getValues(2));
  }

  @Test
  public void testCopyInWithCsvOptions() throws SQLException, IOException {
    setupCopyInformationSchemaResults();

    try (Connection connection = DriverManager.getConnection(createUrl())) {
      CopyManager copyManager = new CopyManager(connection.unwrap(BaseConnection.class));
      copyManager.copyIn(
          "COPY users (id, name) FROM STDIN (format csv, header on, escape '~', quote '$');",
          new StringReader("id,name\n5,$~$five$\n6,$~$six$\n7,$~$seven$\n"));
    }

    List<CommitRequest> commitRequests = mockSpanner.getRequestsOfType(CommitRequest.class);
    assertEquals(1, commitRequests.size());
    CommitRequest commitRequest = commitRequests.get(0);
    assertEquals(1, commitRequest.getMutationsCount());

    Mutation mutation = commitRequest.getMutations(0);
    assertEquals(OperationCase.INSERT, mutation.getOperationCase());
    assertEquals(3, mutation.getInsert().getValuesCount());
    assertEquals(2, mutation.getInsert().getColumnsCount());
    assertEquals("$five", mutation.getInsert().getValues(0).getValues(1).getStringValue());
    assertEquals("$six", mutation.getInsert().getValues(1).getValues(1).getStringValue());
    assertEquals("$seven", mutation.getInsert().getValues(2).getValues(1).getStringValue());
  }

  @Test
  public void testCopyInWithHeaderOutOfOrder() throws SQLException, IOException {
    setupCopyInformationSchemaResults();

    try (Connection connection = DriverManager.getConnection(createUrl())) {
      CopyManager copyManager = new CopyManager(connection.unwrap(BaseConnection.class));
      copyManager.copyIn(
          "COPY users (id, name) FROM STDIN (format csv, header on, escape '~', quote '$');",
          new StringReader("name,id\n$~$five$,5\n$~$six$,6\n$~$seven$,7\n"));
    }

    List<CommitRequest> commitRequests = mockSpanner.getRequestsOfType(CommitRequest.class);
    assertEquals(1, commitRequests.size());
    CommitRequest commitRequest = commitRequests.get(0);
    assertEquals(1, commitRequest.getMutationsCount());

    Mutation mutation = commitRequest.getMutations(0);
    assertEquals(OperationCase.INSERT, mutation.getOperationCase());
    assertEquals(3, mutation.getInsert().getValuesCount());
    assertEquals(2, mutation.getInsert().getColumnsCount());
    assertEquals("id", mutation.getInsert().getColumns(0));
    assertEquals("name", mutation.getInsert().getColumns(1));

    assertEquals("5", mutation.getInsert().getValues(0).getValues(0).getStringValue());
    assertEquals("$five", mutation.getInsert().getValues(0).getValues(1).getStringValue());
    assertEquals("6", mutation.getInsert().getValues(1).getValues(0).getStringValue());
    assertEquals("$six", mutation.getInsert().getValues(1).getValues(1).getStringValue());
    assertEquals("7", mutation.getInsert().getValues(2).getValues(0).getStringValue());
    assertEquals("$seven", mutation.getInsert().getValues(2).getValues(1).getStringValue());
  }

  @Test
  public void testCopyInWithExplicitTransaction() throws SQLException, IOException {
    setupCopyInformationSchemaResults();

    try (Connection connection = DriverManager.getConnection(createUrl())) {
      connection.setAutoCommit(false);

      CopyManager copyManager = new CopyManager(connection.unwrap(BaseConnection.class));
      copyManager.copyIn("COPY users FROM STDIN;", new StringReader("5\t5\t5\n6\t6\t6\n7\t7\t7\n"));

      // Verify that we can use the connection for normal queries.
      try (ResultSet resultSet = connection.createStatement().executeQuery("SELECT 1")) {
        assertTrue(resultSet.next());
        assertEquals(1L, resultSet.getLong(1));
        assertFalse(resultSet.next());
      }

      // Verify that the transaction has not yet been committed.
      assertEquals(0, mockSpanner.countRequestsOfType(CommitRequest.class));

      connection.commit();
    }

    List<CommitRequest> commitRequests = mockSpanner.getRequestsOfType(CommitRequest.class);
    assertEquals(1, commitRequests.size());
    CommitRequest commitRequest = commitRequests.get(0);
    assertEquals(1, commitRequest.getMutationsCount());

    Mutation mutation = commitRequest.getMutations(0);
    assertEquals(OperationCase.INSERT, mutation.getOperationCase());
    assertEquals(3, mutation.getInsert().getValuesCount());
  }

  @Test
  public void testCopyInWithExplicitTransaction_Rollback() throws SQLException, IOException {
    setupCopyInformationSchemaResults();

    try (Connection connection = DriverManager.getConnection(createUrl())) {
      connection.setAutoCommit(false);

      CopyManager copyManager = new CopyManager(connection.unwrap(BaseConnection.class));
      copyManager.copyIn("COPY users FROM STDIN;", new StringReader("5\t5\t5\n6\t6\t6\n7\t7\t7\n"));

      // Verify that we can use the connection for normal queries.
      try (ResultSet resultSet = connection.createStatement().executeQuery("SELECT 1")) {
        assertTrue(resultSet.next());
        assertEquals(1L, resultSet.getLong(1));
        assertFalse(resultSet.next());
      }

      connection.rollback();
    }

    // Verify that the COPY operation was not committed.
    assertEquals(0, mockSpanner.countRequestsOfType(CommitRequest.class));
  }

  @Test
  public void testCopyIn_Small() throws SQLException, IOException {
    setupCopyInformationSchemaResults();

    try (Connection connection = DriverManager.getConnection(createUrl())) {
      PGConnection pgConnection = connection.unwrap(PGConnection.class);
      CopyManager copyManager = pgConnection.getCopyAPI();
      long copyCount =
          copyManager.copyIn(
              "copy all_types from stdin;",
              new FileInputStream("./src/test/resources/all_types_data_small.txt"));
      assertEquals(100L, copyCount);
    }
  }

  @Test
  public void testCopyInArray_Small() throws SQLException, IOException, DecoderException {
    setupArrayCopyInformationSchemaResults(mockSpanner, "all_array_types");

    try (Connection connection = DriverManager.getConnection(createUrl())) {
      PGConnection pgConnection = connection.unwrap(PGConnection.class);
      CopyManager copyManager = pgConnection.getCopyAPI();
      long copyCount =
          copyManager.copyIn(
              "copy all_array_types from stdin;",
              Files.newInputStream(
                  Paths.get("./src/test/resources/all_array_types_data_small.txt")));
      assertEquals(100L, copyCount);

      assertEquals(1, mockSpanner.countRequestsOfType(CommitRequest.class));
      CommitRequest request = mockSpanner.getRequestsOfType(CommitRequest.class).get(0);
      assertEquals(1, request.getMutationsCount());
      assertEquals(OperationCase.INSERT, request.getMutations(0).getOperationCase());
      assertEquals(100, request.getMutations(0).getInsert().getValuesCount());
      assertEquals(11, request.getMutations(0).getInsert().getColumnsCount());
      ListValue row = request.getMutations(0).getInsert().getValues(0);
      assertEquals(11, row.getValuesCount());
      assertEquals(KindCase.LIST_VALUE, row.getValues(0).getKindCase());

      int index = -1;
      ListValue col1 = row.getValues(++index).getListValue();
      assertEquals(3, col1.getValuesCount());
      assertEquals("120186531", col1.getValues(0).getStringValue());
      assertTrue(col1.getValues(1).hasNullValue());
      assertEquals("730941694", col1.getValues(2).getStringValue());

      ListValue col2 = row.getValues(++index).getListValue();
      assertEquals(3, col2.getValuesCount());
      assertFalse(col2.getValues(0).getBoolValue());
      assertTrue(col2.getValues(1).hasNullValue());
      assertFalse(col2.getValues(2).getBoolValue());

      ListValue col3 = row.getValues(++index).getListValue();
      assertEquals(3, col3.getValuesCount());
      assertEquals(
          Base64.getEncoder()
              .encodeToString(
                  Hex.decodeHex(
                      "6333373732653831613162383238643035636639376364663333376566316334")),
          col3.getValues(0).getStringValue());
      assertTrue(col3.getValues(1).hasNullValue());
      assertEquals(
          Base64.getEncoder()
              .encodeToString(
                  Hex.decodeHex(
                      "3263313665376563653865316566366239666664313164326666343061316363")),
          col3.getValues(2).getStringValue());

      ListValue col4 = row.getValues(++index).getListValue();
      assertEquals(3, col4.getValuesCount());
      assertEquals(2.5346602e+07f, (float) col4.getValues(0).getNumberValue(), 0.0f);
      assertTrue(col4.getValues(1).hasNullValue());
      assertEquals(1.1930003e+08f, (float) col4.getValues(2).getNumberValue(), 0.0f);

      ListValue col5 = row.getValues(++index).getListValue();
      assertEquals(3, col5.getValuesCount());
      assertEquals(8678646.859621782d, col5.getValues(0).getNumberValue(), 0.0d);
      assertTrue(col5.getValues(1).hasNullValue());
      assertEquals(44326054.03085971d, col5.getValues(2).getNumberValue(), 0.0d);

      ListValue col6 = row.getValues(++index).getListValue();
      assertEquals(3, col6.getValuesCount());
      assertEquals("987798", col6.getValues(0).getStringValue());
      assertTrue(col6.getValues(1).hasNullValue());
      assertEquals("505174", col6.getValues(2).getStringValue());

      ListValue col7 = row.getValues(++index).getListValue();
      assertEquals(3, col7.getValuesCount());
      assertEquals("902865.363569364", col7.getValues(0).getStringValue());
      assertTrue(col7.getValues(1).hasNullValue());
      assertEquals("74942.3629004442", col7.getValues(2).getStringValue());

      ListValue col8 = row.getValues(++index).getListValue();
      assertEquals(3, col8.getValuesCount());
      assertEquals("1998-06-23T07:37:02.272337000Z", col8.getValues(0).getStringValue());
      assertTrue(col8.getValues(1).hasNullValue());
      assertEquals("1986-08-26T05:47:46.758737000Z", col8.getValues(2).getStringValue());

      ListValue col9 = row.getValues(++index).getListValue();
      assertEquals(3, col9.getValuesCount());
      assertEquals("1988-01-18", col9.getValues(0).getStringValue());
      assertTrue(col9.getValues(1).hasNullValue());
      assertEquals("2020-08-05", col9.getValues(2).getStringValue());

      ListValue col10 = row.getValues(++index).getListValue();
      assertEquals(3, col10.getValuesCount());
      assertEquals("44ad94d559b67132c693a57c0182f30c", col10.getValues(0).getStringValue());
      assertTrue(col10.getValues(1).hasNullValue());
      assertEquals("33ca4dacfa1799dbe71df3d5f2989e0c", col10.getValues(2).getStringValue());

      ListValue col11 = row.getValues(++index).getListValue();
      assertEquals(3, col11.getValuesCount());
      assertEquals(
          "{\"key\": \"476119590a4532b51fbcdb46844f73fe\"}", col11.getValues(0).getStringValue());
      assertTrue(col11.getValues(1).hasNullValue());
      assertEquals(
          "{\"key\": \"d4fbaebb5272e168787288a367b19d7a\"}", col11.getValues(2).getStringValue());
    }
  }

  @Test
  public void testCopyIn_Empty() throws SQLException, IOException {
    setupCopyInformationSchemaResults();

    try (Connection connection = DriverManager.getConnection(createUrl())) {
      PGConnection pgConnection = connection.unwrap(PGConnection.class);
      CopyManager copyManager = pgConnection.getCopyAPI();
      long copyCount =
          copyManager.copyIn("copy all_types from stdin;", new ByteArrayInputStream(new byte[0]));
      assertEquals(0L, copyCount);
    }
  }

  @Test
  public void testCopyIn_Nulls() throws SQLException, IOException {
    setupCopyInformationSchemaResults();

    try (Connection connection = DriverManager.getConnection(createUrl())) {
      PGConnection pgConnection = connection.unwrap(PGConnection.class);
      CopyManager copyManager = pgConnection.getCopyAPI();
      long copyCount =
          copyManager.copyIn(
              "copy all_types from stdin;",
              Files.newInputStream(Paths.get("./src/test/resources/all_types_data_nulls.txt")));
      assertEquals(1L, copyCount);
    }

    List<CommitRequest> commitRequests = mockSpanner.getRequestsOfType(CommitRequest.class);
    assertEquals(1, commitRequests.size());
    CommitRequest commitRequest = commitRequests.get(0);
    assertEquals(1, commitRequest.getMutationsCount());

    Mutation mutation = commitRequest.getMutations(0);
    assertEquals(OperationCase.INSERT, mutation.getOperationCase());
    assertEquals(1, mutation.getInsert().getValuesCount());
    Value nullValue = Value.newBuilder().setNullValue(NullValue.NULL_VALUE).build();
    // The first column is not null, as it is the primary key.
    for (int col = 1; col < mutation.getInsert().getColumnsCount(); col++) {
      assertEquals(nullValue, mutation.getInsert().getValues(0).getValues(col));
    }
  }

  @Test
  public void testCopyInFloat8NonFinite() throws SQLException, IOException {
    setupCopyInformationSchemaResults();

    try (Connection connection = DriverManager.getConnection(createUrl())) {
      PGConnection pgConnection = connection.unwrap(PGConnection.class);
      CopyManager copyManager = pgConnection.getCopyAPI();
      long copyCount =
          copyManager.copyIn(
              "copy all_types from stdin;",
              new StringReader(
                  "1\ttrue\t\\x01\t1.0\tNaN\t1\t1.0\t2026-03-30T23:40:58Z\t2026-03-30\ttest\t{}\n"
                      + "2\ttrue\t\\x01\t1.0\tInfinity\t1\t1.0\t2026-03-30T23:40:58Z\t2026-03-30\ttest\t{}\n"
                      + "3\ttrue\t\\x01\t1.0\t-Infinity\t1\t1.0\t2026-03-30T23:40:58Z\t2026-03-30\ttest\t{}\n"
                      + "4\ttrue\t\\x01\t1.0\tnan\t1\t1.0\t2026-03-30T23:40:58Z\t2026-03-30\ttest\t{}\n"
                      + "5\ttrue\t\\x01\t1.0\tinfinity\t1\t1.0\t2026-03-30T23:40:58Z\t2026-03-30\ttest\t{}\n"
                      + "6\ttrue\t\\x01\t1.0\t+Infinity\t1\t1.0\t2026-03-30T23:40:58Z\t2026-03-30\ttest\t{}\n"
                      + "7\ttrue\t\\x01\t1.0\tinf\t1\t1.0\t2026-03-30T23:40:58Z\t2026-03-30\ttest\t{}\n"
                      + "8\ttrue\t\\x01\t1.0\t+inf\t1\t1.0\t2026-03-30T23:40:58Z\t2026-03-30\ttest\t{}\n"
                      + "9\ttrue\t\\x01\t1.0\t-inf\t1\t1.0\t2026-03-30T23:40:58Z\t2026-03-30\ttest\t{}\n"));
      assertEquals(9L, copyCount);
    }

    List<CommitRequest> commitRequests = mockSpanner.getRequestsOfType(CommitRequest.class);
    assertEquals(1, commitRequests.size());
    CommitRequest commitRequest = commitRequests.get(0);
    assertEquals(1, commitRequest.getMutationsCount());

    Mutation mutation = commitRequest.getMutations(0);
    assertEquals(OperationCase.INSERT, mutation.getOperationCase());
    assertEquals(9, mutation.getInsert().getValuesCount());

    // Row 1: NaN
    ListValue row1 = mutation.getInsert().getValues(0);
    assertEquals("NaN", row1.getValues(4).getStringValue());

    // Row 2: Infinity
    ListValue row2 = mutation.getInsert().getValues(1);
    assertEquals("Infinity", row2.getValues(4).getStringValue());

    // Row 3: -Infinity
    ListValue row3 = mutation.getInsert().getValues(2);
    assertEquals("-Infinity", row3.getValues(4).getStringValue());

    // Row 4: nan
    ListValue row4 = mutation.getInsert().getValues(3);
    assertEquals("NaN", row4.getValues(4).getStringValue());

    // Row 5: infinity
    ListValue row5 = mutation.getInsert().getValues(4);
    assertEquals("Infinity", row5.getValues(4).getStringValue());

    // Row 6: +Infinity
    ListValue row6 = mutation.getInsert().getValues(5);
    assertEquals("Infinity", row6.getValues(4).getStringValue());

    // Row 7: inf
    ListValue row7 = mutation.getInsert().getValues(6);
    assertEquals("Infinity", row7.getValues(4).getStringValue());

    // Row 8: +inf
    ListValue row8 = mutation.getInsert().getValues(7);
    assertEquals("Infinity", row8.getValues(4).getStringValue());

    // Row 9: -inf
    ListValue row9 = mutation.getInsert().getValues(8);
    assertEquals("-Infinity", row9.getValues(4).getStringValue());

    // Verify that JsonFormat now succeeds on the whole request
    String json = JsonFormat.printer().print(commitRequest);
    assertTrue(json.contains("\"NaN\""));
    assertTrue(json.contains("\"Infinity\""));
    assertTrue(json.contains("\"-Infinity\""));
  }

  @Test
  public void testCopyInFloat4NonFinite() throws SQLException, IOException {
    setupCopyInformationSchemaResults();

    try (Connection connection = DriverManager.getConnection(createUrl())) {
      PGConnection pgConnection = connection.unwrap(PGConnection.class);
      CopyManager copyManager = pgConnection.getCopyAPI();
      long copyCount =
          copyManager.copyIn(
              "copy all_types from stdin;",
              new StringReader(
                  "1\ttrue\t\\x01\tNaN\t1.0\t1\t1.0\t2026-03-30T23:40:58Z\t2026-03-30\ttest\t{}\n"
                      + "2\ttrue\t\\x01\tInfinity\t1.0\t1\t1.0\t2026-03-30T23:40:58Z\t2026-03-30\ttest\t{}\n"
                      + "3\ttrue\t\\x01\t-Infinity\t1.0\t1\t1.0\t2026-03-30T23:40:58Z\t2026-03-30\ttest\t{}\n"
                      + "4\ttrue\t\\x01\tnan\t1.0\t1\t1.0\t2026-03-30T23:40:58Z\t2026-03-30\ttest\t{}\n"
                      + "5\ttrue\t\\x01\tinfinity\t1.0\t1\t1.0\t2026-03-30T23:40:58Z\t2026-03-30\ttest\t{}\n"
                      + "6\ttrue\t\\x01\t+Infinity\t1.0\t1\t1.0\t2026-03-30T23:40:58Z\t2026-03-30\ttest\t{}\n"
                      + "7\ttrue\t\\x01\tinf\t1.0\t1\t1.0\t2026-03-30T23:40:58Z\t2026-03-30\ttest\t{}\n"
                      + "8\ttrue\t\\x01\t+inf\t1.0\t1\t1.0\t2026-03-30T23:40:58Z\t2026-03-30\ttest\t{}\n"
                      + "9\ttrue\t\\x01\t-inf\t1.0\t1\t1.0\t2026-03-30T23:40:58Z\t2026-03-30\ttest\t{}\n"));
      assertEquals(9L, copyCount);
    }

    List<CommitRequest> commitRequests = mockSpanner.getRequestsOfType(CommitRequest.class);
    assertEquals(1, commitRequests.size());
    CommitRequest commitRequest = commitRequests.get(0);
    assertEquals(1, commitRequest.getMutationsCount());

    Mutation mutation = commitRequest.getMutations(0);
    assertEquals(OperationCase.INSERT, mutation.getOperationCase());
    assertEquals(9, mutation.getInsert().getValuesCount());

    // Row 1: NaN
    ListValue row1 = mutation.getInsert().getValues(0);
    assertEquals("NaN", row1.getValues(3).getStringValue());

    // Row 2: Infinity
    ListValue row2 = mutation.getInsert().getValues(1);
    assertEquals("Infinity", row2.getValues(3).getStringValue());

    // Row 3: -Infinity
    ListValue row3 = mutation.getInsert().getValues(2);
    assertEquals("-Infinity", row3.getValues(3).getStringValue());

    // Row 4: nan
    ListValue row4 = mutation.getInsert().getValues(3);
    assertEquals("NaN", row4.getValues(3).getStringValue());

    // Row 5: infinity
    ListValue row5 = mutation.getInsert().getValues(4);
    assertEquals("Infinity", row5.getValues(3).getStringValue());

    // Row 6: +Infinity
    ListValue row6 = mutation.getInsert().getValues(5);
    assertEquals("Infinity", row6.getValues(3).getStringValue());

    // Row 7: inf
    ListValue row7 = mutation.getInsert().getValues(6);
    assertEquals("Infinity", row7.getValues(3).getStringValue());

    // Row 8: +inf
    ListValue row8 = mutation.getInsert().getValues(7);
    assertEquals("Infinity", row8.getValues(3).getStringValue());

    // Row 9: -inf
    ListValue row9 = mutation.getInsert().getValues(8);
    assertEquals("-Infinity", row9.getValues(3).getStringValue());
  }

  @Test
  public void testCopyIn_Large_FailsWhenAtomic() throws Exception {
    setupCopyInformationSchemaResults();

    try (Connection connection = DriverManager.getConnection(createUrl())) {
      PGConnection pgConnection = connection.unwrap(PGConnection.class);
      CopyManager copyManager = pgConnection.getCopyAPI();
      SQLException exception =
          assertThrows(
              SQLException.class,
              () ->
                  copyManager.copyIn(
                      "copy all_types from stdin;",
                      Files.newInputStream(Paths.get("./src/test/resources/all_types_data.txt"))));

      // TODO: Split this error message into a message and a hint.
      assertEquals(
          "ERROR: Record count: 1667 has exceeded the limit: 1666.\n"
              + "\n"
              + "The number of mutations per record is equal to the number of columns in the record plus the number of indexed columns in the record. The maximum number of mutations in one transaction is 20000.\n"
              + "\n"
              + "Execute `SET SPANNER.AUTOCOMMIT_DML_MODE='PARTITIONED_NON_ATOMIC'` before executing a large COPY operation to instruct PGAdapter to automatically break large transactions into multiple smaller. This will make the COPY operation non-atomic.\n\n",
          exception.getMessage());
    }
  }

  @Test
  public void testCopyIn_Large_SucceedsWhenNonAtomic() throws SQLException, IOException {
    setupCopyInformationSchemaResults();

    try (Connection connection = DriverManager.getConnection(createUrl())) {
      connection
          .createStatement()
          .execute("set spanner.autocommit_dml_mode='partitioned_non_atomic'");

      PGConnection pgConnection = connection.unwrap(PGConnection.class);
      CopyManager copyManager = pgConnection.getCopyAPI();
      long copyCount =
          copyManager.copyIn(
              "copy all_types from stdin;",
              new FileInputStream("./src/test/resources/all_types_data.txt"));
      assertEquals(10_000L, copyCount);
    }
  }

  @Test
  public void testCopyInError() throws SQLException {
    setupCopyInformationSchemaResults();
    mockSpanner.setCommitExecutionTime(
        SimulatedExecutionTime.ofException(Status.INVALID_ARGUMENT.asRuntimeException()));

    try (Connection connection = DriverManager.getConnection(createUrl())) {
      CopyManager copyManager = new CopyManager(connection.unwrap(BaseConnection.class));
      SQLException exception =
          assertThrows(
              SQLException.class,
              () ->
                  copyManager.copyIn(
                      "COPY users FROM STDIN;", new StringReader("5\t5\t5\n6\t6\t6\n7\t7\t7\n")));
      assertTrue(
          exception.getMessage(),
          exception.getMessage().contains("io.grpc.StatusRuntimeException: INVALID_ARGUMENT"));
    }

    // The server should receive one commit request, but this commit failed in this case.
    List<CommitRequest> commitRequests = mockSpanner.getRequestsOfType(CommitRequest.class);
    assertEquals(1, commitRequests.size());
  }

  @Test
  public void testCopyIn_TableNotFound() throws SQLException {
    setupCopyInformationSchemaResults(false);

    try (Connection connection = DriverManager.getConnection(createUrl())) {
      CopyManager copyManager = new CopyManager(connection.unwrap(BaseConnection.class));
      SQLException exception =
          assertThrows(
              SQLException.class,
              () -> copyManager.copyIn("COPY users FROM STDIN;", new StringReader("5\t5\t5\n")));
      assertEquals("ERROR: Table users is not found in information_schema", exception.getMessage());

      // Verify that we can use the connection for normal queries.
      try (ResultSet resultSet = connection.createStatement().executeQuery("SELECT 1")) {
        assertTrue(resultSet.next());
        assertEquals(1L, resultSet.getLong(1));
        assertFalse(resultSet.next());
      }
    }

    assertEquals(0, mockSpanner.countRequestsOfType(CommitRequest.class));
  }

  @Test
  public void testCopyIn_InvalidOptions() throws SQLException {
    setupCopyInformationSchemaResults(true);

    try (Connection connection = DriverManager.getConnection(createUrl())) {
      CopyManager copyManager = new CopyManager(connection.unwrap(BaseConnection.class));
      SQLException exception =
          assertThrows(
              SQLException.class,
              () ->
                  copyManager.copyIn(
                      "COPY users FROM STDIN (format binary, delimiter '|');",
                      new StringReader("5\t5\t5\n")));
      assertEquals("ERROR: cannot specify DELIMITER in BINARY mode", exception.getMessage());

      // Verify that we can use the connection for normal queries.
      try (ResultSet resultSet = connection.createStatement().executeQuery("SELECT 1")) {
        assertTrue(resultSet.next());
        assertEquals(1L, resultSet.getLong(1));
        assertFalse(resultSet.next());
      }
    }

    assertEquals(0, mockSpanner.countRequestsOfType(CommitRequest.class));
  }

  @Test
  public void testCopyIn_TableInOtherSchema() throws Exception {
    setupCopyInformationSchemaResults(mockSpanner, "my_schema", "all_types", true);

    try (Connection connection = DriverManager.getConnection(createUrl())) {
      CopyManager copyManager = new CopyManager(connection.unwrap(BaseConnection.class));
      copyManager.copyIn(
          "COPY \"my_schema\".\"users\" FROM STDIN;",
          new StringReader("5\t5\t5\n6\t6\t6\n7\t7\t7\n"));

      // Verify that we can use the connection for normal queries.
      try (ResultSet resultSet = connection.createStatement().executeQuery("SELECT 1")) {
        assertTrue(resultSet.next());
        assertEquals(1L, resultSet.getLong(1));
        assertFalse(resultSet.next());
      }
    }

    List<CommitRequest> commitRequests = mockSpanner.getRequestsOfType(CommitRequest.class);
    assertEquals(1, commitRequests.size());
    CommitRequest commitRequest = commitRequests.get(0);
    assertEquals(1, commitRequest.getMutationsCount());

    Mutation mutation = commitRequest.getMutations(0);
    assertEquals(OperationCase.INSERT, mutation.getOperationCase());
    assertEquals(3, mutation.getInsert().getValuesCount());
    assertEquals(3, mutation.getInsert().getColumnsCount());
  }

  @Test
  public void testCopyInWithInvalidRow() throws SQLException {
    setupCopyInformationSchemaResults();

    try (Connection connection = DriverManager.getConnection(createUrl())) {
      CopyManager copyManager = new CopyManager(connection.unwrap(BaseConnection.class));
      // This row does not contain all the necessary columns.
      SQLException exception =
          assertThrows(
              SQLException.class,
              () -> copyManager.copyIn("COPY users FROM STDIN;", new StringReader("5\n")));
      assertTrue(
          exception.getMessage(),
          exception
              .getMessage()
              .contains("Invalid COPY data: Row length mismatch. Expected 3 values, but got 1."));
    }

    List<CommitRequest> commitRequests = mockSpanner.getRequestsOfType(CommitRequest.class);
    assertTrue(commitRequests.isEmpty());
  }

  @Test
  public void testCopyInExceedsCommitSizeLimit_FailsInAtomicMode() throws SQLException {
    setupCopyInformationSchemaResults();

    System.setProperty("copy_in_commit_limit", "10");
    try (Connection connection = DriverManager.getConnection(createUrl())) {
      CopyManager copyManager = new CopyManager(connection.unwrap(BaseConnection.class));
      SQLException exception =
          assertThrows(
              SQLException.class,
              () ->
                  copyManager.copyIn(
                      "COPY users FROM STDIN;", new StringReader("5\t5\t5\n6\t6\t6\n7\t7\t7\n")));
      assertTrue(
          exception.getMessage(),
          exception.getMessage().contains("Commit size: 20 has exceeded the limit: 10"));
    } finally {
      System.getProperties().remove("copy_in_commit_limit");
    }

    List<CommitRequest> commitRequests = mockSpanner.getRequestsOfType(CommitRequest.class);
    assertEquals(0, commitRequests.size());
  }

  @Test
  public void testCopyInExceedsCommitSizeLimit_BatchesInNonAtomicMode()
      throws SQLException, IOException {
    setupCopyInformationSchemaResults();
    System.setProperty("copy_in_commit_limit", "10");
    try (Connection connection = DriverManager.getConnection(createUrl())) {
      connection
          .createStatement()
          .execute("set spanner.autocommit_dml_mode='partitioned_non_atomic'");
      CopyManager copyManager = new CopyManager(connection.unwrap(BaseConnection.class));
      copyManager.copyIn("COPY users FROM STDIN;", new StringReader("5\t5\t5\n6\t6\t6\n7\t7\t7\n"));
    } finally {
      System.getProperties().remove("copy_in_commit_limit");
    }

    List<CommitRequest> commitRequests = mockSpanner.getRequestsOfType(CommitRequest.class);
    assertEquals(3, commitRequests.size());
    for (CommitRequest request : commitRequests) {
      assertEquals(1, request.getMutationsCount());
      Mutation mutation = request.getMutations(0);
      assertEquals(OperationCase.INSERT, mutation.getOperationCase());
      assertEquals(1, mutation.getInsert().getValuesCount());
    }
  }

  @Test
  public void testCopyInError_BatchedNonAtomic() throws SQLException {
    setupCopyInformationSchemaResults();
    mockSpanner.setCommitExecutionTime(
        SimulatedExecutionTime.ofException(Status.INVALID_ARGUMENT.asRuntimeException()));

    try (Connection connection = DriverManager.getConnection(createUrl())) {
      System.setProperty("copy_in_commit_limit", "10");
      connection
          .createStatement()
          .execute("set spanner.autocommit_dml_mode='partitioned_non_atomic'");
      CopyManager copyManager = new CopyManager(connection.unwrap(BaseConnection.class));
      SQLException exception =
          assertThrows(
              SQLException.class,
              () ->
                  copyManager.copyIn(
                      "COPY users FROM STDIN;", new StringReader("5\t5\t5\n6\t6\t6\n7\t7\t7\n")));
      assertTrue(
          exception.getMessage().contains("io.grpc.StatusRuntimeException: INVALID_ARGUMENT"));
    } finally {
      System.getProperties().remove("copy_in_commit_limit");
    }

    // The server should receive between 1 and 3 commit requests. We don't know exactly how many as
    // the commits can be executed in parallel.
    List<CommitRequest> commitRequests = mockSpanner.getRequestsOfType(CommitRequest.class);
    assertTrue(
        "Number of commits should be between 1 and 3",
        commitRequests.size() >= 1 && commitRequests.size() <= 3);
  }

  @Test
  public void testCopyIn_Cancel() throws SQLException {
    setupCopyInformationSchemaResults();

    byte[] payload = "5\t5\t5\n".getBytes(StandardCharsets.UTF_8);
    try (Connection connection = DriverManager.getConnection(createUrl())) {
      CopyManager copyManager = new CopyManager(connection.unwrap(BaseConnection.class));
      CopyIn copyOperation = copyManager.copyIn("COPY users FROM STDIN;");
      copyOperation.writeToCopy(payload, 0, payload.length);
      copyOperation.cancelCopy();

      // Verify that we can use the connection for normal queries.
      try (ResultSet resultSet = connection.createStatement().executeQuery("SELECT 1")) {
        assertTrue(resultSet.next());
        assertEquals(1L, resultSet.getLong(1));
        assertFalse(resultSet.next());
      }
    }

    List<CommitRequest> commitRequests = mockSpanner.getRequestsOfType(CommitRequest.class);
    assertTrue(commitRequests.isEmpty());
  }

  @Test
  public void testCopyIn_QueryDuringCopy()
      throws SQLException, NoSuchFieldException, IllegalAccessException, IOException {
    setupCopyInformationSchemaResults();

    byte[] payload = "5\t5\t5\n".getBytes(StandardCharsets.UTF_8);
    try (Connection connection = DriverManager.getConnection(createUrl())) {
      PgConnection pgConnection = connection.unwrap(PgConnection.class);
      QueryExecutorImpl queryExecutor = (QueryExecutorImpl) pgConnection.getQueryExecutor();
      // Use reflection to get hold of the underlying stream, so we can send any message that we
      // want.
      java.lang.reflect.Field pgStreamField = QueryExecutorBase.class.getDeclaredField("pgStream");
      pgStreamField.setAccessible(true);
      PGStream stream = (PGStream) pgStreamField.get(queryExecutor);

      String sql = "copy users from stdin;";
      int length = sql.length() + 5;
      stream.sendChar('Q');
      stream.sendInteger4(length);
      stream.send(sql.getBytes(StandardCharsets.UTF_8));
      stream.sendChar(0);
      stream.flush();

      // Wait for the CopyInResponse.
      boolean receivedCopyInResponse = false;
      while (!receivedCopyInResponse) {
        int command = stream.receiveChar();
        if (command == 'G') {
          receivedCopyInResponse = true;
        }
        // Just skip everything in the message.
        length = stream.receiveInteger4();
        stream.skip(length - 4);
      }

      // Send a CopyData message and then a 'Q', which is not allowed.
      stream.sendChar('d');
      stream.sendInteger4(payload.length + 4);
      stream.send(payload);

      stream.sendChar('Q');
      // Length = 4 + 8 + 1 = 13
      // (msg length 4 bytes, 8 bytes for SELECT 1, 1 byte for \0)
      stream.sendInteger4(13);
      stream.send("SELECT 1".getBytes(StandardCharsets.UTF_8));
      stream.sendChar(0);

      String error = "Error";
      stream.sendChar('f');
      stream.sendInteger4(4 + error.getBytes(StandardCharsets.UTF_8).length + 1);
      stream.send(error.getBytes(StandardCharsets.UTF_8));
      stream.sendChar(0);
      stream.flush();

      boolean receivedReadyForQuery = false;
      StringBuilder errorMessage = new StringBuilder();
      while (!receivedReadyForQuery) {
        int command = stream.receiveChar();
        if (command == 'Z') {
          receivedReadyForQuery = true;
          // Skip the status flag.
          stream.skip(1);
        } else if (command == 'E') {
          // Read and ignore the length.
          stream.receiveInteger4();
          while (stream.receiveChar() > 0) {
            errorMessage.append(stream.receiveString()).append('\n');
          }
        } else {
          // Just skip everything in the message.
          length = stream.receiveInteger4();
          stream.skip(length - 4);
        }
      }
      assertEquals(
          "FATAL\n"
              + "XX000\n"
              + "Expected CopyData ('d'), CopyDone ('c') or CopyFail ('f') messages, got: 'Q'\n"
              + "ERROR\n"
              + SQLState.QueryCanceled
              + "\n"
              + "Error\n",
          errorMessage.toString());

      stream.sendChar('x');
      stream.sendInteger4(4);
      stream.flush();
    } catch (PSQLException exception) {
      // Ignore any exceptions about not being able to close the connection properly.
      // These happen from time to time as we are deliberately messing with the connection.
      if (!exception.getMessage().contains("Unable to close connection properly")) {
        throw exception;
      }
    }

    List<CommitRequest> commitRequests = mockSpanner.getRequestsOfType(CommitRequest.class);
    assertTrue(commitRequests.isEmpty());
  }

  private static boolean isPsqlAvailable() {
    ProcessBuilder builder = new ProcessBuilder();
    String[] psqlCommand = new String[] {"psql", "--version"};
    builder.command(psqlCommand);
    try {
      Process process = builder.start();
      int res = process.waitFor();

      return res == 0;
    } catch (Exception ignored) {
      return false;
    }
  }

  @Test
  public void testCopyInBatchPsql() throws Exception {
    assumeTrue("This test requires psql to be installed", isPsqlAvailable());
    setupCopyInformationSchemaResults();

    String host = useDomainSocket ? "/tmp" : "localhost";
    ProcessBuilder builder = new ProcessBuilder();
    String[] psqlCommand =
        new String[] {"psql", "-h", host, "-p", String.valueOf(pgServer.getLocalPort())};
    builder.command(psqlCommand);
    Process process = builder.start();
    String errors;
    String output;

    try (OutputStreamWriter writer = new OutputStreamWriter(process.getOutputStream());
        BufferedReader reader =
            new BufferedReader(new InputStreamReader(process.getInputStream()));
        BufferedReader errorReader =
            new BufferedReader(new InputStreamReader(process.getErrorStream()))) {
      writer.write(
          "SELECT 1\\;copy users from stdin\\;copy users from stdin\\;SELECT 2;\n"
              + "1\t2\t3\n"
              + "\\.\n"
              + "4\t5\t6\n"
              + "\\.\n"
              + "\n"
              + "\\q\n");
      writer.flush();
      errors = errorReader.lines().collect(Collectors.joining("\n"));
      output = reader.lines().collect(Collectors.joining("\n"));
    }

    assertEquals("", errors);
    // Newer versions of psql return the output from all statements.
    assertTrue(
        output,
        (" C \n"
                    + "---\n"
                    + " 1\n"
                    + "(1 row)\n"
                    + "\n"
                    + "COPY 1\n"
                    + "COPY 1\n"
                    + " C \n"
                    + "---\n"
                    + " 2\n"
                    + "(1 row)\n")
                .equals(output)
            || " C \n---\n 2\n(1 row)\n".equals(output));
    int res = process.waitFor();
    assertEquals(0, res);

    // The batch is executed as one implicit transaction.
    List<CommitRequest> commitRequests = mockSpanner.getRequestsOfType(CommitRequest.class);
    assertEquals(1, commitRequests.size());
    CommitRequest commitRequest = commitRequests.get(0);
    assertEquals(1, commitRequest.getMutationsCount());
    // We buffer 2 mutations, but the proto builder in the Java client library combines these two
    // mutations into 1 mutation with 2 rows.
    assertEquals(2, commitRequest.getMutations(0).getInsert().getValuesCount());
    assertEquals(OperationCase.INSERT, commitRequest.getMutations(0).getOperationCase());
    assertEquals(3, commitRequest.getMutations(0).getInsert().getColumnsCount());
    assertEquals(
        "1", commitRequest.getMutations(0).getInsert().getValues(0).getValues(0).getStringValue());
    assertEquals(
        "2", commitRequest.getMutations(0).getInsert().getValues(0).getValues(1).getStringValue());
    assertEquals(
        "3", commitRequest.getMutations(0).getInsert().getValues(0).getValues(2).getStringValue());
    assertEquals(OperationCase.INSERT, commitRequest.getMutations(0).getOperationCase());
    assertEquals(
        "4", commitRequest.getMutations(0).getInsert().getValues(1).getValues(0).getStringValue());
    assertEquals(
        "5", commitRequest.getMutations(0).getInsert().getValues(1).getValues(1).getStringValue());
    assertEquals(
        "6", commitRequest.getMutations(0).getInsert().getValues(1).getValues(2).getStringValue());
  }

  @Test
  public void testSelect1InPsql() throws Exception {
    assumeTrue("This test requires psql to be installed", isPsqlAvailable());

    String host = useDomainSocket ? "/tmp" : "localhost";
    ProcessBuilder builder = new ProcessBuilder();
    String[] psqlCommand =
        new String[] {"psql", "-h", host, "-p", String.valueOf(pgServer.getLocalPort())};
    builder.command(psqlCommand);
    Process process = builder.start();
    String errors;
    String output;

    try (OutputStreamWriter writer = new OutputStreamWriter(process.getOutputStream());
        BufferedReader reader =
            new BufferedReader(new InputStreamReader(process.getInputStream()));
        BufferedReader errorReader =
            new BufferedReader(new InputStreamReader(process.getErrorStream()))) {
      writer.write("SELECT 1;\nbegin;\nSELECT 1;\nrollback;\nSELECT 1;\n\\q\n");
      writer.flush();
      errors = errorReader.lines().collect(Collectors.joining("\n"));
      output = reader.lines().collect(Collectors.joining("\n"));
    }

    assertEquals("", errors);
    assertEquals(
        " C \n"
            + "---\n"
            + " 1\n"
            + "(1 row)\n"
            + "\n"
            + "BEGIN\n"
            + " C \n"
            + "---\n"
            + " 1\n"
            + "(1 row)\n"
            + "\n"
            + "ROLLBACK\n"
            + " C \n"
            + "---\n"
            + " 1\n"
            + "(1 row)\n",
        output);
    int res = process.waitFor();
    assertEquals(0, res);

    // Verify that we receive exactly 3 ExecuteSql requests.
    List<ExecuteSqlRequest> sqlRequests = mockSpanner.getRequestsOfType(ExecuteSqlRequest.class);
    assertEquals(3, sqlRequests.size());
  }

  @Test
  public void testCopyInBatchPsqlWithError() throws Exception {
    assumeTrue("This test requires psql to be installed", isPsqlAvailable());
    setupCopyInformationSchemaResults();

    String host = useDomainSocket ? "/tmp" : "localhost";
    ProcessBuilder builder = new ProcessBuilder();
    String[] psqlCommand =
        new String[] {"psql", "-h", host, "-p", String.valueOf(pgServer.getLocalPort())};
    builder.command(psqlCommand);
    Process process = builder.start();
    String errors;
    String output;

    // The 'INSERT INTO FOO VALUES ('abc')' statement will return an error.
    try (OutputStreamWriter writer = new OutputStreamWriter(process.getOutputStream())) {
      writer.write(
          "SELECT 1\\;copy users from stdin\\;INSERT INTO FOO VALUES ('abc')\\;copy users from stdin\\;SELECT 2;\n"
              + "1\t2\t3\n"
              + "\\.\n"
              + "\n"
              + "\\q\n");
    }
    try (BufferedReader reader =
            new BufferedReader(new InputStreamReader(process.getInputStream()));
        BufferedReader errorReader =
            new BufferedReader(new InputStreamReader(process.getErrorStream()))) {
      errors = errorReader.lines().collect(Collectors.joining("\n"));
      output = reader.lines().collect(Collectors.joining("\n"));
    }

    assertEquals("ERROR:  Statement is invalid.", errors);
    // Newer versions of psql include the output before the error occurred.
    assertTrue(
        output,
        (" C \n" + "---\n" + " 1\n" + "(1 row)\n" + "\n" + "COPY 1").equals(output)
            || output.isEmpty());
    int res = process.waitFor();
    assertEquals(0, res);

    // The batch is executed as one implicit transaction. That transaction should be rolled back.
    assertEquals(0, mockSpanner.countRequestsOfType(CommitRequest.class));
    assertEquals(1, mockSpanner.countRequestsOfType(RollbackRequest.class));
  }

  @Test
  public void testCopyInBatch() throws Exception {
    setupCopyInformationSchemaResults();

    byte[] row1 = "5\t6\t7\n".getBytes(StandardCharsets.UTF_8);
    byte[] row2 = "6\t7\t8\n".getBytes(StandardCharsets.UTF_8);
    try (Connection connection = DriverManager.getConnection(createUrl())) {
      PgConnection pgConnection = connection.unwrap(PgConnection.class);
      QueryExecutorImpl queryExecutor = (QueryExecutorImpl) pgConnection.getQueryExecutor();
      // Use reflection to get hold of the underlying stream, so we can send any message that we
      // want.
      java.lang.reflect.Field pgStreamField = QueryExecutorBase.class.getDeclaredField("pgStream");
      pgStreamField.setAccessible(true);
      PGStream stream = (PGStream) pgStreamField.get(queryExecutor);

      String sql = "SELECT 1;copy users from stdin;copy users from stdin;SELECT 2;";
      int length = sql.length() + 5;
      stream.sendChar('Q');
      stream.sendInteger4(length);
      stream.send(sql.getBytes(StandardCharsets.UTF_8));
      stream.sendChar(0);
      stream.flush();

      // Wait for the first CopyInResponse.
      boolean receivedCopyInResponse = false;
      while (!receivedCopyInResponse) {
        int command = stream.receiveChar();
        if (command == 'G') {
          receivedCopyInResponse = true;
        }
        // Just skip everything in the message.
        length = stream.receiveInteger4();
        stream.skip(length - 4);
      }

      // Send CopyData + CopyDone for the first copy operation.
      stream.sendChar('d');
      stream.sendInteger4(row1.length + 4);
      stream.send(row1);
      stream.sendChar('c');
      stream.sendInteger4(4);
      stream.flush();

      // Wait for CommandComplete
      boolean receivedCommandComplete = false;
      while (!receivedCommandComplete) {
        int command = stream.receiveChar();
        if (command == 'C') {
          receivedCommandComplete = true;
        }
        // Just skip everything in the message.
        length = stream.receiveInteger4();
        stream.skip(length - 4);
      }

      // Wait for the second CopyInResponse.
      receivedCopyInResponse = false;
      while (!receivedCopyInResponse) {
        int command = stream.receiveChar();
        if (command == 'G') {
          receivedCopyInResponse = true;
        }
        // Just skip everything in the message.
        length = stream.receiveInteger4();
        stream.skip(length - 4);
      }

      // Send CopyData + CopyDone for the second copy operation.
      stream.sendChar('d');
      stream.sendInteger4(row2.length + 4);
      stream.send(row2);
      stream.sendChar('c');
      stream.sendInteger4(4);
      stream.flush();

      boolean receivedReadyForQuery = false;
      while (!receivedReadyForQuery) {
        int command = stream.receiveChar();
        if (command == 'Z') {
          receivedReadyForQuery = true;
        }
        // Just skip everything in the message.
        length = stream.receiveInteger4();
        stream.skip(length - 4);
      }
    }

    assertEquals(1, mockSpanner.countRequestsOfType(CommitRequest.class));
    CommitRequest commitRequest = mockSpanner.getRequestsOfType(CommitRequest.class).get(0);
    assertEquals(1, commitRequest.getMutationsCount());
    assertEquals(2, commitRequest.getMutations(0).getInsert().getValuesCount());
    assertEquals(
        "5", commitRequest.getMutations(0).getInsert().getValues(0).getValues(0).getStringValue());
    assertEquals(
        "6", commitRequest.getMutations(0).getInsert().getValues(0).getValues(1).getStringValue());
    assertEquals(
        "7", commitRequest.getMutations(0).getInsert().getValues(0).getValues(2).getStringValue());
    assertEquals(
        "6", commitRequest.getMutations(0).getInsert().getValues(1).getValues(0).getStringValue());
    assertEquals(
        "7", commitRequest.getMutations(0).getInsert().getValues(1).getValues(1).getStringValue());
    assertEquals(
        "8", commitRequest.getMutations(0).getInsert().getValues(1).getValues(2).getStringValue());
  }

  @Test
  public void testCopyInBatchWithCopyFail() throws Exception {
    setupCopyInformationSchemaResults();

    byte[] row1 = "5\t6\t7\n".getBytes(StandardCharsets.UTF_8);
    byte[] row2 = "8\t9\t10\n".getBytes(StandardCharsets.UTF_8);
    try (Connection connection = DriverManager.getConnection(createUrl())) {
      PgConnection pgConnection = connection.unwrap(PgConnection.class);
      QueryExecutorImpl queryExecutor = (QueryExecutorImpl) pgConnection.getQueryExecutor();
      // Use reflection to get hold of the underlying stream, so we can send any message that we
      // want.
      java.lang.reflect.Field pgStreamField = QueryExecutorBase.class.getDeclaredField("pgStream");
      pgStreamField.setAccessible(true);
      PGStream stream = (PGStream) pgStreamField.get(queryExecutor);

      String sql = "SELECT 1;copy users from stdin;copy users from stdin;SELECT 2;";
      int length = sql.getBytes(StandardCharsets.UTF_8).length + 5;
      stream.sendChar('Q');
      stream.sendInteger4(length);
      stream.send(sql.getBytes(StandardCharsets.UTF_8));
      stream.sendChar(0);
      stream.flush();

      // Wait for the CopyInResponse.
      boolean receivedCopyInResponse = false;
      while (!receivedCopyInResponse) {
        int command = stream.receiveChar();
        if (command == 'G') {
          receivedCopyInResponse = true;
        }
        // Just skip everything in the message.
        length = stream.receiveInteger4();
        stream.skip(length - 4);
      }

      // Send CopyData + CopyDone for the first copy operation.
      stream.sendChar('d');
      stream.sendInteger4(row1.length + 4);
      stream.send(row1);
      stream.sendChar('c');
      stream.sendInteger4(4);
      stream.flush();

      // Wait for CommandComplete
      boolean receivedCommandComplete = false;
      while (!receivedCommandComplete) {
        int command = stream.receiveChar();
        if (command == 'C') {
          receivedCommandComplete = true;
        }
        // Just skip everything in the message.
        length = stream.receiveInteger4();
        stream.skip(length - 4);
      }

      // Wait for the second CopyInResponse.
      receivedCopyInResponse = false;
      while (!receivedCopyInResponse) {
        int command = stream.receiveChar();
        if (command == 'G') {
          receivedCopyInResponse = true;
        }
        // Just skip everything in the message.
        length = stream.receiveInteger4();
        stream.skip(length - 4);
      }

      // Send CopyData + CopyFail for the second copy operation.
      stream.sendChar('d');
      stream.sendInteger4(row2.length + 4);
      stream.send(row2);
      String error = "Changed my mind";
      stream.sendChar('f');
      stream.sendInteger4(4 + error.getBytes(StandardCharsets.UTF_8).length + 1);
      stream.send(error.getBytes(StandardCharsets.UTF_8));
      stream.sendChar(0);
      stream.flush();

      boolean receivedReadyForQuery = false;
      boolean receivedErrorMessage = false;
      StringBuilder errorMessage = new StringBuilder();
      while (!receivedReadyForQuery) {
        int command = stream.receiveChar();
        if (command == 'Z') {
          receivedReadyForQuery = true;
          // Skip the status flag.
          stream.skip(1);
        } else if (command == 'E') {
          receivedErrorMessage = true;
          // Read and ignore the length.
          stream.receiveInteger4();
          while (stream.receiveChar() > 0) {
            errorMessage.append(stream.receiveString()).append('\n');
          }
        } else {
          // Just skip everything in the message.
          length = stream.receiveInteger4();
          stream.skip(length - 4);
        }
      }
      assertTrue(receivedErrorMessage);
      assertEquals(
          "ERROR\n" + SQLState.QueryCanceled + "\n" + "Changed my mind\n", errorMessage.toString());
    }
    assertEquals(0, mockSpanner.countRequestsOfType(CommitRequest.class));
  }

  private static boolean isBashAvailable() {
    ProcessBuilder builder = new ProcessBuilder();
    String[] psqlCommand = new String[] {"bash", "--version"};
    builder.command(psqlCommand);
    try {
      Process process = builder.start();
      int res = process.waitFor();

      return res == 0;
    } catch (Exception ignored) {
      return false;
    }
  }

  private static void assumeLocalPostgreSQLSetup() {
    assumeFalse(
        "This test the environment variable POSTGRES_HOST to point to a valid PostgreSQL host",
        Strings.isNullOrEmpty(POSTGRES_HOST));
    assumeFalse(
        "This test the environment variable POSTGRES_PORT to point to a valid PostgreSQL port number",
        Strings.isNullOrEmpty(POSTGRES_PORT));
    assumeFalse(
        "This test the environment variable POSTGRES_USER to point to a valid PostgreSQL user",
        Strings.isNullOrEmpty(POSTGRES_USER));
    assumeFalse(
        "This test the environment variable POSTGRES_DATABASE to point to a valid PostgreSQL database",
        Strings.isNullOrEmpty(POSTGRES_DATABASE));
  }

  private static ProcessBuilder setPgPassword(ProcessBuilder builder) {
    if (POSTGRES_PASSWORD != null) {
      builder.environment().put("PGPASSWORD", POSTGRES_PASSWORD);
    }
    return builder;
  }

  @Test
  public void testCopyBinaryPsql() throws Exception {
    assumeLocalPostgreSQLSetup();
    assumeTrue("This test requires psql", isPsqlAvailable());
    assumeTrue("This test requires bash", isBashAvailable());

    setupCopyInformationSchemaResults();

    ProcessBuilder builder = new ProcessBuilder();
    builder.command(
        "bash",
        "-c",
        "psql"
            + " -h "
            + POSTGRES_HOST
            + " -p "
            + POSTGRES_PORT
            + " -U "
            + POSTGRES_USER
            + " -d "
            + POSTGRES_DATABASE
            + " -c \"copy (\n"
            + "    select 1::bigint as id, 30::bigint as age, 'One'::varchar as name\n"
            + "    union all\n"
            + "    select null::bigint as id, null::bigint as age, null::varchar as name\n"
            + "    union all\n"
            + "    select 2::bigint as id, 40::bigint as age, 'Two'::varchar as name\n"
            + "  ) to stdout binary\" "
            + "  | psql "
            + " -h "
            + (useDomainSocket ? "/tmp" : "localhost")
            + " -p "
            + pgServer.getLocalPort()
            + " -c \"copy users from stdin binary;\"\n");
    setPgPassword(builder);
    Process process = builder.start();
    int res = process.waitFor();
    assertEquals(0, res);

    assertEquals(1, mockSpanner.countRequestsOfType(CommitRequest.class));
    CommitRequest commitRequest = mockSpanner.getRequestsOfType(CommitRequest.class).get(0);
    assertEquals(1, commitRequest.getMutationsCount());
    Mutation mutation = commitRequest.getMutations(0);
    assertEquals(OperationCase.INSERT, mutation.getOperationCase());
    assertEquals(3, mutation.getInsert().getValuesCount());
    assertEquals("id", mutation.getInsert().getColumns(0));
    assertEquals("age", mutation.getInsert().getColumns(1));
    assertEquals("name", mutation.getInsert().getColumns(2));
    ListValue row1 = mutation.getInsert().getValues(0);
    assertEquals("1", row1.getValues(0).getStringValue());
    assertEquals("30", row1.getValues(1).getStringValue());
    assertEquals("One", row1.getValues(2).getStringValue());
    ListValue row2 = mutation.getInsert().getValues(1);
    assertTrue(row2.getValues(0).hasNullValue());
    assertTrue(row2.getValues(1).hasNullValue());
    assertTrue(row2.getValues(2).hasNullValue());
    ListValue row3 = mutation.getInsert().getValues(2);
    assertEquals("2", row3.getValues(0).getStringValue());
    assertEquals("40", row3.getValues(1).getStringValue());
    assertEquals("Two", row3.getValues(2).getStringValue());
  }

  @Test
  public void testCopyBinaryPsql_wrongTypeWithValidLength() throws Exception {
    assumeLocalPostgreSQLSetup();
    assumeTrue("This test requires psql", isPsqlAvailable());
    assumeTrue("This test requires bash", isBashAvailable());

    setupCopyInformationSchemaResults();

    ProcessBuilder builder = new ProcessBuilder();
    builder.command(
        "bash",
        "-c",
        "psql"
            + " -h "
            + POSTGRES_HOST
            + " -p "
            + POSTGRES_PORT
            + " -U "
            + POSTGRES_USER
            + " -d "
            + POSTGRES_DATABASE
            + " -c \"copy (\n"
            // Note: float8 has the same length as bigint, so the receiving part will not notice
            // that the type is invalid. Instead, we will get a wrong value in the column.
            + "    select 1::float8 as id, 30::bigint as age, 'One'::varchar as name\n"
            + "  ) to stdout binary\" "
            + "  | psql "
            + " -h "
            + (useDomainSocket ? "/tmp" : "localhost")
            + " -p "
            + pgServer.getLocalPort()
            + " -c \"copy users from stdin binary;\"\n");
    setPgPassword(builder);
    Process process = builder.start();
    int res = process.waitFor();
    assertEquals(0, res);

    assertEquals(1, mockSpanner.countRequestsOfType(CommitRequest.class));
    CommitRequest commitRequest = mockSpanner.getRequestsOfType(CommitRequest.class).get(0);
    assertEquals(1, commitRequest.getMutationsCount());
    Mutation mutation = commitRequest.getMutations(0);
    assertEquals(OperationCase.INSERT, mutation.getOperationCase());
    ListValue row1 = mutation.getInsert().getValues(0);
    // The float8 is interpreted as a bigint.
    assertEquals("4607182418800017408", row1.getValues(0).getStringValue());
    assertEquals("30", row1.getValues(1).getStringValue());
    assertEquals("One", row1.getValues(2).getStringValue());
  }

  @Test
  public void testCopyBinaryPsql_wrongTypeWithInvalidLength() throws Exception {
    assumeLocalPostgreSQLSetup();
    assumeTrue("This test requires psql", isPsqlAvailable());
    assumeTrue("This test requires bash", isBashAvailable());

    setupCopyInformationSchemaResults();

    ProcessBuilder builder = new ProcessBuilder();
    builder.command(
        "bash",
        "-c",
        "psql"
            + " -h "
            + POSTGRES_HOST
            + " -p "
            + POSTGRES_PORT
            + " -U "
            + POSTGRES_USER
            + " -d "
            + POSTGRES_DATABASE
            + " -c \"copy (\n"
            // Note: int2 has an invalid length for a bigint column.
            + "    select 1::int2 as id, 30::bigint as age, 'One'::varchar as name\n"
            + "  ) to stdout binary\" "
            + "  | psql "
            + " -h "
            + (useDomainSocket ? "/tmp" : "localhost")
            + " -p "
            + pgServer.getLocalPort()
            + " -c \"copy users from stdin binary;\"\n");
    setPgPassword(builder);
    Process process = builder.start();
    int res = process.waitFor();
    assertEquals(1, res);
    StringBuilder error = new StringBuilder();
    Scanner scanner = new Scanner(new InputStreamReader(process.getErrorStream()));
    while (scanner.hasNextLine()) {
      error.append(scanner.nextLine()).append('\n');
    }
    assertEquals("ERROR:  Invalid length for int8: 2\n", error.toString());
    assertEquals(0, mockSpanner.countRequestsOfType(CommitRequest.class));
  }

  @Test
  public void testCopyBinaryPsql_Int4ToInt8() throws Exception {
    assumeLocalPostgreSQLSetup();
    assumeTrue("This test requires psql", isPsqlAvailable());
    assumeTrue("This test requires bash", isBashAvailable());

    setupCopyInformationSchemaResults();

    ProcessBuilder builder = new ProcessBuilder();
    builder.command(
        "bash",
        "-c",
        "psql"
            + " -h "
            + POSTGRES_HOST
            + " -p "
            + POSTGRES_PORT
            + " -U "
            + POSTGRES_USER
            + " -d "
            + POSTGRES_DATABASE
            + " -c \"copy (\n"
            // Note: int4 has an invalid length for a bigint column, but PGAdapter specifically
            // allows this conversion.
            + "    select 1::int4 as id, 30::bigint as age, 'One'::varchar as name\n"
            + "  ) to stdout binary\" "
            + "  | psql "
            + " -h "
            + (useDomainSocket ? "/tmp" : "localhost")
            + " -p "
            + pgServer.getLocalPort()
            + " -c \"copy users from stdin binary;\"\n");
    setPgPassword(builder);
    Process process = builder.start();
    int res = process.waitFor();
    assertEquals(0, res);

    assertEquals(1, mockSpanner.countRequestsOfType(CommitRequest.class));
    CommitRequest commitRequest = mockSpanner.getRequestsOfType(CommitRequest.class).get(0);
    assertEquals(1, commitRequest.getMutationsCount());
    Mutation mutation = commitRequest.getMutations(0);
    assertEquals(OperationCase.INSERT, mutation.getOperationCase());
    assertEquals(1, mutation.getInsert().getValuesCount());
    ListValue row = mutation.getInsert().getValues(0);
    assertEquals("1", row.getValues(0).getStringValue());
    assertEquals("30", row.getValues(1).getStringValue());
    assertEquals("One", row.getValues(2).getStringValue());
  }

  @Test
  public void testCopyAllTypesBinaryPsql() throws Exception {
    assumeLocalPostgreSQLSetup();
    assumeTrue("This test requires psql", isPsqlAvailable());
    assumeTrue("This test requires bash", isBashAvailable());

    setupCopyInformationSchemaResults();

    ProcessBuilder builder = new ProcessBuilder();
    builder.command(
        "bash",
        "-c",
        "psql"
            + " -h "
            + POSTGRES_HOST
            + " -p "
            + POSTGRES_PORT
            + " -U "
            + POSTGRES_USER
            + " -d "
            + POSTGRES_DATABASE
            + " -c \"copy (\n"
            + "    select 1::bigint as col_bigint, true::bool as col_bool,\n"
            + "           sha256('hello world')::bytea as col_bytea,\n"
            + "           3.14::float4 as col_float4, 3.14::float8 as col_float8, 100::bigint as col_int,\n"
            + "           6.626::numeric as col_numeric,\n"
            + "           '2022-07-07 08:16:48.123456+02:00'::timestamptz as col_timestamptz,\n"
            + "           '2022-07-07'::date as col_date, 'hello world'::varchar as col_varchar,\n"
            + "           '{\\\"key\\\": \\\"value\\\"}'::jsonb as col_jsonb"
            + "    union all\n"
            + "    select null::bigint as col_bigint, null::bool as col_bool,\n"
            + "           null::bytea as col_bytea, null::float4 as col_float4, null::float8 as col_float8,\n"
            + "           null::bigint as col_int, null::numeric as col_numeric,"
            + "           null::timestamptz as col_timestamptz, null::date as col_date,"
            + "           null::varchar as col_varchar, null::jsonb as col_jsonb\n"
            + "  ) to stdout binary\" "
            + "  | psql "
            + " -h "
            + (useDomainSocket ? "/tmp" : "localhost")
            + " -p "
            + pgServer.getLocalPort()
            + " -c \"copy all_types from stdin binary;\"\n");
    setPgPassword(builder);
    Process process = builder.start();
    int res = process.waitFor();
    assertEquals(0, res);

    assertEquals(1, mockSpanner.countRequestsOfType(CommitRequest.class));
    CommitRequest commitRequest = mockSpanner.getRequestsOfType(CommitRequest.class).get(0);
    assertEquals(1, commitRequest.getMutationsCount());
    Mutation mutation = commitRequest.getMutations(0);
    assertEquals(OperationCase.INSERT, mutation.getOperationCase());
    assertEquals(2, mutation.getInsert().getValuesCount());
    int index = -1;
    assertEquals("col_bigint", mutation.getInsert().getColumns(++index));
    assertEquals("col_bool", mutation.getInsert().getColumns(++index));
    assertEquals("col_bytea", mutation.getInsert().getColumns(++index));
    assertEquals("col_float4", mutation.getInsert().getColumns(++index));
    assertEquals("col_float8", mutation.getInsert().getColumns(++index));
    assertEquals("col_int", mutation.getInsert().getColumns(++index));
    assertEquals("col_numeric", mutation.getInsert().getColumns(++index));
    assertEquals("col_timestamptz", mutation.getInsert().getColumns(++index));
    assertEquals("col_date", mutation.getInsert().getColumns(++index));
    assertEquals("col_varchar", mutation.getInsert().getColumns(++index));
    assertEquals("col_jsonb", mutation.getInsert().getColumns(++index));

    ListValue row1 = mutation.getInsert().getValues(0);
    index = -1;
    assertEquals("1", row1.getValues(++index).getStringValue());
    assertTrue(row1.getValues(++index).getBoolValue());
    assertArrayEquals(
        Hashing.sha256().hashString("hello world", StandardCharsets.UTF_8).asBytes(),
        Base64.getDecoder().decode(row1.getValues(++index).getStringValue()));
    assertEquals(3.14f, (float) row1.getValues(++index).getNumberValue(), 0.0f);
    assertEquals(3.14, row1.getValues(++index).getNumberValue(), 0.0);
    assertEquals("100", row1.getValues(++index).getStringValue());
    assertEquals("6.626", row1.getValues(++index).getStringValue());
    assertEquals("2022-07-07T06:16:48.123456000Z", row1.getValues(++index).getStringValue());
    assertEquals("2022-07-07", row1.getValues(++index).getStringValue());
    assertEquals("hello world", row1.getValues(++index).getStringValue());
    assertEquals("{\"key\": \"value\"}", row1.getValues(++index).getStringValue());

    ListValue row2 = mutation.getInsert().getValues(1);
    for (int i = 0; i < row2.getValuesCount(); i++) {
      assertTrue(row2.getValues(i).hasNullValue());
    }
  }

  @Test
  public void testCopyAllArrayTypesBinaryPsql() throws Exception {
    assumeLocalPostgreSQLSetup();
    assumeTrue("This test requires psql", isPsqlAvailable());
    assumeTrue("This test requires bash", isBashAvailable());

    setupArrayCopyInformationSchemaResults(mockSpanner, "all_array_types");

    ProcessBuilder builder = new ProcessBuilder();
    builder.command(
        "bash",
        "-c",
        "psql"
            + " -h "
            + POSTGRES_HOST
            + " -p "
            + POSTGRES_PORT
            + " -U "
            + POSTGRES_USER
            + " -d "
            + POSTGRES_DATABASE
            + " -c \"copy (\n"
            + "    select \n"
            + "           array[1::bigint, null, 2::bigint] as col_array_bigint,\n"
            + "           array[true::boolean, null, false::boolean] as col_array_bool,\n"
            + "           array[sha256('bytes1')::bytea, null, sha256('bytes2')::bytea] as col_array_bytea,\n"
            + "           array[3.14::float4, null, 6.626::float4] as col_array_float4,\n"
            + "           array[3.14::float8, null, 6.626::float8] as col_array_float8,\n"
            + "           array[-100::int, null, -200::int] as col_array_int,\n"
            + "           array[6.626::numeric, null, 99.99::numeric] as col_array_numeric,\n"
            + "           array['2022-07-07 08:16:48.123456+02:00'::timestamptz, null, '2000-01-01 00:00:00+00'] as col_array_timestamptz,\n"
            + "           array['2022-07-07'::date, null, '2023-02-19'] as col_array_date,\n"
            + "           array['text1'::varchar, null, 'text2'::varchar] as col_array_varchar,\n"
            + "           array['{\\\"key\\\": \\\"value1\\\"}'::jsonb, null, '{\\\"key\\\": \\\"value2\\\"}'::jsonb] as col_array_jsonb\n"
            + "    union all\n"
            + "    select \n"
            + "           null::bigint[] as col_array_bigint, null::bool[] as col_array_bool,\n"
            + "           null::bytea[] as col_array_bytea, null::float4[] as col_array_float4, null::float8[] as col_array_float8,\n"
            + "           null::int[] as col_array_int, null::numeric[] as col_array_numeric\n,"
            + "           null::timestamptz[] as col_array_timestamptz, null::date[] as col_array_date,\n"
            + "           null::varchar[] as col_array_varchar, null::jsonb[] as col_array_jsonb\n"
            + "  ) to stdout binary\" "
            + "  | psql "
            + " -h "
            + (useDomainSocket ? "/tmp" : "localhost")
            + " -p "
            + pgServer.getLocalPort()
            + " -c \"copy all_array_types from stdin binary;\"\n");
    setPgPassword(builder);
    Process process = builder.start();
    StringBuilder errors = new StringBuilder();
    try (Scanner scanner = new Scanner(process.getErrorStream())) {
      while (scanner.hasNextLine()) {
        errors.append(scanner.nextLine()).append('\n');
      }
    }
    int res = process.waitFor();
    assertEquals(errors.toString(), 0, res);

    assertEquals(1, mockSpanner.countRequestsOfType(CommitRequest.class));
    CommitRequest commitRequest = mockSpanner.getRequestsOfType(CommitRequest.class).get(0);
    assertEquals(1, commitRequest.getMutationsCount());
    Mutation mutation = commitRequest.getMutations(0);
    assertEquals(OperationCase.INSERT, mutation.getOperationCase());
    assertEquals(2, mutation.getInsert().getValuesCount());
    int index = -1;
    assertEquals("col_array_bigint", mutation.getInsert().getColumns(++index));
    assertEquals("col_array_bool", mutation.getInsert().getColumns(++index));
    assertEquals("col_array_bytea", mutation.getInsert().getColumns(++index));
    assertEquals("col_array_float4", mutation.getInsert().getColumns(++index));
    assertEquals("col_array_float8", mutation.getInsert().getColumns(++index));
    assertEquals("col_array_int", mutation.getInsert().getColumns(++index));
    assertEquals("col_array_numeric", mutation.getInsert().getColumns(++index));
    assertEquals("col_array_timestamptz", mutation.getInsert().getColumns(++index));
    assertEquals("col_array_date", mutation.getInsert().getColumns(++index));
    assertEquals("col_array_varchar", mutation.getInsert().getColumns(++index));
    assertEquals("col_array_jsonb", mutation.getInsert().getColumns(++index));

    index = -1;
    ListValue row1 = mutation.getInsert().getValues(0);
    assertEquals(
        ImmutableList.of(
            Value.newBuilder().setStringValue("1").build(),
            Value.newBuilder().setNullValue(NullValue.NULL_VALUE).build(),
            Value.newBuilder().setStringValue("2").build()),
        row1.getValues(++index).getListValue().getValuesList());
    assertEquals(
        ImmutableList.of(
            Value.newBuilder().setBoolValue(true).build(),
            Value.newBuilder().setNullValue(NullValue.NULL_VALUE).build(),
            Value.newBuilder().setBoolValue(false).build()),
        row1.getValues(++index).getListValue().getValuesList());
    assertEquals(
        ImmutableList.of(
            Value.newBuilder()
                .setStringValue(
                    Base64.getEncoder()
                        .encodeToString(
                            Hashing.sha256()
                                .hashString("bytes1", StandardCharsets.UTF_8)
                                .asBytes()))
                .build(),
            Value.newBuilder().setNullValue(NullValue.NULL_VALUE).build(),
            Value.newBuilder()
                .setStringValue(
                    Base64.getEncoder()
                        .encodeToString(
                            Hashing.sha256()
                                .hashString("bytes2", StandardCharsets.UTF_8)
                                .asBytes()))
                .build()),
        row1.getValues(++index).getListValue().getValuesList());
    assertEquals(
        ImmutableList.of(
            Value.newBuilder().setNumberValue(3.14f).build(),
            Value.newBuilder().setNullValue(NullValue.NULL_VALUE).build(),
            Value.newBuilder().setNumberValue(6.626f).build()),
        row1.getValues(++index).getListValue().getValuesList());
    assertEquals(
        ImmutableList.of(
            Value.newBuilder().setNumberValue(3.14d).build(),
            Value.newBuilder().setNullValue(NullValue.NULL_VALUE).build(),
            Value.newBuilder().setNumberValue(6.626d).build()),
        row1.getValues(++index).getListValue().getValuesList());
    assertEquals(
        ImmutableList.of(
            Value.newBuilder().setStringValue("-100").build(),
            Value.newBuilder().setNullValue(NullValue.NULL_VALUE).build(),
            Value.newBuilder().setStringValue("-200").build()),
        row1.getValues(++index).getListValue().getValuesList());
    assertEquals(
        ImmutableList.of(
            Value.newBuilder().setStringValue("6.626").build(),
            Value.newBuilder().setNullValue(NullValue.NULL_VALUE).build(),
            Value.newBuilder().setStringValue("99.99").build()),
        row1.getValues(++index).getListValue().getValuesList());
    assertEquals(
        ImmutableList.of(
            Value.newBuilder().setStringValue("2022-07-07T06:16:48.123456000Z").build(),
            Value.newBuilder().setNullValue(NullValue.NULL_VALUE).build(),
            Value.newBuilder().setStringValue("2000-01-01T00:00:00Z").build()),
        row1.getValues(++index).getListValue().getValuesList());
    assertEquals(
        ImmutableList.of(
            Value.newBuilder().setStringValue("2022-07-07").build(),
            Value.newBuilder().setNullValue(NullValue.NULL_VALUE).build(),
            Value.newBuilder().setStringValue("2023-02-19").build()),
        row1.getValues(++index).getListValue().getValuesList());
    assertEquals(
        ImmutableList.of(
            Value.newBuilder().setStringValue("text1").build(),
            Value.newBuilder().setNullValue(NullValue.NULL_VALUE).build(),
            Value.newBuilder().setStringValue("text2").build()),
        row1.getValues(++index).getListValue().getValuesList());
    assertEquals(
        ImmutableList.of(
            Value.newBuilder().setStringValue("{\"key\": \"value1\"}").build(),
            Value.newBuilder().setNullValue(NullValue.NULL_VALUE).build(),
            Value.newBuilder().setStringValue("{\"key\": \"value2\"}").build()),
        row1.getValues(++index).getListValue().getValuesList());

    ListValue row2 = mutation.getInsert().getValues(1);
    for (int i = 0; i < row2.getValuesCount(); i++) {
      assertTrue(row2.getValues(i).hasNullValue());
    }
  }

  @Test
  public void testCopyBinaryWithColumnNamesPsql() throws Exception {
    assumeLocalPostgreSQLSetup();
    assumeTrue("This test requires psql", isPsqlAvailable());
    assumeTrue("This test requires bash", isBashAvailable());

    setupCopyInformationSchemaResults();

    ProcessBuilder builder = new ProcessBuilder();
    builder.command(
        "bash",
        "-c",
        "psql"
            + " -h "
            + POSTGRES_HOST
            + " -p "
            + POSTGRES_PORT
            + " -U "
            + POSTGRES_USER
            + " -d "
            + POSTGRES_DATABASE
            + " -c \"copy (\n"
            + "    select 1::bigint as id, 'One'::varchar as name\n"
            + "    union all\n"
            + "    select null::bigint as id, null::varchar as name\n"
            + "    union all\n"
            + "    select 2::bigint as id, 'Two'::varchar as name\n"
            + "  ) to stdout binary\" "
            + "  | psql "
            + " -h "
            + (useDomainSocket ? "/tmp" : "localhost")
            + " -p "
            + pgServer.getLocalPort()
            + " -c \"copy users (id, name) from stdin binary;\"\n");
    setPgPassword(builder);
    Process process = builder.start();
    int res = process.waitFor();
    assertEquals(0, res);

    assertEquals(1, mockSpanner.countRequestsOfType(CommitRequest.class));
    CommitRequest commitRequest = mockSpanner.getRequestsOfType(CommitRequest.class).get(0);
    assertEquals(1, commitRequest.getMutationsCount());
    Mutation mutation = commitRequest.getMutations(0);
    assertEquals(OperationCase.INSERT, mutation.getOperationCase());
    assertEquals(3, mutation.getInsert().getValuesCount());
    assertEquals(2, mutation.getInsert().getColumnsCount());
    assertEquals("id", mutation.getInsert().getColumns(0));
    assertEquals("name", mutation.getInsert().getColumns(1));
    ListValue row1 = mutation.getInsert().getValues(0);
    assertEquals("1", row1.getValues(0).getStringValue());
    assertEquals("One", row1.getValues(1).getStringValue());
    ListValue row2 = mutation.getInsert().getValues(1);
    assertTrue(row2.getValues(0).hasNullValue());
    assertTrue(row2.getValues(1).hasNullValue());
    ListValue row3 = mutation.getInsert().getValues(2);
    assertEquals("2", row3.getValues(0).getStringValue());
    assertEquals("Two", row3.getValues(1).getStringValue());
  }

  private void setupCopyInformationSchemaResults() {
    setupCopyInformationSchemaResults(true);
  }

  private void setupCopyInformationSchemaResults(boolean tableFound) {
    setupCopyInformationSchemaResults(mockSpanner, "public", "all_types", tableFound);
  }

  public static void setupCopyInformationSchemaResults(
      MockSpannerServiceImpl mockSpanner,
      String usersSchema,
      String allTypesTableName,
      boolean tableFound) {
    ResultSetMetadata metadata =
        ResultSetMetadata.newBuilder()
            .setRowType(
                StructType.newBuilder()
                    .addFields(
                        Field.newBuilder()
                            .setName("column_name")
                            .setType(Type.newBuilder().setCode(TypeCode.STRING).build())
                            .build())
                    .addFields(
                        Field.newBuilder()
                            .setName("spanner_type")
                            .setType(Type.newBuilder().setCode(TypeCode.STRING).build())
                            .build())
                    .build())
            .build();
    com.google.spanner.v1.ResultSet resultSet;
    if (tableFound) {
      resultSet =
          com.google.spanner.v1.ResultSet.newBuilder()
              .addRows(
                  ListValue.newBuilder()
                      .addValues(Value.newBuilder().setStringValue("id").build())
                      .addValues(Value.newBuilder().setStringValue("bigint").build())
                      .build())
              .addRows(
                  ListValue.newBuilder()
                      .addValues(Value.newBuilder().setStringValue("age").build())
                      .addValues(Value.newBuilder().setStringValue("bigint").build())
                      .build())
              .addRows(
                  ListValue.newBuilder()
                      .addValues(Value.newBuilder().setStringValue("name").build())
                      .addValues(Value.newBuilder().setStringValue("character varying").build())
                      .build())
              .setMetadata(metadata)
              .build();
    } else {
      resultSet = com.google.spanner.v1.ResultSet.newBuilder().setMetadata(metadata).build();
    }

    mockSpanner.putStatementResult(
        StatementResult.query(
            com.google.cloud.spanner.Statement.newBuilder(
                    "SELECT column_name, spanner_type FROM information_schema.columns WHERE table_schema = $1 AND table_name = $2  ORDER BY ordinal_position")
                .bind("p1")
                .to(usersSchema)
                .bind("p2")
                .to("users")
                .build(),
            resultSet));
    mockSpanner.putStatementResult(
        StatementResult.query(
            com.google.cloud.spanner.Statement.newBuilder(
                    "SELECT column_name, spanner_type FROM information_schema.columns WHERE table_schema = $1 AND table_name = $2 and column_name in ($3, $4) ORDER BY ordinal_position")
                .bind("p1")
                .to(usersSchema)
                .bind("p2")
                .to("users")
                .bind("p3")
                .to("id")
                .bind("p4")
                .to("name")
                .build(),
            resultSet));
    mockSpanner.putStatementResult(
        StatementResult.query(
            com.google.cloud.spanner.Statement.newBuilder(
                    "SELECT column_name, spanner_type FROM information_schema.columns WHERE table_schema = $1 AND table_name = $2 and column_name in ($3, $4) ORDER BY ordinal_position")
                .bind("p1")
                .to(usersSchema)
                .bind("p2")
                .to("users")
                .bind("p3")
                .to("id")
                .bind("p4")
                .to("foo")
                .build(),
            resultSet));
    com.google.spanner.v1.ResultSet allTypesResultSet =
        com.google.spanner.v1.ResultSet.newBuilder()
            .addRows(
                ListValue.newBuilder()
                    .addValues(Value.newBuilder().setStringValue("col_bigint").build())
                    .addValues(Value.newBuilder().setStringValue("bigint").build())
                    .build())
            .addRows(
                ListValue.newBuilder()
                    .addValues(Value.newBuilder().setStringValue("col_bool").build())
                    .addValues(Value.newBuilder().setStringValue("boolean").build())
                    .build())
            .addRows(
                ListValue.newBuilder()
                    .addValues(Value.newBuilder().setStringValue("col_bytea").build())
                    .addValues(Value.newBuilder().setStringValue("bytea").build())
                    .build())
            .addRows(
                ListValue.newBuilder()
                    .addValues(Value.newBuilder().setStringValue("col_float4").build())
                    .addValues(Value.newBuilder().setStringValue("float4").build())
                    .build())
            .addRows(
                ListValue.newBuilder()
                    .addValues(Value.newBuilder().setStringValue("col_float8").build())
                    .addValues(Value.newBuilder().setStringValue("float8").build())
                    .build())
            .addRows(
                ListValue.newBuilder()
                    .addValues(Value.newBuilder().setStringValue("col_int").build())
                    .addValues(Value.newBuilder().setStringValue("bigint").build())
                    .build())
            .addRows(
                ListValue.newBuilder()
                    .addValues(Value.newBuilder().setStringValue("col_numeric").build())
                    .addValues(Value.newBuilder().setStringValue("numeric").build())
                    .build())
            .addRows(
                ListValue.newBuilder()
                    .addValues(Value.newBuilder().setStringValue("col_timestamptz").build())
                    .addValues(
                        Value.newBuilder().setStringValue("timestamp with time zone").build())
                    .build())
            .addRows(
                ListValue.newBuilder()
                    .addValues(Value.newBuilder().setStringValue("col_date").build())
                    .addValues(Value.newBuilder().setStringValue("date").build())
                    .build())
            .addRows(
                ListValue.newBuilder()
                    .addValues(Value.newBuilder().setStringValue("col_varchar").build())
                    .addValues(Value.newBuilder().setStringValue("character varying").build())
                    .build())
            .addRows(
                ListValue.newBuilder()
                    .addValues(Value.newBuilder().setStringValue("col_jsonb").build())
                    .addValues(Value.newBuilder().setStringValue("jsonb").build())
                    .build())
            .setMetadata(metadata)
            .build();
    mockSpanner.putStatementResult(
        StatementResult.query(
            com.google.cloud.spanner.Statement.newBuilder(
                    "SELECT column_name, spanner_type FROM information_schema.columns WHERE table_schema = $1 AND table_name = $2  ORDER BY ordinal_position")
                .bind("p1")
                .to("public")
                .bind("p2")
                .to(allTypesTableName)
                .build(),
            allTypesResultSet));
    mockSpanner.putStatementResult(
        StatementResult.query(
            com.google.cloud.spanner.Statement.newBuilder(
                    "SELECT column_name, spanner_type "
                        + "FROM information_schema.columns "
                        + "WHERE table_schema = $1 AND table_name = $2 "
                        + "and column_name in ($3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13) ORDER BY ordinal_position")
                .bind("p1")
                .to("public")
                .bind("p2")
                .to(allTypesTableName)
                .bind("p3")
                .to("col_bigint")
                .bind("p4")
                .to("col_bool")
                .bind("p5")
                .to("col_bytea")
                .bind("p6")
                .to("col_float4")
                .bind("p7")
                .to("col_float8")
                .bind("p8")
                .to("col_int")
                .bind("p9")
                .to("col_numeric")
                .bind("p10")
                .to("col_timestamptz")
                .bind("p11")
                .to("col_date")
                .bind("p12")
                .to("col_varchar")
                .bind("p13")
                .to("col_jsonb")
                .build(),
            allTypesResultSet));

    String indexedColumnsCountSql =
        "SELECT COUNT(*) FROM information_schema.index_columns WHERE table_schema=$1 and table_name=$2 and column_name in ($3, $4, $5)";
    ResultSetMetadata indexedColumnsCountMetadata =
        ResultSetMetadata.newBuilder()
            .setRowType(
                StructType.newBuilder()
                    .addFields(
                        Field.newBuilder()
                            .setName("")
                            .setType(Type.newBuilder().setCode(TypeCode.INT64).build())
                            .build())
                    .build())
            .build();
    com.google.spanner.v1.ResultSet indexedColumnsCountResultSet =
        com.google.spanner.v1.ResultSet.newBuilder()
            .addRows(
                ListValue.newBuilder()
                    .addValues(Value.newBuilder().setStringValue("2").build())
                    .build())
            .setMetadata(indexedColumnsCountMetadata)
            .build();
    mockSpanner.putStatementResult(
        StatementResult.query(
            com.google.cloud.spanner.Statement.newBuilder(indexedColumnsCountSql)
                .bind("p1")
                .to(usersSchema)
                .bind("p2")
                .to("users")
                .bind("p3")
                .to("id")
                .bind("p4")
                .to("age")
                .bind("p5")
                .to("name")
                .build(),
            indexedColumnsCountResultSet));

    String allTypesIndexedColumnsCountSql =
        "SELECT COUNT(*) FROM information_schema.index_columns WHERE table_schema=$1 and table_name=$2 and column_name in ($3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)";
    ResultSetMetadata allTypesIndexedColumnsCountMetadata =
        ResultSetMetadata.newBuilder()
            .setRowType(
                StructType.newBuilder()
                    .addFields(
                        Field.newBuilder()
                            .setName("")
                            .setType(Type.newBuilder().setCode(TypeCode.INT64).build())
                            .build())
                    .build())
            .build();
    com.google.spanner.v1.ResultSet allTypesIndexedColumnsCountResultSet =
        com.google.spanner.v1.ResultSet.newBuilder()
            .addRows(
                ListValue.newBuilder()
                    .addValues(Value.newBuilder().setStringValue("1").build())
                    .build())
            .setMetadata(allTypesIndexedColumnsCountMetadata)
            .build();
    mockSpanner.putStatementResult(
        StatementResult.query(
            com.google.cloud.spanner.Statement.newBuilder(allTypesIndexedColumnsCountSql)
                .bind("p1")
                .to("public")
                .bind("p2")
                .to(allTypesTableName)
                .bind("p3")
                .to("col_bigint")
                .bind("p4")
                .to("col_bool")
                .bind("p5")
                .to("col_bytea")
                .bind("p6")
                .to("col_float4")
                .bind("p7")
                .to("col_float8")
                .bind("p8")
                .to("col_int")
                .bind("p9")
                .to("col_numeric")
                .bind("p10")
                .to("col_timestamptz")
                .bind("p11")
                .to("col_date")
                .bind("p12")
                .to("col_varchar")
                .bind("p13")
                .to("col_jsonb")
                .build(),
            allTypesIndexedColumnsCountResultSet));
  }

  public static void setupArrayCopyInformationSchemaResults(
      MockSpannerServiceImpl mockSpanner, String allArrayTypesTableName) {
    ResultSetMetadata metadata =
        ResultSetMetadata.newBuilder()
            .setRowType(
                StructType.newBuilder()
                    .addFields(
                        Field.newBuilder()
                            .setName("column_name")
                            .setType(Type.newBuilder().setCode(TypeCode.STRING).build())
                            .build())
                    .addFields(
                        Field.newBuilder()
                            .setName("spanner_type")
                            .setType(Type.newBuilder().setCode(TypeCode.STRING).build())
                            .build())
                    .build())
            .build();
    com.google.spanner.v1.ResultSet allArrayTypesResultSet =
        com.google.spanner.v1.ResultSet.newBuilder()
            .addRows(
                ListValue.newBuilder()
                    .addValues(Value.newBuilder().setStringValue("col_array_bigint").build())
                    .addValues(Value.newBuilder().setStringValue("bigint[]").build())
                    .build())
            .addRows(
                ListValue.newBuilder()
                    .addValues(Value.newBuilder().setStringValue("col_array_bool").build())
                    .addValues(Value.newBuilder().setStringValue("boolean[]").build())
                    .build())
            .addRows(
                ListValue.newBuilder()
                    .addValues(Value.newBuilder().setStringValue("col_array_bytea").build())
                    .addValues(Value.newBuilder().setStringValue("bytea[]").build())
                    .build())
            .addRows(
                ListValue.newBuilder()
                    .addValues(Value.newBuilder().setStringValue("col_array_float4").build())
                    .addValues(Value.newBuilder().setStringValue("float4[]").build())
                    .build())
            .addRows(
                ListValue.newBuilder()
                    .addValues(Value.newBuilder().setStringValue("col_array_float8").build())
                    .addValues(Value.newBuilder().setStringValue("float8[]").build())
                    .build())
            .addRows(
                ListValue.newBuilder()
                    .addValues(Value.newBuilder().setStringValue("col_array_int").build())
                    .addValues(Value.newBuilder().setStringValue("bigint[]").build())
                    .build())
            .addRows(
                ListValue.newBuilder()
                    .addValues(Value.newBuilder().setStringValue("col_array_numeric").build())
                    .addValues(Value.newBuilder().setStringValue("numeric[]").build())
                    .build())
            .addRows(
                ListValue.newBuilder()
                    .addValues(Value.newBuilder().setStringValue("col_array_timestamptz").build())
                    .addValues(
                        Value.newBuilder().setStringValue("timestamp with time zone[]").build())
                    .build())
            .addRows(
                ListValue.newBuilder()
                    .addValues(Value.newBuilder().setStringValue("col_array_date").build())
                    .addValues(Value.newBuilder().setStringValue("date[]").build())
                    .build())
            .addRows(
                ListValue.newBuilder()
                    .addValues(Value.newBuilder().setStringValue("col_array_varchar").build())
                    .addValues(Value.newBuilder().setStringValue("character varying[]").build())
                    .build())
            .addRows(
                ListValue.newBuilder()
                    .addValues(Value.newBuilder().setStringValue("col_array_jsonb").build())
                    .addValues(Value.newBuilder().setStringValue("jsonb[]").build())
                    .build())
            .setMetadata(metadata)
            .build();
    mockSpanner.putStatementResult(
        StatementResult.query(
            com.google.cloud.spanner.Statement.newBuilder(
                    "SELECT column_name, spanner_type FROM information_schema.columns WHERE table_schema = $1 AND table_name = $2  ORDER BY ordinal_position")
                .bind("p1")
                .to("public")
                .bind("p2")
                .to(allArrayTypesTableName)
                .build(),
            allArrayTypesResultSet));
    mockSpanner.putStatementResult(
        StatementResult.query(
            com.google.cloud.spanner.Statement.newBuilder(
                    "SELECT column_name, spanner_type "
                        + "FROM information_schema.columns "
                        + "WHERE table_schema = $1 AND table_name = $2 "
                        + "and column_name in ($3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13) ORDER BY ordinal_position")
                .bind("p1")
                .to("public")
                .bind("p2")
                .to(allArrayTypesTableName)
                .bind("p3")
                .to("col_array_bigint")
                .bind("p4")
                .to("col_array_bool")
                .bind("p5")
                .to("col_array_bytea")
                .bind("p6")
                .to("col_array_float4")
                .bind("p7")
                .to("col_array_float8")
                .bind("p8")
                .to("col_array_int")
                .bind("p9")
                .to("col_array_numeric")
                .bind("p10")
                .to("col_array_timestamptz")
                .bind("p11")
                .to("col_array_date")
                .bind("p12")
                .to("col_array_varchar")
                .bind("p13")
                .to("col_array_jsonb")
                .build(),
            allArrayTypesResultSet));

    String allTypesIndexedColumnsCountSql =
        "SELECT COUNT(*) FROM information_schema.index_columns WHERE table_schema=$1 and table_name=$2 and column_name in ($3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)";
    ResultSetMetadata allTypesIndexedColumnsCountMetadata =
        ResultSetMetadata.newBuilder()
            .setRowType(
                StructType.newBuilder()
                    .addFields(
                        Field.newBuilder()
                            .setName("")
                            .setType(Type.newBuilder().setCode(TypeCode.INT64).build())
                            .build())
                    .build())
            .build();
    com.google.spanner.v1.ResultSet allTypesIndexedColumnsCountResultSet =
        com.google.spanner.v1.ResultSet.newBuilder()
            .addRows(
                ListValue.newBuilder()
                    .addValues(Value.newBuilder().setStringValue("1").build())
                    .build())
            .setMetadata(allTypesIndexedColumnsCountMetadata)
            .build();
    mockSpanner.putStatementResult(
        StatementResult.query(
            com.google.cloud.spanner.Statement.newBuilder(allTypesIndexedColumnsCountSql)
                .bind("p1")
                .to("public")
                .bind("p2")
                .to(allArrayTypesTableName)
                .bind("p3")
                .to("col_array_bigint")
                .bind("p4")
                .to("col_array_bool")
                .bind("p5")
                .to("col_array_bytea")
                .bind("p6")
                .to("col_array_float4")
                .bind("p7")
                .to("col_array_float8")
                .bind("p8")
                .to("col_array_int")
                .bind("p9")
                .to("col_array_numeric")
                .bind("p10")
                .to("col_array_timestamptz")
                .bind("p11")
                .to("col_array_date")
                .bind("p12")
                .to("col_array_varchar")
                .bind("p13")
                .to("col_array_jsonb")
                .build(),
            allTypesIndexedColumnsCountResultSet));
  }

  private Socket connectAndStartup() throws IOException {
    Socket socket = new Socket("localhost", pgServer.getLocalPort());
    DataOutputStream outputStream = new DataOutputStream(socket.getOutputStream());
    DataInputStream inputStream = new DataInputStream(socket.getInputStream());

    ByteArrayOutputStream payload = new ByteArrayOutputStream();
    try (DataOutputStream payloadStream = new DataOutputStream(payload)) {
      payloadStream.writeInt(StartupMessage.PROTOCOL_VERSION_3_0_IDENTIFIER);
      payloadStream.writeBytes("user\0foo\0database\0bar\0\0");
    }
    outputStream.writeInt(payload.size() + 4);
    outputStream.write(payload.toByteArray());
    outputStream.flush();

    byte firstByte = inputStream.readByte();
    if (firstByte == 'E') {
      int len = inputStream.readInt();
      byte[] errBytes = new byte[len - 4];
      inputStream.readFully(errBytes);
      fail("Server returned ErrorResponse: " + new String(errBytes, StandardCharsets.UTF_8));
    }
    assertEquals('R', firstByte);
    int authLength = inputStream.readInt();
    inputStream.skipBytes(authLength - 4);

    assertEquals('K', inputStream.readByte());
    int keyLength = inputStream.readInt();
    inputStream.skipBytes(keyLength - 4);

    while (true) {
      byte messageType = inputStream.readByte();
      int length = inputStream.readInt();
      inputStream.skipBytes(length - 4);
      if (messageType == 'Z') {
        break;
      }
    }
    return socket;
  }

  private void waitForActiveConnectionHandlersToClose() throws Exception {
    Stopwatch stopwatch = Stopwatch.createStarted();
    while (stopwatch.elapsed(TimeUnit.SECONDS) < 5 && !CONNECTION_HANDLERS.isEmpty()) {
      Thread.sleep(10L);
    }
    assertEquals(0, CONNECTION_HANDLERS.size());
  }

  @Test
  public void testCopyIn_ClientDisconnectBeforeCopyInResponseDoesNotHang() throws Exception {
    assumeFalse(useDomainSocket);
    setupCopyInformationSchemaResults();

    try (Socket socket = connectAndStartup();
        DataOutputStream outputStream = new DataOutputStream(socket.getOutputStream())) {
      // 1. Send Simple Query: COPY users FROM STDIN;
      byte[] sqlBytes = "COPY users FROM STDIN;\0".getBytes(StandardCharsets.UTF_8);
      outputStream.writeByte('Q');
      outputStream.writeInt(4 + sqlBytes.length);
      outputStream.write(sqlBytes);
      outputStream.flush();

      // 2. Client immediately disconnects before reading CopyInResponse ('G')
      socket.close();
    }

    waitForActiveConnectionHandlersToClose();
  }

  @Test
  public void testCopyIn_ClientDisconnectDoesNotHang() throws Exception {
    assumeFalse(useDomainSocket);
    setupCopyInformationSchemaResults();

    try (Socket socket = connectAndStartup();
        DataOutputStream outputStream = new DataOutputStream(socket.getOutputStream());
        DataInputStream inputStream = new DataInputStream(socket.getInputStream())) {
      // 1. Send Simple Query: COPY users FROM STDIN;
      byte[] sqlBytes = "COPY users FROM STDIN;\0".getBytes(StandardCharsets.UTF_8);
      outputStream.writeByte('Q');
      outputStream.writeInt(4 + sqlBytes.length);
      outputStream.write(sqlBytes);
      outputStream.flush();

      // 2. Read CopyInResponse ('G')
      char responseType = (char) inputStream.readByte();
      assertEquals('G', responseType);
      int length = inputStream.readInt();
      inputStream.skipBytes(length - 4);

      // 3. Client disconnects abruptly mid-stream without CopyDone ('c') or CopyFail ('f')
      socket.close();
    }

    waitForActiveConnectionHandlersToClose();
  }

  @Test
  public void testCopyIn_ClientDisconnectMidStreamDoesNotHang() throws Exception {
    assumeFalse(useDomainSocket);
    setupCopyInformationSchemaResults();

    try (Socket socket = connectAndStartup();
        DataOutputStream outputStream = new DataOutputStream(socket.getOutputStream());
        DataInputStream inputStream = new DataInputStream(socket.getInputStream())) {
      // 1. Send Simple Query: COPY users FROM STDIN;
      byte[] sqlBytes = "COPY users FROM STDIN;\0".getBytes(StandardCharsets.UTF_8);
      outputStream.writeByte('Q');
      outputStream.writeInt(4 + sqlBytes.length);
      outputStream.write(sqlBytes);
      outputStream.flush();

      // 2. Read CopyInResponse ('G')
      char responseType = (char) inputStream.readByte();
      assertEquals('G', responseType);
      int length = inputStream.readInt();
      inputStream.skipBytes(length - 4);

      // 3. Send partial CopyData ('d')
      byte[] rowData = "5\t5\t5\n".getBytes(StandardCharsets.UTF_8);
      outputStream.writeByte('d');
      outputStream.writeInt(4 + rowData.length);
      outputStream.write(rowData);
      outputStream.flush();

      // 4. Client disconnects abruptly mid-stream after sending data
      socket.close();
    }

    waitForActiveConnectionHandlersToClose();
  }

  @Test
  public void testCopyIn_ClientResetDoesNotHang() throws Exception {
    assumeFalse(useDomainSocket);
    setupCopyInformationSchemaResults();

    try (Socket socket = connectAndStartup();
        DataOutputStream outputStream = new DataOutputStream(socket.getOutputStream());
        DataInputStream inputStream = new DataInputStream(socket.getInputStream())) {
      // 1. Send Simple Query: COPY users FROM STDIN;
      byte[] sqlBytes = "COPY users FROM STDIN;\0".getBytes(StandardCharsets.UTF_8);
      outputStream.writeByte('Q');
      outputStream.writeInt(4 + sqlBytes.length);
      outputStream.write(sqlBytes);
      outputStream.flush();

      // 2. Read CopyInResponse ('G')
      char responseType = (char) inputStream.readByte();
      assertEquals('G', responseType);
      int length = inputStream.readInt();
      inputStream.skipBytes(length - 4);

      // 3. Force TCP RST via SO_LINGER=0 and close
      socket.setSoLinger(true, 0);
      socket.close();
    }

    waitForActiveConnectionHandlersToClose();
  }

  @Test
  public void testCopyIn_BinaryLargeValidCopyDataAndField() throws Exception {
    setupCopyInformationSchemaResults();

    String largeName = Strings.repeat("a", 200_000);
    byte[] largeNameBytes = largeName.getBytes(StandardCharsets.UTF_8);

    ByteArrayOutputStream copyPayload = new ByteArrayOutputStream();
    try (DataOutputStream copyDataStream = new DataOutputStream(copyPayload)) {
      copyDataStream.write(COPY_BINARY_HEADER);
      copyDataStream.writeInt(0); // flags
      copyDataStream.writeInt(0); // header extension length
      // Row 1: large field (> READ_CHUNK_SIZE and > pipe buffer size 64 KiB)
      copyDataStream.writeShort(3);
      copyDataStream.writeInt(8);
      copyDataStream.writeLong(1L);
      copyDataStream.writeInt(8);
      copyDataStream.writeLong(30L);
      copyDataStream.writeInt(largeNameBytes.length);
      copyDataStream.write(largeNameBytes);
      // Row 2: normal row in the same CopyData message
      byte[] smallNameBytes = "bob".getBytes(StandardCharsets.UTF_8);
      copyDataStream.writeShort(3);
      copyDataStream.writeInt(8);
      copyDataStream.writeLong(2L);
      copyDataStream.writeInt(8);
      copyDataStream.writeLong(40L);
      copyDataStream.writeInt(smallNameBytes.length);
      copyDataStream.write(smallNameBytes);
      copyDataStream.writeShort(-1); // trailer
    }
    byte[] payloadBytes = copyPayload.toByteArray();

    try (Connection connection = DriverManager.getConnection(createUrl())) {
      CopyManager copyManager = new CopyManager(connection.unwrap(BaseConnection.class));
      long copied =
          copyManager.copyIn(
              "COPY users FROM STDIN (FORMAT BINARY);", new ByteArrayInputStream(payloadBytes));
      assertEquals(2L, copied);
    }

    List<CommitRequest> commitRequests = mockSpanner.getRequestsOfType(CommitRequest.class);
    assertEquals(1, commitRequests.size());
    CommitRequest commitRequest = commitRequests.get(0);
    assertEquals(1, commitRequest.getMutationsCount());
    Mutation mutation = commitRequest.getMutations(0);
    assertEquals(OperationCase.INSERT, mutation.getOperationCase());
    assertEquals(2, mutation.getInsert().getValuesCount());
    assertEquals("1", mutation.getInsert().getValues(0).getValues(0).getStringValue());
    assertEquals("30", mutation.getInsert().getValues(0).getValues(1).getStringValue());
    assertEquals(largeName, mutation.getInsert().getValues(0).getValues(2).getStringValue());
    assertEquals("2", mutation.getInsert().getValues(1).getValues(0).getStringValue());
    assertEquals("40", mutation.getInsert().getValues(1).getValues(1).getStringValue());
    assertEquals("bob", mutation.getInsert().getValues(1).getValues(2).getStringValue());

    waitForActiveConnectionHandlersToClose();
  }

  @Test
  public void testCopyIn_BinaryFieldLengthExceedsMaxReturnsError() throws Exception {
    assumeFalse(useDomainSocket);
    setupCopyInformationSchemaResults();

    try (Socket socket = connectAndStartup();
        DataOutputStream outputStream = new DataOutputStream(socket.getOutputStream());
        DataInputStream inputStream = new DataInputStream(socket.getInputStream())) {
      byte[] sqlBytes = "COPY users FROM STDIN (FORMAT BINARY);\0".getBytes(StandardCharsets.UTF_8);
      outputStream.writeByte('Q');
      outputStream.writeInt(4 + sqlBytes.length);
      outputStream.write(sqlBytes);
      outputStream.flush();

      assertEquals('G', (char) inputStream.readByte());
      int copyInLength = inputStream.readInt();
      inputStream.skipBytes(copyInLength - 4);

      // Send a minimal binary COPY payload claiming a ~2 GiB field without sending the field data.
      ByteArrayOutputStream copyPayload = new ByteArrayOutputStream();
      try (DataOutputStream copyDataStream = new DataOutputStream(copyPayload)) {
        copyDataStream.write(COPY_BINARY_HEADER);
        copyDataStream.writeInt(0); // flags
        copyDataStream.writeInt(0); // header extension length
        copyDataStream.writeShort(3); // field count
        copyDataStream.writeInt(0x7ffffff0); // oversized field length
      }
      byte[] payloadBytes = copyPayload.toByteArray();
      outputStream.writeByte('d');
      outputStream.writeInt(4 + payloadBytes.length);
      outputStream.write(payloadBytes);
      outputStream.writeByte('c');
      outputStream.writeInt(4);
      outputStream.flush();

      assertEquals('E', (char) inputStream.readByte());
      int errorLength = inputStream.readInt();
      byte[] errorBytes = new byte[errorLength - 4];
      inputStream.readFully(errorBytes);
      String errorPayload = new String(errorBytes, StandardCharsets.UTF_8);
      assertTrue(errorPayload.contains("exceeds maximum allowed length"));

      assertEquals('Z', (char) inputStream.readByte());
      int readyLength = inputStream.readInt();
      inputStream.skipBytes(readyLength - 4);

      outputStream.writeByte('X');
      outputStream.writeInt(4);
      outputStream.flush();
    }

    assertEquals(0, mockSpanner.getRequestsOfType(CommitRequest.class).size());
    waitForActiveConnectionHandlersToClose();
  }

  @Test
  public void testCopyIn_BinaryHeaderExtension() throws Exception {
    setupCopyInformationSchemaResults();

    ByteArrayOutputStream chunkOneByteStream = new ByteArrayOutputStream();
    try (DataOutputStream chunkOneDataStream = new DataOutputStream(chunkOneByteStream)) {
      chunkOneDataStream.write(CopyToStatement.COPY_BINARY_HEADER);
      chunkOneDataStream.writeInt(0); // flags
      chunkOneDataStream.writeInt(16_384); // header extension length (> 8 KiB buffer)
      chunkOneDataStream.write(new byte[6_000]); // partial extension bytes in first CopyData frame
    }
    byte[] chunkOne = chunkOneByteStream.toByteArray();

    ByteArrayOutputStream chunkTwoByteStream = new ByteArrayOutputStream();
    try (DataOutputStream chunkTwoDataStream = new DataOutputStream(chunkTwoByteStream)) {
      chunkTwoDataStream.write(
          new byte[10_384]); // remaining extension bytes in second CopyData frame
      chunkTwoDataStream.writeShort(3); // field count for users (id, age, name)
      chunkTwoDataStream.writeInt(8);
      chunkTwoDataStream.writeLong(1L);
      chunkTwoDataStream.writeInt(8);
      chunkTwoDataStream.writeLong(25L);
      byte[] nameBytes = "alice".getBytes(StandardCharsets.UTF_8);
      chunkTwoDataStream.writeInt(nameBytes.length);
      chunkTwoDataStream.write(nameBytes);
      chunkTwoDataStream.writeShort(-1); // trailer
    }
    byte[] chunkTwo = chunkTwoByteStream.toByteArray();

    try (Connection connection = DriverManager.getConnection(createUrl())) {
      CopyManager copyManager = new CopyManager(connection.unwrap(BaseConnection.class));
      CopyIn copyOperation = copyManager.copyIn("COPY users FROM STDIN BINARY;");
      copyOperation.writeToCopy(chunkOne, 0, chunkOne.length);
      copyOperation.writeToCopy(chunkTwo, 0, chunkTwo.length);
      assertEquals(1L, copyOperation.endCopy());

      try (ResultSet resultSet = connection.createStatement().executeQuery("SELECT 1")) {
        assertTrue(resultSet.next());
        assertEquals(1L, resultSet.getLong(1));
        assertFalse(resultSet.next());
      }
    }

    List<CommitRequest> commitRequests = mockSpanner.getRequestsOfType(CommitRequest.class);
    assertEquals(1, commitRequests.size());
    CommitRequest commitRequest = commitRequests.get(0);
    assertEquals(1, commitRequest.getMutationsCount());
    Mutation mutation = commitRequest.getMutations(0);
    assertEquals(OperationCase.INSERT, mutation.getOperationCase());
    assertEquals(3, mutation.getInsert().getColumnsCount());
    assertEquals(1, mutation.getInsert().getValuesCount());
    assertEquals("1", mutation.getInsert().getValues(0).getValues(0).getStringValue());
    assertEquals("25", mutation.getInsert().getValues(0).getValues(1).getStringValue());
    assertEquals("alice", mutation.getInsert().getValues(0).getValues(2).getStringValue());

    waitForActiveConnectionHandlersToClose();
  }

  @Test
  public void testCopyIn_BinaryTruncatedHeaderExtension() throws Exception {
    setupCopyInformationSchemaResults();

    ByteArrayOutputStream byteArrayOutputStream = new ByteArrayOutputStream();
    try (DataOutputStream dataOutputStream = new DataOutputStream(byteArrayOutputStream)) {
      dataOutputStream.write(CopyToStatement.COPY_BINARY_HEADER);
      dataOutputStream.writeInt(0); // flags
      dataOutputStream.writeInt(100); // positive header extension length with no extension bytes
    }
    byte[] truncatedHeader = byteArrayOutputStream.toByteArray();

    try (Connection connection = DriverManager.getConnection(createUrl())) {
      CopyManager copyManager = new CopyManager(connection.unwrap(BaseConnection.class));
      PSQLException exception =
          assertThrows(
              PSQLException.class,
              () ->
                  copyManager.copyIn(
                      "COPY users FROM STDIN BINARY;", new ByteArrayInputStream(truncatedHeader)));
      assertEquals(SQLState.RaiseException.toString(), exception.getSQLState());
      assertTrue(exception.getMessage().contains("Failed to read binary file header"));

      try (ResultSet resultSet = connection.createStatement().executeQuery("SELECT 1")) {
        assertTrue(resultSet.next());
        assertEquals(1L, resultSet.getLong(1));
        assertFalse(resultSet.next());
      }
    }

    assertTrue(mockSpanner.getRequestsOfType(CommitRequest.class).isEmpty());
    waitForActiveConnectionHandlersToClose();
  }

  @Test
  public void testCopyIn_BinaryNegativeHeaderExtensionLength() throws Exception {
    setupCopyInformationSchemaResults();

    ByteArrayOutputStream byteArrayOutputStream = new ByteArrayOutputStream();
    try (DataOutputStream dataOutputStream = new DataOutputStream(byteArrayOutputStream)) {
      dataOutputStream.write(CopyToStatement.COPY_BINARY_HEADER);
      dataOutputStream.writeInt(0); // flags
      dataOutputStream.writeInt(-1); // negative header extension length
    }
    byte[] invalidHeader = byteArrayOutputStream.toByteArray();

    try (Connection connection = DriverManager.getConnection(createUrl())) {
      CopyManager copyManager = new CopyManager(connection.unwrap(BaseConnection.class));
      PSQLException exception =
          assertThrows(
              PSQLException.class,
              () ->
                  copyManager.copyIn(
                      "COPY users FROM STDIN BINARY;", new ByteArrayInputStream(invalidHeader)));
      assertEquals(SQLState.RaiseException.toString(), exception.getSQLState());
      assertTrue(exception.getMessage().contains("Invalid header extension length: -1"));

      try (ResultSet resultSet = connection.createStatement().executeQuery("SELECT 1")) {
        assertTrue(resultSet.next());
        assertEquals(1L, resultSet.getLong(1));
        assertFalse(resultSet.next());
      }
    }

    assertTrue(mockSpanner.getRequestsOfType(CommitRequest.class).isEmpty());
    waitForActiveConnectionHandlersToClose();
  }

  @Test
  public void testCopyIn_BinaryTruncatedHeaderExtension_ClientDisconnect() throws Exception {
    assumeFalse(useDomainSocket);
    setupCopyInformationSchemaResults();

    ByteArrayOutputStream byteArrayOutputStream = new ByteArrayOutputStream();
    try (DataOutputStream dataOutputStream = new DataOutputStream(byteArrayOutputStream)) {
      dataOutputStream.write(CopyToStatement.COPY_BINARY_HEADER);
      dataOutputStream.writeInt(0); // flags
      dataOutputStream.writeInt(100); // positive header extension length with no extension bytes
    }
    byte[] truncatedHeader = byteArrayOutputStream.toByteArray();

    try (Socket socket = connectAndStartup();
        DataOutputStream outputStream = new DataOutputStream(socket.getOutputStream());
        DataInputStream inputStream = new DataInputStream(socket.getInputStream())) {
      byte[] sqlBytes = "COPY users FROM STDIN BINARY;\0".getBytes(StandardCharsets.UTF_8);
      outputStream.writeByte('Q');
      outputStream.writeInt(4 + sqlBytes.length);
      outputStream.write(sqlBytes);
      outputStream.flush();

      char responseType = (char) inputStream.readByte();
      assertEquals('G', responseType);
      int length = inputStream.readInt();
      inputStream.skipBytes(length - 4);

      outputStream.writeByte('d');
      outputStream.writeInt(4 + truncatedHeader.length);
      outputStream.write(truncatedHeader);
      outputStream.flush();

      // Disconnect abruptly while skipFully is blocked waiting for remaining extension bytes.
      socket.close();
    }

    assertTrue(mockSpanner.getRequestsOfType(CommitRequest.class).isEmpty());
    waitForActiveConnectionHandlersToClose();
  }

  @Test(timeout = 30_000L)
  public void testCopyIn_CopyDataMessageLengthTooLarge_TerminatesConnection() throws Exception {
    assumeFalse(useDomainSocket);
    setupCopyInformationSchemaResults();

    try (Socket socket = connectAndStartup();
        DataOutputStream outputStream = new DataOutputStream(socket.getOutputStream());
        DataInputStream inputStream = new DataInputStream(socket.getInputStream())) {
      byte[] sqlBytes = "COPY users FROM STDIN;\0".getBytes(StandardCharsets.UTF_8);
      outputStream.writeByte('Q');
      outputStream.writeInt(4 + sqlBytes.length);
      outputStream.write(sqlBytes);
      outputStream.flush();

      char responseType = (char) inputStream.readByte();
      assertEquals('G', responseType);
      int length = inputStream.readInt();
      inputStream.skipBytes(length - 4);

      // Send one valid CopyData row first so CopyStatement/MutationWriter has active data buffered.
      byte[] validRow = "5\t5\t5\n".getBytes(StandardCharsets.UTF_8);
      outputStream.writeByte('d');
      outputStream.writeInt(4 + validRow.length);
      outputStream.write(validRow);

      // Send 5-byte CopyDataMessage header claiming ~2 GB length without sending any payload.
      outputStream.writeByte('d');
      outputStream.writeInt(Integer.MAX_VALUE);
      outputStream.flush();

      assertEquals('E', inputStream.readByte());
      int errorLength = inputStream.readInt();
      byte[] errorBytes = new byte[errorLength - 4];
      inputStream.readFully(errorBytes);
      String errorPayload = new String(errorBytes, StandardCharsets.UTF_8);
      assertTrue(errorPayload.contains("FATAL"));
      assertTrue(errorPayload.contains("08P01"));
      assertTrue(errorPayload.contains("invalid length of copy data message"));
      assertTrue(errorPayload.contains("max_message_length"));

      assertEquals(-1, inputStream.read());
    }

    assertTrue(mockSpanner.getRequestsOfType(CommitRequest.class).isEmpty());
    waitForActiveConnectionHandlersToClose();
  }

  @Test(timeout = 30_000L)
  public void testCopyIn_CopyDataMessageLengthTooSmall_TerminatesConnection() throws Exception {
    assumeFalse(useDomainSocket);
    setupCopyInformationSchemaResults();

    for (int invalidLength : new int[] {3, -1}) {
      try (Socket socket = connectAndStartup();
          DataOutputStream outputStream = new DataOutputStream(socket.getOutputStream());
          DataInputStream inputStream = new DataInputStream(socket.getInputStream())) {
        byte[] sqlBytes = "COPY users FROM STDIN;\0".getBytes(StandardCharsets.UTF_8);
        outputStream.writeByte('Q');
        outputStream.writeInt(4 + sqlBytes.length);
        outputStream.write(sqlBytes);
        outputStream.flush();

        char responseType = (char) inputStream.readByte();
        assertEquals('G', responseType);
        int length = inputStream.readInt();
        inputStream.skipBytes(length - 4);

        outputStream.writeByte('d');
        outputStream.writeInt(invalidLength);
        outputStream.flush();

        assertEquals('E', inputStream.readByte());
        int errorLength = inputStream.readInt();
        byte[] errorBytes = new byte[errorLength - 4];
        inputStream.readFully(errorBytes);
        String errorPayload = new String(errorBytes, StandardCharsets.UTF_8);
        assertTrue(errorPayload.contains("FATAL"));
        assertTrue(errorPayload.contains("08P01"));
        assertTrue(errorPayload.contains("invalid length of copy data message: " + invalidLength));

        assertEquals(-1, inputStream.read());
      }
    }

    assertTrue(mockSpanner.getRequestsOfType(CommitRequest.class).isEmpty());
    waitForActiveConnectionHandlersToClose();
  }
}
