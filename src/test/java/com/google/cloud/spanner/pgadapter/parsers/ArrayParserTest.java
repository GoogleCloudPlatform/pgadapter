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

package com.google.cloud.spanner.pgadapter.parsers;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.cloud.ByteArray;
import com.google.cloud.Date;
import com.google.cloud.Timestamp;
import com.google.cloud.spanner.Interval;
import com.google.cloud.spanner.ResultSet;
import com.google.cloud.spanner.ResultSets;
import com.google.cloud.spanner.Struct;
import com.google.cloud.spanner.Type;
import com.google.cloud.spanner.Type.StructField;
import com.google.cloud.spanner.Value;
import com.google.cloud.spanner.pgadapter.error.PGException;
import com.google.cloud.spanner.pgadapter.error.SQLState;
import com.google.cloud.spanner.pgadapter.parsers.Parser.FormatCode;
import com.google.cloud.spanner.pgadapter.session.SessionState;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.ZoneId;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.postgresql.core.Oid;
import org.postgresql.util.ByteConverter;

@RunWith(JUnit4.class)
public class ArrayParserTest {

  @Test
  public void testInt64() {
    assertEquals(
        "{1,2,3}",
        new ArrayParser(
                "{1,2,3}".getBytes(StandardCharsets.UTF_8),
                FormatCode.TEXT,
                mock(SessionState.class),
                Type.int64(),
                Oid.INT8)
            .stringParse());
    assertEquals(
        "{1,NULL,3}",
        new ArrayParser(
                "{1,null,3}".getBytes(StandardCharsets.UTF_8),
                FormatCode.TEXT,
                mock(SessionState.class),
                Type.int64(),
                Oid.INT8)
            .stringParse());
    assertEquals(
        "{1}",
        new ArrayParser(
                "{1}".getBytes(StandardCharsets.UTF_8),
                FormatCode.TEXT,
                mock(SessionState.class),
                Type.int64(),
                Oid.INT8)
            .stringParse());
    assertEquals(
        "{}",
        new ArrayParser(
                "{}".getBytes(StandardCharsets.UTF_8),
                FormatCode.TEXT,
                mock(SessionState.class),
                Type.int64(),
                Oid.INT8)
            .stringParse());

    PGException exception =
        assertThrows(
            PGException.class,
            () ->
                new ArrayParser(
                        "{foo}".getBytes(StandardCharsets.UTF_8),
                        FormatCode.TEXT,
                        mock(SessionState.class),
                        Type.int64(),
                        Oid.INT8)
                    .stringParse());
    assertEquals("Invalid int8 value: foo", exception.getMessage());
    exception =
        assertThrows(
            PGException.class,
            () ->
                new ArrayParser(
                        "{100, bar}".getBytes(StandardCharsets.UTF_8),
                        FormatCode.TEXT,
                        mock(SessionState.class),
                        Type.int64(),
                        Oid.INT8)
                    .stringParse());
    assertEquals("Invalid int8 value: bar", exception.getMessage());
  }

  @Test
  public void testBool() {
    assertEquals(
        Arrays.asList(true, null, false),
        new ArrayParser(
                "{true,null,false}".getBytes(StandardCharsets.UTF_8),
                FormatCode.TEXT,
                mock(SessionState.class),
                Type.bool(),
                Oid.BOOL)
            .item);
    assertEquals(
        Arrays.asList(true, null, false),
        new ArrayParser(
                "{on,null,off}".getBytes(StandardCharsets.UTF_8),
                FormatCode.TEXT,
                mock(SessionState.class),
                Type.bool(),
                Oid.BOOL)
            .item);
    assertEquals(
        Arrays.asList(true, null, false),
        new ArrayParser(
                "{t,null,f}".getBytes(StandardCharsets.UTF_8),
                FormatCode.TEXT,
                mock(SessionState.class),
                Type.bool(),
                Oid.BOOL)
            .item);
  }

  @Test
  public void testBytea() {
    byte[] bytes1 = BinaryParser.bytesToHex("bytes1".getBytes(StandardCharsets.UTF_8));
    byte[] bytes2 = BinaryParser.bytesToHex("bytes2".getBytes(StandardCharsets.UTF_8));
    assertEquals(
        Arrays.asList(ByteArray.copyFrom("bytes1"), null, ByteArray.copyFrom("bytes2")),
        new ArrayParser(
                ("{\"\\"
                        + new String(bytes1, StandardCharsets.UTF_8)
                        + "\",null,\"\\"
                        + new String(bytes2, StandardCharsets.UTF_8)
                        + "\"}")
                    .getBytes(StandardCharsets.UTF_8),
                FormatCode.TEXT,
                mock(SessionState.class),
                Type.bytes(),
                Oid.BYTEA)
            .item);
  }

  @Test
  public void testFloat32() {
    assertEquals(
        Arrays.asList(3.14f, null, -99.99f),
        new ArrayParser(
                "{3.14,null,-99.99}".getBytes(StandardCharsets.UTF_8),
                FormatCode.TEXT,
                mock(SessionState.class),
                Type.float32(),
                Oid.FLOAT4)
            .item);
  }

  @Test
  public void testFloat64() {
    assertEquals(
        Arrays.asList(3.14d, null, -99.99),
        new ArrayParser(
                "{3.14,null,-99.99}".getBytes(StandardCharsets.UTF_8),
                FormatCode.TEXT,
                mock(SessionState.class),
                Type.float64(),
                Oid.FLOAT8)
            .item);
  }

  @Test
  public void testTimestamp() {
    assertEquals(
        Arrays.asList(
            Timestamp.parseTimestamp("2023-02-13T19:15:00.123456Z"),
            null,
            Timestamp.parseTimestamp("2000-01-01T00:00:00Z")),
        new ArrayParser(
                "{\"2023-02-13T19:15:00.123456+00:00\",null,\"2000-01-01T00:00:00+00\"}"
                    .getBytes(StandardCharsets.UTF_8),
                FormatCode.TEXT,
                mock(SessionState.class),
                Type.timestamp(),
                Oid.TIMESTAMPTZ)
            .item);
    assertEquals(
        Arrays.asList(
            Timestamp.parseTimestamp("2023-02-13T19:15:00.123456Z"),
            null,
            Timestamp.parseTimestamp("2000-01-01T00:00:00Z")),
        new ArrayParser(
                "{2023-02-13T19:15:00.123456+00:00,null,2000-01-01T00:00:00+00}"
                    .getBytes(StandardCharsets.UTF_8),
                FormatCode.TEXT,
                mock(SessionState.class),
                Type.timestamp(),
                Oid.TIMESTAMPTZ)
            .item);
  }

  @Test
  public void testDate() {
    assertEquals(
        Arrays.asList(Date.parseDate("2023-02-13"), null, Date.parseDate("2000-01-01")),
        new ArrayParser(
                "{\"2023-02-13\",null,\"2000-01-01\"}".getBytes(StandardCharsets.UTF_8),
                FormatCode.TEXT,
                mock(SessionState.class),
                Type.date(),
                Oid.DATE)
            .item);
    assertEquals(
        Arrays.asList(Date.parseDate("2023-02-13"), null, Date.parseDate("2000-01-01")),
        new ArrayParser(
                "{2023-02-13,null,2000-01-01}".getBytes(StandardCharsets.UTF_8),
                FormatCode.TEXT,
                mock(SessionState.class),
                Type.date(),
                Oid.DATE)
            .item);
  }

  @Test
  public void testNumeric() {
    assertEquals(
        "{3.14,NULL,6.626}",
        new ArrayParser(
                "{3.14,null,6.626}".getBytes(StandardCharsets.UTF_8),
                FormatCode.TEXT,
                mock(SessionState.class),
                Type.pgNumeric(),
                Oid.NUMERIC)
            .stringParse());
    assertEquals(
        "{3.14,NULL,6.626}",
        new ArrayParser(
                "{\"3.14\",null,\"6.626\"}".getBytes(StandardCharsets.UTF_8),
                FormatCode.TEXT,
                mock(SessionState.class),
                Type.pgNumeric(),
                Oid.NUMERIC)
            .stringParse());
  }

  @Test
  public void testJsonb() {
    String value =
        "{\"{\\\"key1\\\": \\\"value1\\\", \\\"key2\\\": \\\"value2\\\"}\",NULL,\"{\\\"key1\\\": \\\"value3\\\", \\\"key2\\\": \\\"value4\\\"}\"}";
    assertEquals(
        Arrays.asList(
            "{\"key1\": \"value1\", \"key2\": \"value2\"}",
            null,
            "{\"key1\": \"value3\", \"key2\": \"value4\"}"),
        new ArrayParser(
                value.getBytes(StandardCharsets.UTF_8),
                FormatCode.TEXT,
                mock(SessionState.class),
                Type.pgJsonb(),
                Oid.JSONB)
            .item);
  }

  @Test
  public void testInvalidTextValue() {
    PGException exception =
        assertThrows(
            PGException.class,
            () ->
                new ArrayParser(
                    "1,2,3".getBytes(StandardCharsets.UTF_8),
                    FormatCode.TEXT,
                    mock(SessionState.class),
                    Type.int64(),
                    Oid.INT8));
    assertEquals("Missing '{' at start of array value: 1,2,3", exception.getMessage());
    assertEquals(SQLState.InvalidParameterValue, exception.getSQLState());

    exception =
        assertThrows(
            PGException.class,
            () ->
                new ArrayParser(
                    "{,}".getBytes(StandardCharsets.UTF_8),
                    FormatCode.TEXT,
                    mock(SessionState.class),
                    Type.int64(),
                    Oid.INT8));
    assertEquals("Invalid element in array: {,}", exception.getMessage());
    assertEquals(SQLState.InvalidParameterValue, exception.getSQLState());

    exception =
        assertThrows(
            PGException.class,
            () ->
                new ArrayParser(
                    "{1,}".getBytes(StandardCharsets.UTF_8),
                    FormatCode.TEXT,
                    mock(SessionState.class),
                    Type.int64(),
                    Oid.INT8));
    assertEquals("Invalid element in array: {1,}", exception.getMessage());
    assertEquals(SQLState.InvalidParameterValue, exception.getSQLState());
  }

  @Test
  public void testLinefeed() {
    assertEquals(
        "{1,2,3}",
        new ArrayParser(
                "{1\n,2\n,3\n}".getBytes(StandardCharsets.UTF_8),
                FormatCode.TEXT,
                mock(SessionState.class),
                Type.int64(),
                Oid.INT8)
            .stringParse());
    assertEquals(
        "{1,2,3}",
        new ArrayParser(
                "{1,\n2,\n3\n}".getBytes(StandardCharsets.UTF_8),
                FormatCode.TEXT,
                mock(SessionState.class),
                Type.int64(),
                Oid.INT8)
            .stringParse());
    assertEquals(
        "{1,2,3}",
        new ArrayParser(
                "{1,\n\n2\n,\n\n3}".getBytes(StandardCharsets.UTF_8),
                FormatCode.TEXT,
                mock(SessionState.class),
                Type.int64(),
                Oid.INT8)
            .stringParse());
  }

  @Test
  public void testInt64StringParse() {
    ArrayParser parser =
        new ArrayParser(
            createArrayResultSet(Type.int64(), Value.int64Array(Arrays.asList(1L, null, 2L))),
            0,
            mock(SessionState.class));

    assertEquals("{1,NULL,2}", parser.stringParse());
  }

  @Test
  public void testBoolStringParse() {
    ArrayParser parser =
        new ArrayParser(
            createArrayResultSet(Type.bool(), Value.boolArray(Arrays.asList(true, null, false))),
            0,
            mock(SessionState.class));

    assertEquals("{t,NULL,f}", parser.stringParse());
  }

  @Test
  public void testBytesStringParse() {
    ArrayParser parser =
        new ArrayParser(
            createArrayResultSet(
                Type.bytes(),
                Value.bytesArray(
                    Arrays.asList(ByteArray.copyFrom("test1"), null, ByteArray.copyFrom("test2")))),
            0,
            mock(SessionState.class));

    assertEquals("{\"\\\\x7465737431\",NULL,\"\\\\x7465737432\"}", parser.stringParse());
  }

  @Test
  public void testFloat64StringParse() {
    ArrayParser parser =
        new ArrayParser(
            createArrayResultSet(
                Type.float64(), Value.float64Array(Arrays.asList(3.14, null, 6.626))),
            0,
            mock(SessionState.class));

    assertEquals("{3.14,NULL,6.626}", parser.stringParse());
  }

  @Test
  public void testNumericStringParse() {
    ArrayParser parser =
        new ArrayParser(
            createArrayResultSet(
                Type.pgNumeric(), Value.pgNumericArray(Arrays.asList("3.14", null, "6.626"))),
            0,
            mock(SessionState.class));

    assertEquals("{3.14,NULL,6.626}", parser.stringParse());
  }

  @Test
  public void testDateStringParse() {
    ArrayParser parser =
        new ArrayParser(
            createArrayResultSet(
                Type.date(),
                Value.dateArray(
                    Arrays.asList(
                        Date.parseDate("2022-07-08"), null, Date.parseDate("2000-01-01")))),
            0,
            mock(SessionState.class));

    assertEquals("{\"2022-07-08\",NULL,\"2000-01-01\"}", parser.stringParse());
  }

  @Test
  public void testTimestampStringParse() {
    SessionState sessionState = mock(SessionState.class);
    when(sessionState.getTimezone()).thenReturn(ZoneId.of("UTC"));

    ArrayParser parser =
        new ArrayParser(
            createArrayResultSet(
                Type.timestamp(),
                Value.timestampArray(
                    Arrays.asList(
                        Timestamp.parseTimestamp("2022-07-08T07:00:02.123456789Z"),
                        null,
                        Timestamp.parseTimestamp("2000-01-01T00:00:00Z")))),
            0,
            sessionState);

    assertEquals(
        "{\"2022-07-08 07:00:02.123456+00\",NULL,\"2000-01-01 00:00:00+00\"}",
        parser.stringParse());
  }

  @Test
  public void testStringStringParse() {
    ArrayParser parser =
        new ArrayParser(
            createArrayResultSet(
                Type.string(), Value.stringArray(Arrays.asList("test1", null, "test2"))),
            0,
            mock(SessionState.class));

    assertEquals("{\"test1\",NULL,\"test2\"}", parser.stringParse());
  }

  @Test
  public void testStringArrayWithNonAsciiAndQuotes() {
    ArrayParser parser =
        new ArrayParser(
            createArrayResultSet(
                Type.string(),
                Value.stringArray(
                    Arrays.asList(
                        "é", "café", "foo\"bar", "back\\slash", "line1\nline2", null, "中文", "🎉"))),
            0,
            mock(SessionState.class));

    assertEquals(
        "{\"é\",\"café\",\"foo\\\"bar\",\"back\\\\slash\",\"line1\nline2\",NULL,\"中文\",\"🎉\"}",
        parser.stringParse());
  }

  @Test
  public void testEscapeArrayElement() {
    assertNull(ArrayParser.escapeArrayElement(null));
    assertEquals("", ArrayParser.escapeArrayElement(""));
    assertEquals("test", ArrayParser.escapeArrayElement("test"));
    assertEquals("é", ArrayParser.escapeArrayElement("é"));
    assertEquals("café", ArrayParser.escapeArrayElement("café"));
    assertEquals("中文", ArrayParser.escapeArrayElement("中文"));
    assertEquals("line1\nline2", ArrayParser.escapeArrayElement("line1\nline2"));
    assertEquals("tab1\ttab2", ArrayParser.escapeArrayElement("tab1\ttab2"));
    assertEquals("foo\\\"bar", ArrayParser.escapeArrayElement("foo\"bar"));
    assertEquals("foo\\\\bar", ArrayParser.escapeArrayElement("foo\\bar"));
    assertEquals("foo\\\\bar\\\"baz", ArrayParser.escapeArrayElement("foo\\bar\"baz"));
    assertEquals("\\\\\\\"", ArrayParser.escapeArrayElement("\\\""));
    assertEquals("\\\"start", ArrayParser.escapeArrayElement("\"start"));
    assertEquals("end\\\"", ArrayParser.escapeArrayElement("end\""));
    assertEquals("\\\\start", ArrayParser.escapeArrayElement("\\start"));
    assertEquals("end\\\\", ArrayParser.escapeArrayElement("end\\"));
    assertEquals("\\\"test\\\"", ArrayParser.escapeArrayElement("\"test\""));
    assertEquals("\\\\test\\\\", ArrayParser.escapeArrayElement("\\test\\"));
    assertEquals("\\\"", ArrayParser.escapeArrayElement("\""));
    assertEquals("\\\\", ArrayParser.escapeArrayElement("\\"));
    assertEquals("\\\"\\\"", ArrayParser.escapeArrayElement("\"\""));
    assertEquals("\\\\\\\\", ArrayParser.escapeArrayElement("\\\\"));
    assertEquals(
        "café \\\"with quotes\\\" and \\\\",
        ArrayParser.escapeArrayElement("café \"with quotes\" and \\"));
    assertEquals("🎉", ArrayParser.escapeArrayElement("🎉"));
  }

  @Test
  public void testJsonStringParse() {
    ArrayParser parser =
        new ArrayParser(
            createArrayResultSet(
                Type.pgJsonb(),
                Value.pgJsonbArray(
                    Arrays.asList("{\"key\": \"value1\"}", null, "{\"key\": \"value2\"}"))),
            0,
            mock(SessionState.class));

    assertEquals(
        "{\"{\\\"key\\\": \\\"value1\\\"}\",NULL,\"{\\\"key\\\": \\\"value2\\\"}\"}",
        parser.stringParse());
  }

  @Test
  public void testNullBinaryArray() {
    assertNull(ArrayParser.binaryArrayToList(null, false));
    assertNull(ArrayParser.binaryArrayToList(null, true));
  }

  @Test
  public void testNullTextArray() {
    assertNull(
        ArrayParser.stringArrayToList(null, Oid.UNSPECIFIED, mock(SessionState.class), false));
    assertNull(
        ArrayParser.stringArrayToList(null, Oid.UNSPECIFIED, mock(SessionState.class), true));
  }

  @Test
  public void testStringArrayToList_jsonWithAdjacentQuotes() {
    List<?> result =
        ArrayParser.stringArrayToList(
            "{\"{\\\"k\\\":\\\"\\\"}\"}", Oid.JSONB, mock(SessionState.class), false);
    assertEquals(ImmutableList.of("{\"k\":\"\"}"), result);
  }

  @Test
  public void testStringArrayToList_unquotedWithDashes() {
    List<?> result =
        ArrayParser.stringArrayToList(
            "{--foo, a, --, b}", Oid.TEXT, mock(SessionState.class), false);
    assertEquals(ImmutableList.of("--foo", "a", "--", "b"), result);
  }

  @Test
  public void testStringArrayToList_oversizedDimensionHeader() {
    SessionState sessionState = mock(SessionState.class);
    PGException intArrayException =
        assertThrows(
            PGException.class,
            () ->
                ArrayParser.stringArrayToList("[1:400000000]={1}", Oid.INT8, sessionState, false));
    assertEquals(SQLState.InvalidParameterValue, intArrayException.getSQLState());
    assertEquals(
        "Specified array dimensions do not match array contents: [1:400000000]={1}",
        intArrayException.getMessage());

    PGException textArrayException =
        assertThrows(
            PGException.class,
            () ->
                ArrayParser.stringArrayToList("[1:2147483647]={1}", Oid.TEXT, sessionState, true));
    assertEquals(SQLState.InvalidParameterValue, textArrayException.getSQLState());
    assertEquals(
        "Specified array dimensions do not match array contents: [1:2147483647]={1}",
        textArrayException.getMessage());

    PGException bindException =
        assertThrows(
            PGException.class,
            () ->
                ArrayParser.bind(
                    ImmutableMap.builder(),
                    "p1",
                    "[1:400000000]={1}".getBytes(StandardCharsets.UTF_8),
                    Oid.INT8_ARRAY,
                    FormatCode.TEXT,
                    sessionState));
    assertEquals(SQLState.InvalidParameterValue, bindException.getSQLState());
    assertEquals(
        "Specified array dimensions do not match array contents: [1:400000000]={1}",
        bindException.getMessage());
  }

  @Test
  public void testBindIntervalArray() {
    ImmutableMap.Builder<String, Value> builder = ImmutableMap.builder();
    Interval interval = Interval.parseFromString("P1Y2M3DT4H5M6S");
    ArrayParser.bind(builder, "p1", ImmutableList.of(interval), Oid.INTERVAL);
    ImmutableMap<String, Value> parameters = builder.build();
    assertEquals(Value.intervalArray(ImmutableList.of(interval)), parameters.get("p1"));
  }

  @Test
  public void testParserBindIntervalArray() {
    ImmutableMap.Builder<String, Value> builder = ImmutableMap.builder();
    Parser.bind(
        builder,
        "p1",
        "{1 year 2 months, 01:00:00}".getBytes(StandardCharsets.UTF_8),
        Oid.INTERVAL_ARRAY,
        FormatCode.TEXT,
        mock(SessionState.class));
    ImmutableMap<String, Value> parameters = builder.build();
    assertEquals(
        Value.intervalArray(
            ImmutableList.of(
                IntervalParser.toInterval("1 year 2 months"),
                IntervalParser.toInterval("01:00:00"))),
        parameters.get("p1"));
  }

  @Test
  public void testStringParseUuid() {
    UUID uuid = UUID.fromString("1e4d8cd3-099d-4954-a5c1-85272713c3e9");
    ArrayParser parser =
        new ArrayParser(
            createArrayResultSet(Type.uuid(), Value.uuidArray(ImmutableList.of(uuid))),
            0,
            mock(SessionState.class));
    assertEquals("{\"1e4d8cd3-099d-4954-a5c1-85272713c3e9\"}", parser.stringParse());
  }

  @Test
  public void testStringParseInterval() {
    Interval interval = IntervalParser.toInterval("1 year 2 months");
    ArrayParser parser =
        new ArrayParser(
            createArrayResultSet(Type.interval(), Value.intervalArray(ImmutableList.of(interval))),
            0,
            mock(SessionState.class));
    assertEquals("{14 mons 0 days 00:00:0.000000}", parser.stringParse());
  }

  @Test
  public void testBinaryArrayToList_EmptyArray_ZeroDimensions() {
    byte[] data = new byte[12];
    ByteConverter.int4(data, 0, 0); // 0 dimensions
    ByteConverter.int4(data, 4, 0); // null flag
    ByteConverter.int4(data, 8, Oid.INT8); // oid

    List<?> resultWithoutConversion = ArrayParser.binaryArrayToList(data, false);
    assertNotNull(resultWithoutConversion);
    assertTrue(resultWithoutConversion.isEmpty());

    List<?> resultWithConversion = ArrayParser.binaryArrayToList(data, true);
    assertNotNull(resultWithConversion);
    assertTrue(resultWithConversion.isEmpty());
  }

  @Test
  public void testBinaryArrayToList_EmptyArray_OneDimension() {
    byte[] data = new byte[20];
    ByteConverter.int4(data, 0, 1); // 1 dimension
    ByteConverter.int4(data, 4, 0); // null flag
    ByteConverter.int4(data, 8, Oid.INT8); // oid
    ByteConverter.int4(data, 12, 0); // size = 0
    ByteConverter.int4(data, 16, 1); // lower bound = 1

    List<?> resultWithoutConversion = ArrayParser.binaryArrayToList(data, false);
    assertNotNull(resultWithoutConversion);
    assertTrue(resultWithoutConversion.isEmpty());

    List<?> resultWithConversion = ArrayParser.binaryArrayToList(data, true);
    assertNotNull(resultWithConversion);
    assertTrue(resultWithConversion.isEmpty());
  }

  @Test
  public void testBinaryArrayToList_SingleDimensionWithElements() {
    byte[] data = new byte[20 + 4 + 8 + 4 + 4 + 8];
    ByteConverter.int4(data, 0, 1); // 1 dimension
    ByteConverter.int4(data, 4, 1); // null flag
    ByteConverter.int4(data, 8, Oid.INT8); // oid
    ByteConverter.int4(data, 12, 3); // size = 3
    ByteConverter.int4(data, 16, 1); // lower bound = 1

    // element 1: length 8, value 100L
    ByteConverter.int4(data, 20, 8);
    ByteConverter.int8(data, 24, 100L);

    // element 2: length -1 (null)
    ByteConverter.int4(data, 32, -1);

    // element 3: length 8, value 200L
    ByteConverter.int4(data, 36, 8);
    ByteConverter.int8(data, 40, 200L);

    List<?> result = ArrayParser.binaryArrayToList(data, false);
    assertNotNull(result);
    assertEquals(Arrays.asList(100L, null, 200L), result);
  }

  @Test
  public void testBinaryArrayToList_SingleDimensionWithInt4Conversion() {
    byte[] data = new byte[20 + 4 + 4 + 4 + 4 + 4];
    ByteConverter.int4(data, 0, 1); // 1 dimension
    ByteConverter.int4(data, 4, 1); // null flag
    ByteConverter.int4(data, 8, Oid.INT4); // oid
    ByteConverter.int4(data, 12, 3); // size = 3
    ByteConverter.int4(data, 16, 1); // lower bound = 1

    // element 1: length 4, value 10
    ByteConverter.int4(data, 20, 4);
    ByteConverter.int4(data, 24, 10);

    // element 2: length -1 (null)
    ByteConverter.int4(data, 28, -1);

    // element 3: length 4, value 20
    ByteConverter.int4(data, 32, 4);
    ByteConverter.int4(data, 36, 20);

    List<?> resultWithoutConversion = ArrayParser.binaryArrayToList(data, false);
    assertNotNull(resultWithoutConversion);
    assertEquals(Arrays.asList(10, null, 20), resultWithoutConversion);

    List<?> resultWithConversion = ArrayParser.binaryArrayToList(data, true);
    assertNotNull(resultWithConversion);
    assertEquals(Arrays.asList(10L, null, 20L), resultWithConversion);
  }

  @Test
  public void testBinaryArrayToList_TooShort() {
    byte[] data = new byte[11];
    PGException exception =
        assertThrows(PGException.class, () -> ArrayParser.binaryArrayToList(data, false));
    assertEquals(SQLState.InvalidParameterValue, exception.getSQLState());
    assertEquals("Invalid array value", exception.getMessage());
  }

  @Test
  public void testBinaryArrayToList_TrailingDataOnZeroDimensions() {
    byte[] data = new byte[13];
    ByteConverter.int4(data, 0, 0); // 0 dimensions
    ByteConverter.int4(data, 4, 0); // null flag
    ByteConverter.int4(data, 8, Oid.INT8); // oid
    data[12] = 1; // trailing byte

    PGException exception =
        assertThrows(PGException.class, () -> ArrayParser.binaryArrayToList(data, false));
    assertEquals(SQLState.InvalidParameterValue, exception.getSQLState());
    assertEquals("Invalid array value", exception.getMessage());
  }

  @Test
  public void testBinaryArrayToList_TrailingDataOnOneDimension() {
    byte[] data = new byte[21];
    ByteConverter.int4(data, 0, 1); // 1 dimension
    ByteConverter.int4(data, 4, 0); // null flag
    ByteConverter.int4(data, 8, Oid.INT8); // oid
    ByteConverter.int4(data, 12, 0); // size = 0
    ByteConverter.int4(data, 16, 1); // lower bound = 1
    data[20] = 1; // trailing byte

    PGException exception =
        assertThrows(PGException.class, () -> ArrayParser.binaryArrayToList(data, false));
    assertEquals(SQLState.InvalidParameterValue, exception.getSQLState());
    assertEquals("Invalid array value", exception.getMessage());
  }

  @Test
  public void testBinaryArrayToList_NegativeDimensions() {
    byte[] data = new byte[20];
    ByteConverter.int4(data, 0, -1);
    PGException exception =
        assertThrows(PGException.class, () -> ArrayParser.binaryArrayToList(data, false));
    assertEquals(SQLState.InvalidParameterValue, exception.getSQLState());
    assertEquals("Only single-dimension arrays are supported", exception.getMessage());
  }

  @Test
  public void testBinaryArrayToList_NegativeSize() {
    byte[] data = new byte[20];
    ByteConverter.int4(data, 0, 1);
    ByteConverter.int4(data, 4, 0);
    ByteConverter.int4(data, 8, Oid.INT8);
    ByteConverter.int4(data, 12, -1);
    ByteConverter.int4(data, 16, 1);

    PGException exception =
        assertThrows(PGException.class, () -> ArrayParser.binaryArrayToList(data, false));
    assertEquals(SQLState.InvalidParameterValue, exception.getSQLState());
    assertEquals("Invalid array value", exception.getMessage());
  }

  @Test
  public void testBinaryArrayToList_NegativeElementSize() {
    byte[] data = new byte[24];
    ByteConverter.int4(data, 0, 1);
    ByteConverter.int4(data, 4, 0);
    ByteConverter.int4(data, 8, Oid.INT8);
    ByteConverter.int4(data, 12, 1);
    ByteConverter.int4(data, 16, 1);
    ByteConverter.int4(data, 20, -2); // invalid element size

    PGException exception =
        assertThrows(PGException.class, () -> ArrayParser.binaryArrayToList(data, false));
    assertEquals(SQLState.InvalidParameterValue, exception.getSQLState());
    assertEquals("Invalid array value", exception.getMessage());
  }

  @Test
  public void testBinaryArrayToList_SizeExceedsStreamRemaining() {
    byte[] data = new byte[20];
    ByteConverter.int4(data, 0, 1);
    ByteConverter.int4(data, 4, 0);
    ByteConverter.int4(data, 8, Oid.INT8);
    ByteConverter.int4(
        data, 12, 1_000_000_000); // 1 billion elements declared, but 0 remaining bytes
    ByteConverter.int4(data, 16, 1);

    PGException exception =
        assertThrows(PGException.class, () -> ArrayParser.binaryArrayToList(data, false));
    assertEquals(SQLState.InvalidParameterValue, exception.getSQLState());
    assertEquals("Invalid array value", exception.getMessage());
  }

  @Test
  public void testBinaryArrayToList_ElementSizeExceedsStreamRemaining() {
    byte[] data = new byte[24];
    ByteConverter.int4(data, 0, 1);
    ByteConverter.int4(data, 4, 0);
    ByteConverter.int4(data, 8, Oid.INT8);
    ByteConverter.int4(data, 12, 1);
    ByteConverter.int4(data, 16, 1);
    ByteConverter.int4(data, 20, 1_000_000_000); // 1 GB element declared, but 0 remaining bytes

    PGException exception =
        assertThrows(PGException.class, () -> ArrayParser.binaryArrayToList(data, false));
    assertEquals(SQLState.InvalidParameterValue, exception.getSQLState());
    assertEquals("Invalid array value", exception.getMessage());
  }

  @Test
  public void testBinaryParse_EmptyArray() {
    ArrayParser parser =
        new ArrayParser(
            createArrayResultSet(Type.int64(), Value.int64Array(ImmutableList.of())),
            0,
            mock(SessionState.class));

    byte[] binary = parser.binaryParse();
    assertNotNull(binary);
    assertEquals(12, binary.length);
    assertEquals(0, ByteConverter.int4(binary, 0)); // dimensions = 0
    assertEquals(0, ByteConverter.int4(binary, 4)); // null flag = 0
    assertEquals(Oid.INT8, ByteConverter.int4(binary, 8)); // oid = INT8

    List<?> roundTrip = ArrayParser.binaryArrayToList(binary, false);
    assertNotNull(roundTrip);
    assertTrue(roundTrip.isEmpty());
  }

  @Test
  public void testBind_EmptyBinaryArray() {
    byte[] data = new byte[12];
    ByteConverter.int4(data, 0, 0); // 0 dimensions
    ByteConverter.int4(data, 4, 0); // null flag
    ByteConverter.int4(data, 8, Oid.INT8); // oid

    ImmutableMap.Builder<String, Value> builder = ImmutableMap.builder();
    ArrayParser.bind(
        builder, "p1", data, Oid.INT8_ARRAY, FormatCode.BINARY, mock(SessionState.class));
    ImmutableMap<String, Value> parameters = builder.build();

    assertEquals(Value.int64Array(ImmutableList.of()), parameters.get("p1"));
  }

  @Test
  public void testArrayParser_BinaryConstructorWithEmptyArray() {
    byte[] data = new byte[12];
    ByteConverter.int4(data, 0, 0); // 0 dimensions
    ByteConverter.int4(data, 4, 0); // null flag
    ByteConverter.int4(data, 8, Oid.INT8); // oid

    ArrayParser parser =
        new ArrayParser(data, FormatCode.BINARY, mock(SessionState.class), Type.int64(), Oid.INT8);

    assertNotNull(parser.getItem());
    assertTrue(parser.getItem().isEmpty());
    assertEquals("{}", parser.stringParse());
    assertEquals("[]", parser.spannerParse());
    byte[] binary = parser.binaryParse();
    assertEquals(12, binary.length);
    assertEquals(0, ByteConverter.int4(binary, 0));
  }

  @Test
  public void testBinaryArrayToList_RejectsNestedArrayOid() throws IOException {
    int[] arrayOids =
        new int[] {
          Oid.BOOL_ARRAY,
          Oid.BYTEA_ARRAY,
          Oid.DATE_ARRAY,
          Oid.FLOAT4_ARRAY,
          Oid.FLOAT8_ARRAY,
          Oid.INT2_ARRAY,
          Oid.INT4_ARRAY,
          Oid.INT8_ARRAY,
          Oid.OID_ARRAY,
          Oid.NUMERIC_ARRAY,
          Oid.TEXT_ARRAY,
          Oid.VARCHAR_ARRAY,
          Oid.UUID_ARRAY,
          Oid.TIMESTAMP_ARRAY,
          Oid.TIMESTAMPTZ_ARRAY,
          Oid.INTERVAL_ARRAY,
          Oid.JSONB_ARRAY,
          Oid.BIT_ARRAY,
        };
    byte[] inner = new byte[12];
    ByteConverter.int4(inner, 0, 0);
    ByteConverter.int4(inner, 4, 0);
    ByteConverter.int4(inner, 8, Oid.INT8);

    for (int arrayOid : arrayOids) {
      byte[] oneDim = createBinaryArrayPayload(arrayOid, Collections.singletonList(inner));
      PGException oneDimException =
          assertThrows(PGException.class, () -> ArrayParser.binaryArrayToList(oneDim, false));
      assertEquals(SQLState.InvalidParameterValue, oneDimException.getSQLState());
      assertEquals("Unsupported array element type: " + arrayOid, oneDimException.getMessage());

      byte[] zeroDim = new byte[12];
      ByteConverter.int4(zeroDim, 0, 0);
      ByteConverter.int4(zeroDim, 4, 0);
      ByteConverter.int4(zeroDim, 8, arrayOid);
      PGException zeroDimException =
          assertThrows(PGException.class, () -> ArrayParser.binaryArrayToList(zeroDim, false));
      assertEquals(SQLState.InvalidParameterValue, zeroDimException.getSQLState());
      assertEquals("Unsupported array element type: " + arrayOid, zeroDimException.getMessage());

      PGException bindException =
          assertThrows(
              PGException.class,
              () ->
                  ArrayParser.bind(
                      ImmutableMap.builder(),
                      "p1",
                      oneDim,
                      arrayOid,
                      FormatCode.BINARY,
                      mock(SessionState.class)));
      assertEquals(SQLState.InvalidParameterValue, bindException.getSQLState());
    }
  }

  @Test
  public void testBinaryArrayToList_RejectsUnsupportedAndUnspecifiedOids() throws IOException {
    for (int unsupportedOid : new int[] {Oid.UNSPECIFIED, 999_999}) {
      byte[] payload =
          createBinaryArrayPayload(unsupportedOid, Collections.singletonList(new byte[4]));
      PGException exception =
          assertThrows(PGException.class, () -> ArrayParser.binaryArrayToList(payload, false));
      assertEquals(SQLState.InvalidParameterValue, exception.getSQLState());
      assertEquals("Unsupported array element type: " + unsupportedOid, exception.getMessage());
    }
  }

  @Test
  public void testBinaryArrayToList_ExpectedElementOidValidation() throws IOException {
    byte[] int8Payload =
        createBinaryArrayPayload(
            Oid.INT8, Collections.singletonList(new LongParser(42L).binaryParse()));
    assertEquals(
        ImmutableList.of(42L), ArrayParser.binaryArrayToList(int8Payload, Oid.INT8, false));
    assertEquals(ImmutableList.of(42L), ArrayParser.binaryArrayToList(int8Payload, Oid.OID, false));

    byte[] oidPayload =
        createBinaryArrayPayload(
            Oid.OID, Collections.singletonList(new LongParser(99L).binaryParse()));
    assertEquals(ImmutableList.of(99L), ArrayParser.binaryArrayToList(oidPayload, Oid.INT8, false));

    byte[] int2Bytes = new byte[2];
    ByteConverter.int2(int2Bytes, 0, (short) 5);
    byte[] int2Payload = createBinaryArrayPayload(Oid.INT2, Collections.singletonList(int2Bytes));
    assertEquals(ImmutableList.of(5L), ArrayParser.binaryArrayToList(int2Payload, Oid.INT8, true));
    assertThrows(
        PGException.class, () -> ArrayParser.binaryArrayToList(int2Payload, Oid.INT8, false));

    byte[] int4BytesForInt8 = new byte[4];
    ByteConverter.int4(int4BytesForInt8, 0, 6);
    byte[] int4PayloadForInt8 =
        createBinaryArrayPayload(Oid.INT4, Collections.singletonList(int4BytesForInt8));
    assertEquals(
        ImmutableList.of(6L), ArrayParser.binaryArrayToList(int4PayloadForInt8, Oid.INT8, true));

    PGException mismatchException =
        assertThrows(
            PGException.class, () -> ArrayParser.binaryArrayToList(int8Payload, Oid.TEXT, false));
    assertEquals(SQLState.InvalidParameterValue, mismatchException.getSQLState());

    PGException int8ExpectingInt4Exception =
        assertThrows(
            PGException.class, () -> ArrayParser.binaryArrayToList(int8Payload, Oid.INT4, false));
    assertEquals(SQLState.InvalidParameterValue, int8ExpectingInt4Exception.getSQLState());

    byte[] bitPayload =
        createBinaryArrayPayload(Oid.BIT, Collections.singletonList(new byte[] {1}));
    assertEquals(
        ImmutableList.of(true), ArrayParser.binaryArrayToList(bitPayload, Oid.BOOL, false));
    byte[] boolPayload =
        createBinaryArrayPayload(Oid.BOOL, Collections.singletonList(new byte[] {0}));
    assertEquals(
        ImmutableList.of(false), ArrayParser.binaryArrayToList(boolPayload, Oid.BIT, false));
    assertThrows(
        PGException.class, () -> ArrayParser.binaryArrayToList(int8Payload, Oid.BOOL, false));
    assertThrows(
        PGException.class, () -> ArrayParser.binaryArrayToList(int8Payload, Oid.BIT, false));
    assertThrows(
        PGException.class, () -> ArrayParser.binaryArrayToList(boolPayload, Oid.OID, false));

    byte[] textPayload =
        createBinaryArrayPayload(
            Oid.TEXT, Collections.singletonList("hello".getBytes(StandardCharsets.UTF_8)));
    assertEquals(
        ImmutableList.of("hello"), ArrayParser.binaryArrayToList(textPayload, Oid.VARCHAR, false));
    byte[] varcharPayload =
        createBinaryArrayPayload(
            Oid.VARCHAR, Collections.singletonList("world".getBytes(StandardCharsets.UTF_8)));
    assertEquals(
        ImmutableList.of("world"), ArrayParser.binaryArrayToList(varcharPayload, Oid.TEXT, false));

    Timestamp timestamp = Timestamp.parseTimestamp("2023-02-13T19:15:00.123456Z");
    byte[] timestampBytes = new TimestampParser(timestamp, mock(SessionState.class)).binaryParse();
    byte[] timestampPayload =
        createBinaryArrayPayload(Oid.TIMESTAMP, Collections.singletonList(timestampBytes));
    assertEquals(
        ImmutableList.of(timestamp),
        ArrayParser.binaryArrayToList(timestampPayload, Oid.TIMESTAMPTZ, false));
    byte[] timestamptzPayload =
        createBinaryArrayPayload(Oid.TIMESTAMPTZ, Collections.singletonList(timestampBytes));
    assertEquals(
        ImmutableList.of(timestamp),
        ArrayParser.binaryArrayToList(timestamptzPayload, Oid.TIMESTAMP, false));
    assertThrows(
        PGException.class, () -> ArrayParser.binaryArrayToList(int8Payload, Oid.TIMESTAMP, false));
    assertThrows(
        PGException.class,
        () -> ArrayParser.binaryArrayToList(int8Payload, Oid.TIMESTAMPTZ, false));

    byte[] zeroDimText = new byte[12];
    ByteConverter.int4(zeroDimText, 0, 0);
    ByteConverter.int4(zeroDimText, 4, 0);
    ByteConverter.int4(zeroDimText, 8, Oid.TEXT);
    assertTrue(ArrayParser.binaryArrayToList(zeroDimText, Type.string(), false).isEmpty());
    PGException zeroDimMismatch =
        assertThrows(
            PGException.class, () -> ArrayParser.binaryArrayToList(zeroDimText, Oid.INT8, false));
    assertEquals(SQLState.InvalidParameterValue, zeroDimMismatch.getSQLState());
  }

  @Test
  public void testBinaryArrayToList_ExpectedElementTypeValidation() throws IOException {
    byte[] int2Bytes = new byte[2];
    ByteConverter.int2(int2Bytes, 0, (short) 3);
    byte[] int2Payload = createBinaryArrayPayload(Oid.INT2, Collections.singletonList(int2Bytes));
    assertEquals(
        ImmutableList.of(3L), ArrayParser.binaryArrayToList(int2Payload, Type.int64(), true));

    byte[] int4Bytes = new byte[4];
    ByteConverter.int4(int4Bytes, 0, 7);
    byte[] int4Payload = createBinaryArrayPayload(Oid.INT4, Collections.singletonList(int4Bytes));
    assertEquals(
        ImmutableList.of(7L), ArrayParser.binaryArrayToList(int4Payload, Type.int64(), true));

    PGException int4WithoutConversion =
        assertThrows(
            PGException.class,
            () -> ArrayParser.binaryArrayToList(int4Payload, Type.int64(), false));
    assertEquals(SQLState.InvalidParameterValue, int4WithoutConversion.getSQLState());

    byte[] oidPayload =
        createBinaryArrayPayload(
            Oid.OID, Collections.singletonList(new LongParser(9L).binaryParse()));
    assertEquals(
        ImmutableList.of(9L), ArrayParser.binaryArrayToList(oidPayload, Type.pgOid(), true));

    assertEquals(
        ImmutableList.of(true),
        ArrayParser.binaryArrayToList(
            createBinaryArrayPayload(Oid.BOOL, Collections.singletonList(new byte[] {1})),
            Type.bool(),
            true));
    assertEquals(
        ImmutableList.of(ByteArray.copyFrom("xy")),
        ArrayParser.binaryArrayToList(
            createBinaryArrayPayload(
                Oid.BYTEA, Collections.singletonList("xy".getBytes(StandardCharsets.UTF_8))),
            Type.bytes(),
            true));
    Date date = Date.parseDate("2024-01-02");
    assertEquals(
        ImmutableList.of(date),
        ArrayParser.binaryArrayToList(
            createBinaryArrayPayload(
                Oid.DATE, Collections.singletonList(DateParser.convertToPG(date))),
            Type.date(),
            true));
    byte[] float4Bytes = new byte[4];
    ByteConverter.float4(float4Bytes, 0, 2.5f);
    assertEquals(
        ImmutableList.of(2.5f),
        ArrayParser.binaryArrayToList(
            createBinaryArrayPayload(Oid.FLOAT4, Collections.singletonList(float4Bytes)),
            Type.float32(),
            true));
    byte[] float8Bytes = new byte[8];
    ByteConverter.float8(float8Bytes, 0, 4.5d);
    assertEquals(
        ImmutableList.of(4.5d),
        ArrayParser.binaryArrayToList(
            createBinaryArrayPayload(Oid.FLOAT8, Collections.singletonList(float8Bytes)),
            Type.float64(),
            true));
    assertEquals(
        ImmutableList.of("12.34"),
        ArrayParser.binaryArrayToList(
            createBinaryArrayPayload(
                Oid.NUMERIC,
                Collections.singletonList(ByteConverter.numeric(new BigDecimal("12.34")))),
            Type.pgNumeric(),
            true));
    UUID uuid = UUID.fromString("1e4d8cd3-099d-4954-a5c1-85272713c3e9");
    assertEquals(
        ImmutableList.of(uuid),
        ArrayParser.binaryArrayToList(
            createBinaryArrayPayload(
                Oid.UUID, Collections.singletonList(UuidParser.binaryEncode(uuid))),
            Type.uuid(),
            true));
    Timestamp timestamp = Timestamp.parseTimestamp("2024-01-02T03:04:05Z");
    assertEquals(
        ImmutableList.of(timestamp),
        ArrayParser.binaryArrayToList(
            createBinaryArrayPayload(
                Oid.TIMESTAMPTZ,
                Collections.singletonList(
                    new TimestampParser(timestamp, mock(SessionState.class)).binaryParse())),
            Type.timestamp(),
            true));
    Interval interval = IntervalParser.toInterval("P1Y");
    assertEquals(
        ImmutableList.of(interval),
        ArrayParser.binaryArrayToList(
            createBinaryArrayPayload(
                Oid.INTERVAL,
                Collections.singletonList(new IntervalParser(interval).binaryParse())),
            Type.interval(),
            true));
    assertEquals(
        ImmutableList.of("{\"k\":1}"),
        ArrayParser.binaryArrayToList(
            createBinaryArrayPayload(
                Oid.JSONB,
                Collections.singletonList("\1{\"k\":1}".getBytes(StandardCharsets.UTF_8))),
            Type.pgJsonb(),
            true));

    byte[] textPayload =
        createBinaryArrayPayload(
            Oid.TEXT, Collections.singletonList("abc".getBytes(StandardCharsets.UTF_8)));
    assertEquals(
        ImmutableList.of("abc"), ArrayParser.binaryArrayToList(textPayload, Type.string(), true));
    PGException mismatch =
        assertThrows(
            PGException.class,
            () -> ArrayParser.binaryArrayToList(textPayload, Type.int64(), true));
    assertEquals(SQLState.InvalidParameterValue, mismatch.getSQLState());

    PGException unsupportedExpectedType =
        assertThrows(
            PGException.class,
            () -> ArrayParser.binaryArrayToList(textPayload, Type.struct(), true));
    assertEquals(SQLState.InvalidParameterValue, unsupportedExpectedType.getSQLState());

    PGException nestedExpectedType =
        assertThrows(
            PGException.class,
            () -> ArrayParser.binaryArrayToList(textPayload, Type.array(Type.int64()), true));
    assertEquals(SQLState.InvalidParameterValue, nestedExpectedType.getSQLState());
  }

  @Test
  public void testBinaryArrayToList_NullWithExpectedConstraints() {
    assertNull(ArrayParser.binaryArrayToList(null, Oid.INT8, false));
    assertNull(ArrayParser.binaryArrayToList(null, Type.int64(), true));
    assertNull(ArrayParser.binaryArrayToList(null, (Type) null, true));
  }

  @Test
  public void testBinaryArrayToList_MalformedHeadersAndTruncation() throws IOException {
    // dimensions > 1
    byte[] twoDim = new byte[20];
    ByteConverter.int4(twoDim, 0, 2);
    ByteConverter.int4(twoDim, 8, Oid.INT8);
    PGException multiDimException =
        assertThrows(PGException.class, () -> ArrayParser.binaryArrayToList(twoDim, false));
    assertEquals(SQLState.InvalidParameterValue, multiDimException.getSQLState());
    assertEquals("Only single-dimension arrays are supported", multiDimException.getMessage());

    // Truncated 1-dimension header (16 bytes instead of 20)
    byte[] truncatedHeader = new byte[16];
    ByteConverter.int4(truncatedHeader, 0, 1);
    ByteConverter.int4(truncatedHeader, 8, Oid.INT8);
    PGException truncatedHeaderException =
        assertThrows(
            PGException.class, () -> ArrayParser.binaryArrayToList(truncatedHeader, false));
    assertEquals(SQLState.InvalidParameterValue, truncatedHeaderException.getSQLState());
    assertEquals("Invalid array value", truncatedHeaderException.getMessage());

    // Mid-loop truncation: declares 2 elements, 10 remaining bytes (so size <= 10/4 fails at
    // element 2 length header)
    byte[] midLoopTruncated = new byte[20 + 4 + 4 + 2];
    ByteConverter.int4(midLoopTruncated, 0, 1);
    ByteConverter.int4(midLoopTruncated, 8, Oid.INT4);
    ByteConverter.int4(midLoopTruncated, 12, 2);
    ByteConverter.int4(midLoopTruncated, 16, 1);
    ByteConverter.int4(midLoopTruncated, 20, 4);
    ByteConverter.int4(midLoopTruncated, 24, 99);
    PGException midLoopException =
        assertThrows(
            PGException.class, () -> ArrayParser.binaryArrayToList(midLoopTruncated, false));
    assertEquals(SQLState.InvalidParameterValue, midLoopException.getSQLState());

    // Trailing byte after a non-empty 1-dim array
    byte[] validOneElement =
        createBinaryArrayPayload(Oid.INT4, Collections.singletonList(new byte[4]));
    byte[] withTrailingByte = Arrays.copyOf(validOneElement, validOneElement.length + 1);
    PGException trailingException =
        assertThrows(
            PGException.class, () -> ArrayParser.binaryArrayToList(withTrailingByte, false));
    assertEquals(SQLState.InvalidParameterValue, trailingException.getSQLState());
    assertEquals("Invalid array value", trailingException.getMessage());
  }

  @Test
  public void testBinaryArrayToList_MalformedScalarElementsReturnInvalidParameterValue()
      throws IOException {
    int[] fixedTypesWithTooShortData =
        new int[] {
          Oid.BOOL,
          Oid.INT2,
          Oid.INT4,
          Oid.INT8,
          Oid.FLOAT4,
          Oid.FLOAT8,
          Oid.DATE,
          Oid.TIMESTAMP,
          Oid.INTERVAL,
          Oid.UUID,
          Oid.NUMERIC,
        };
    for (int oid : fixedTypesWithTooShortData) {
      byte[] payload = createBinaryArrayPayload(oid, Collections.singletonList(new byte[0]));
      PGException exception =
          assertThrows(PGException.class, () -> ArrayParser.binaryArrayToList(payload, false));
      assertEquals(SQLState.InvalidParameterValue, exception.getSQLState());
    }

    // NUMERIC payload >= 8 bytes but claiming invalid digit count
    byte[] badNumeric = new byte[8];
    ByteConverter.int2(badNumeric, 0, (short) 5); // claims 5 digits, 0 provided
    byte[] badNumericArray =
        createBinaryArrayPayload(Oid.NUMERIC, Collections.singletonList(badNumeric));
    PGException numericException =
        assertThrows(
            PGException.class, () -> ArrayParser.binaryArrayToList(badNumericArray, false));
    assertEquals(SQLState.InvalidParameterValue, numericException.getSQLState());

    // Invalid JSONB version byte inside array
    byte[] badJsonbArray =
        createBinaryArrayPayload(
            Oid.JSONB, Collections.singletonList("\2{}".getBytes(StandardCharsets.UTF_8)));
    assertThrows(PGException.class, () -> ArrayParser.binaryArrayToList(badJsonbArray, false));

    // Out-of-range binary DATE (days > Integer.MAX_VALUE after adding PG_EPOCH_DAYS)
    byte[] outOfRangeDate = new byte[4];
    ByteConverter.int4(outOfRangeDate, 0, Integer.MAX_VALUE);
    byte[] outOfRangeDateArray =
        createBinaryArrayPayload(Oid.DATE, Collections.singletonList(outOfRangeDate));
    PGException dateException =
        assertThrows(
            PGException.class, () -> ArrayParser.binaryArrayToList(outOfRangeDateArray, false));
    assertEquals(SQLState.InvalidParameterValue, dateException.getSQLState());

    // Out-of-range binary TIMESTAMP
    byte[] outOfRangeTimestamp = new byte[8];
    ByteConverter.int8(outOfRangeTimestamp, 0, Long.MAX_VALUE);
    byte[] outOfRangeTimestampArray =
        createBinaryArrayPayload(Oid.TIMESTAMP, Collections.singletonList(outOfRangeTimestamp));
    PGException timestampException =
        assertThrows(
            PGException.class,
            () -> ArrayParser.binaryArrayToList(outOfRangeTimestampArray, false));
    assertEquals(SQLState.DatetimeFieldOverflow, timestampException.getSQLState());

    // Zero-length TEXT, VARCHAR, BYTEA, and JSONB elements
    assertEquals(
        ImmutableList.of(""),
        ArrayParser.binaryArrayToList(
            createBinaryArrayPayload(Oid.TEXT, Collections.singletonList(new byte[0])),
            Oid.TEXT,
            false));
    assertEquals(
        ImmutableList.of(""),
        ArrayParser.binaryArrayToList(
            createBinaryArrayPayload(Oid.VARCHAR, Collections.singletonList(new byte[0])),
            Oid.VARCHAR,
            false));
    assertEquals(
        ImmutableList.of(ByteArray.copyFrom(new byte[0])),
        ArrayParser.binaryArrayToList(
            createBinaryArrayPayload(Oid.BYTEA, Collections.singletonList(new byte[0])),
            Oid.BYTEA,
            false));
    assertEquals(
        ImmutableList.of(""),
        ArrayParser.binaryArrayToList(
            createBinaryArrayPayload(Oid.JSONB, Collections.singletonList(new byte[0])),
            Oid.JSONB,
            false));
  }

  @Test
  public void testBind_RejectsMismatchedBinaryArrayElementOid() throws IOException {
    byte[] textPayload =
        createBinaryArrayPayload(
            Oid.TEXT, Collections.singletonList("not-a-long".getBytes(StandardCharsets.UTF_8)));
    PGException exception =
        assertThrows(
            PGException.class,
            () ->
                ArrayParser.bind(
                    ImmutableMap.builder(),
                    "p1",
                    textPayload,
                    Oid.INT8_ARRAY,
                    FormatCode.BINARY,
                    mock(SessionState.class)));
    assertEquals(SQLState.InvalidParameterValue, exception.getSQLState());
  }

  @Test
  public void testBind_Int2Int4Int8AndOidBinaryArrays() throws IOException {
    byte[] int2Bytes = new byte[2];
    ByteConverter.int2(int2Bytes, 0, (short) 11);
    byte[] int2Payload = createBinaryArrayPayload(Oid.INT2, Arrays.asList(int2Bytes, null));
    ImmutableMap.Builder<String, Value> int2AsInt8Builder = ImmutableMap.builder();
    ArrayParser.bind(
        int2AsInt8Builder,
        "p1",
        int2Payload,
        Oid.INT8_ARRAY,
        FormatCode.BINARY,
        mock(SessionState.class));
    assertEquals(Value.int64Array(Arrays.asList(11L, null)), int2AsInt8Builder.build().get("p1"));

    ImmutableMap.Builder<String, Value> int2Builder = ImmutableMap.builder();
    ArrayParser.bind(
        int2Builder,
        "p1",
        int2Payload,
        Oid.INT2_ARRAY,
        FormatCode.BINARY,
        mock(SessionState.class));
    assertEquals(Value.int64Array(Arrays.asList(11L, null)), int2Builder.build().get("p1"));

    ImmutableMap.Builder<String, Value> nullInt2Builder = ImmutableMap.builder();
    ArrayParser.bind(
        nullInt2Builder, "p1", null, Oid.INT2_ARRAY, FormatCode.BINARY, mock(SessionState.class));
    assertEquals(Value.int64Array((long[]) null), nullInt2Builder.build().get("p1"));

    byte[] int4Bytes = new byte[4];
    ByteConverter.int4(int4Bytes, 0, 22);
    byte[] int4Payload = createBinaryArrayPayload(Oid.INT4, Arrays.asList(int4Bytes, null));
    ImmutableMap.Builder<String, Value> int4AsInt8Builder = ImmutableMap.builder();
    ArrayParser.bind(
        int4AsInt8Builder,
        "p1",
        int4Payload,
        Oid.INT8_ARRAY,
        FormatCode.BINARY,
        mock(SessionState.class));
    assertEquals(Value.int64Array(Arrays.asList(22L, null)), int4AsInt8Builder.build().get("p1"));

    ImmutableMap.Builder<String, Value> int4Builder = ImmutableMap.builder();
    ArrayParser.bind(
        int4Builder,
        "p1",
        int4Payload,
        Oid.INT4_ARRAY,
        FormatCode.BINARY,
        mock(SessionState.class));
    assertEquals(Value.int64Array(Arrays.asList(22L, null)), int4Builder.build().get("p1"));

    ArrayParser parser =
        new ArrayParser(
            int4Payload, FormatCode.BINARY, mock(SessionState.class), Type.int64(), Oid.INT8);
    assertEquals(Arrays.asList(22L, null), parser.getItem());
    assertEquals("{22,NULL}", parser.stringParse());

    byte[] oidPayload =
        createBinaryArrayPayload(Oid.OID, Arrays.asList(new LongParser(33L).binaryParse(), null));
    ImmutableMap.Builder<String, Value> oidBuilder = ImmutableMap.builder();
    ArrayParser.bind(
        oidBuilder, "p1", oidPayload, Oid.OID_ARRAY, FormatCode.BINARY, mock(SessionState.class));
    assertEquals(Value.pgOidArray(Arrays.asList(33L, null)), oidBuilder.build().get("p1"));
  }

  @Test
  public void testBinaryArrayToList_AllSupportedScalarTypes() throws IOException {
    assertEquals(
        Arrays.asList(true, null, false),
        ArrayParser.binaryArrayToList(
            createBinaryArrayPayload(Oid.BOOL, Arrays.asList(new byte[] {1}, null, new byte[] {0})),
            Oid.BOOL,
            false));
    assertEquals(
        Arrays.asList(true, null, false),
        ArrayParser.binaryArrayToList(
            createBinaryArrayPayload(Oid.BIT, Arrays.asList(new byte[] {1}, null, new byte[] {0})),
            Oid.BIT,
            false));

    byte[] int2One = new byte[2];
    ByteConverter.int2(int2One, 0, (short) 12);
    byte[] int2Two = new byte[2];
    ByteConverter.int2(int2Two, 0, (short) -34);
    assertEquals(
        Arrays.asList((short) 12, null, (short) -34),
        ArrayParser.binaryArrayToList(
            createBinaryArrayPayload(Oid.INT2, Arrays.asList(int2One, null, int2Two)),
            Oid.INT2,
            false));

    byte[] int4One = new byte[4];
    ByteConverter.int4(int4One, 0, 123);
    byte[] int4Two = new byte[4];
    ByteConverter.int4(int4Two, 0, -456);
    assertEquals(
        Arrays.asList(123, null, -456),
        ArrayParser.binaryArrayToList(
            createBinaryArrayPayload(Oid.INT4, Arrays.asList(int4One, null, int4Two)),
            Oid.INT4,
            false));

    assertEquals(
        Arrays.asList(10L, null, 20L),
        ArrayParser.binaryArrayToList(
            createBinaryArrayPayload(
                Oid.OID,
                Arrays.asList(
                    new LongParser(10L).binaryParse(), null, new LongParser(20L).binaryParse())),
            Oid.OID,
            false));

    byte[] float4One = new byte[4];
    ByteConverter.float4(float4One, 0, 1.5f);
    byte[] float4Two = new byte[4];
    ByteConverter.float4(float4Two, 0, -2.5f);
    assertEquals(
        Arrays.asList(1.5f, null, -2.5f),
        ArrayParser.binaryArrayToList(
            createBinaryArrayPayload(Oid.FLOAT4, Arrays.asList(float4One, null, float4Two)),
            Oid.FLOAT4,
            false));

    byte[] float8One = new byte[8];
    ByteConverter.float8(float8One, 0, 3.25d);
    byte[] float8Two = new byte[8];
    ByteConverter.float8(float8Two, 0, -4.75d);
    assertEquals(
        Arrays.asList(3.25d, null, -4.75d),
        ArrayParser.binaryArrayToList(
            createBinaryArrayPayload(Oid.FLOAT8, Arrays.asList(float8One, null, float8Two)),
            Oid.FLOAT8,
            false));

    assertEquals(
        Arrays.asList("3.14", null, "6.626"),
        ArrayParser.binaryArrayToList(
            createBinaryArrayPayload(
                Oid.NUMERIC,
                Arrays.asList(
                    ByteConverter.numeric(new BigDecimal("3.14")),
                    null,
                    ByteConverter.numeric(new BigDecimal("6.626")))),
            Oid.NUMERIC,
            false));

    assertEquals(
        Arrays.asList("alpha", null, "beta"),
        ArrayParser.binaryArrayToList(
            createBinaryArrayPayload(
                Oid.VARCHAR,
                Arrays.asList(
                    "alpha".getBytes(StandardCharsets.UTF_8),
                    null,
                    "beta".getBytes(StandardCharsets.UTF_8))),
            Oid.VARCHAR,
            false));
    assertEquals(
        Arrays.asList("gamma", null, "delta"),
        ArrayParser.binaryArrayToList(
            createBinaryArrayPayload(
                Oid.TEXT,
                Arrays.asList(
                    "gamma".getBytes(StandardCharsets.UTF_8),
                    null,
                    "delta".getBytes(StandardCharsets.UTF_8))),
            Oid.TEXT,
            false));

    assertEquals(
        Arrays.asList("{\"a\":1}", null, "{\"b\":2}"),
        ArrayParser.binaryArrayToList(
            createBinaryArrayPayload(
                Oid.JSONB,
                Arrays.asList(
                    "\1{\"a\":1}".getBytes(StandardCharsets.UTF_8),
                    null,
                    "\1{\"b\":2}".getBytes(StandardCharsets.UTF_8))),
            Oid.JSONB,
            false));

    assertEquals(
        Arrays.asList(ByteArray.copyFrom("b1"), null, ByteArray.copyFrom("b2")),
        ArrayParser.binaryArrayToList(
            createBinaryArrayPayload(
                Oid.BYTEA,
                Arrays.asList(
                    "b1".getBytes(StandardCharsets.UTF_8),
                    null,
                    "b2".getBytes(StandardCharsets.UTF_8))),
            Oid.BYTEA,
            false));

    UUID uuid1 = UUID.fromString("1e4d8cd3-099d-4954-a5c1-85272713c3e9");
    UUID uuid2 = UUID.fromString("5fab5fcf-3c39-42cf-b41e-b40f1a9c3bdd");
    assertEquals(
        Arrays.asList(uuid1, null, uuid2),
        ArrayParser.binaryArrayToList(
            createBinaryArrayPayload(
                Oid.UUID,
                Arrays.asList(
                    UuidParser.binaryEncode(uuid1), null, UuidParser.binaryEncode(uuid2))),
            Oid.UUID,
            false));

    Date date1 = Date.parseDate("2023-02-13");
    Date date2 = Date.parseDate("2000-01-01");
    assertEquals(
        Arrays.asList(date1, null, date2),
        ArrayParser.binaryArrayToList(
            createBinaryArrayPayload(
                Oid.DATE,
                Arrays.asList(DateParser.convertToPG(date1), null, DateParser.convertToPG(date2))),
            Oid.DATE,
            false));

    Timestamp timestamp1 = Timestamp.parseTimestamp("2023-02-13T19:15:00.123456Z");
    Timestamp timestamp2 = Timestamp.parseTimestamp("2000-01-01T00:00:00Z");
    SessionState sessionState = mock(SessionState.class);
    assertEquals(
        Arrays.asList(timestamp1, null, timestamp2),
        ArrayParser.binaryArrayToList(
            createBinaryArrayPayload(
                Oid.TIMESTAMP,
                Arrays.asList(
                    new TimestampParser(timestamp1, sessionState).binaryParse(),
                    null,
                    new TimestampParser(timestamp2, sessionState).binaryParse())),
            Oid.TIMESTAMP,
            false));
    assertEquals(
        Arrays.asList(timestamp1, null, timestamp2),
        ArrayParser.binaryArrayToList(
            createBinaryArrayPayload(
                Oid.TIMESTAMPTZ,
                Arrays.asList(
                    new TimestampParser(timestamp1, sessionState).binaryParse(),
                    null,
                    new TimestampParser(timestamp2, sessionState).binaryParse())),
            Oid.TIMESTAMPTZ,
            false));

    Interval interval1 = IntervalParser.toInterval("1 year 2 months");
    Interval interval2 = IntervalParser.toInterval("01:00:00");
    assertEquals(
        Arrays.asList(interval1, null, interval2),
        ArrayParser.binaryArrayToList(
            createBinaryArrayPayload(
                Oid.INTERVAL,
                Arrays.asList(
                    new IntervalParser(interval1).binaryParse(),
                    null,
                    new IntervalParser(interval2).binaryParse())),
            Oid.INTERVAL,
            false));
  }

  private static byte[] createBinaryArrayPayload(int elementOid, List<byte[]> elements)
      throws IOException {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    DataOutputStream data = new DataOutputStream(bytes);
    data.writeInt(1); // dimensions = 1
    data.writeInt(elements.contains(null) ? 1 : 0); // null flag
    data.writeInt(elementOid);
    data.writeInt(elements.size());
    data.writeInt(1); // lower bound = 1
    for (byte[] element : elements) {
      if (element == null) {
        data.writeInt(-1);
      } else {
        data.writeInt(element.length);
        data.write(element);
      }
    }
    return bytes.toByteArray();
  }

  static ResultSet createArrayResultSet(Type arrayElementType, Value value) {
    ResultSet resultSet =
        ResultSets.forRows(
            Type.struct(StructField.of("col_array", Type.array(arrayElementType))),
            ImmutableList.of(Struct.newBuilder().set("col_array").to(value).build()));
    resultSet.next();
    return resultSet;
  }
}
