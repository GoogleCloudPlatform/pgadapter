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

package com.google.cloud.spanner.pgadapter.utils;

import static com.google.cloud.spanner.pgadapter.statements.CopyToStatement.COPY_BINARY_HEADER;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.cloud.ByteArray;
import com.google.cloud.Date;
import com.google.cloud.Timestamp;
import com.google.cloud.spanner.ErrorCode;
import com.google.cloud.spanner.Interval;
import com.google.cloud.spanner.SpannerException;
import com.google.cloud.spanner.Type;
import com.google.cloud.spanner.Value;
import com.google.cloud.spanner.pgadapter.error.PGException;
import com.google.cloud.spanner.pgadapter.error.SQLState;
import com.google.cloud.spanner.pgadapter.utils.BinaryCopyParser.BinaryField;
import com.google.cloud.spanner.pgadapter.utils.BinaryCopyParser.BinaryRecord;
import com.google.common.collect.ImmutableList;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.PipedInputStream;
import java.io.PipedOutputStream;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.Iterator;
import java.util.NoSuchElementException;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.postgresql.core.Oid;
import org.postgresql.util.ByteConverter;

@RunWith(JUnit4.class)
public class BinaryCopyParserTest {

  @Test
  public void testValidHeader() throws IOException {
    PipedOutputStream pipedOutputStream = new PipedOutputStream();
    BinaryCopyParser parser = new BinaryCopyParser(new PipedInputStream(pipedOutputStream, 256));

    DataOutputStream data = new DataOutputStream(pipedOutputStream);
    data.write(COPY_BINARY_HEADER);

    parser.verifyBinaryHeader();
  }

  @Test
  public void testInvalidHeader() throws IOException {
    PipedOutputStream pipedOutputStream = new PipedOutputStream();
    BinaryCopyParser parser = new BinaryCopyParser(new PipedInputStream(pipedOutputStream, 256));

    DataOutputStream data = new DataOutputStream(pipedOutputStream);
    data.write(new byte[11]);

    IOException ioException = assertThrows(IOException.class, parser::verifyBinaryHeader);
    assertTrue(ioException.getMessage().contains("Invalid COPY header encountered."));
  }

  @Test
  public void testGetIterator() throws IOException {
    PipedOutputStream pipedOutputStream = new PipedOutputStream();
    BinaryCopyParser parser = new BinaryCopyParser(new PipedInputStream(pipedOutputStream, 256));

    DataOutputStream data = new DataOutputStream(pipedOutputStream);
    data.write(COPY_BINARY_HEADER);
    data.writeInt(0); // flags
    data.writeInt(0); // header extensions length

    assertNotNull(parser.iterator());
  }

  @Test
  public void testGetIterator_MissingData() throws IOException {
    PipedOutputStream pipedOutputStream = new PipedOutputStream();
    BinaryCopyParser parser = new BinaryCopyParser(new PipedInputStream(pipedOutputStream, 256));

    DataOutputStream data = new DataOutputStream(pipedOutputStream);
    data.write(COPY_BINARY_HEADER);
    pipedOutputStream.close();

    assertThrows(SpannerException.class, parser::iterator);
  }

  @Test
  public void testGetIterator_HeaderExtension() throws IOException {
    try (PipedOutputStream pipedOutputStream = new PipedOutputStream();
        PipedInputStream pipedInputStream = new PipedInputStream(pipedOutputStream, 256);
        DataOutputStream data = new DataOutputStream(pipedOutputStream)) {
      BinaryCopyParser parser = new BinaryCopyParser(pipedInputStream);

      data.write(COPY_BINARY_HEADER);
      data.writeInt(0); // flags
      data.writeInt(16); // header extension length
      data.write(new byte[16]); // header extension bytes
      // Write a tuple with a single field.
      data.writeShort(1);
      data.writeInt(8);
      data.writeLong(42L);
      // Trailer.
      data.writeShort(-1);

      Iterator<CopyRecord> iterator = parser.iterator();
      assertTrue(iterator.hasNext());
      CopyRecord record = iterator.next();
      assertEquals(Value.int64(42L), record.getValue(Type.int64(), 0));
      assertFalse(iterator.hasNext());
    }
  }

  @Test
  public void testGetIterator_TruncatedHeaderExtension() throws IOException {
    try (PipedOutputStream pipedOutputStream = new PipedOutputStream();
        PipedInputStream pipedInputStream = new PipedInputStream(pipedOutputStream, 256);
        DataOutputStream data = new DataOutputStream(pipedOutputStream)) {
      BinaryCopyParser parser = new BinaryCopyParser(pipedInputStream);

      data.write(COPY_BINARY_HEADER);
      data.writeInt(0); // flags
      data.writeInt(100); // header extension length
      data.write(new byte[10]); // fewer bytes than declared
      pipedOutputStream.close();

      SpannerException exception = assertThrows(SpannerException.class, parser::iterator);
      assertEquals(ErrorCode.INTERNAL, exception.getErrorCode());
      assertTrue(exception.getCause() instanceof EOFException);
    }
  }

  @Test
  public void testGetIterator_LargeTruncatedHeaderExtension() throws IOException {
    try (PipedOutputStream pipedOutputStream = new PipedOutputStream();
        PipedInputStream pipedInputStream = new PipedInputStream(pipedOutputStream, 256);
        DataOutputStream data = new DataOutputStream(pipedOutputStream)) {
      BinaryCopyParser parser = new BinaryCopyParser(pipedInputStream);

      data.write(COPY_BINARY_HEADER);
      data.writeInt(0); // flags
      data.writeInt(Integer.MAX_VALUE); // huge header extension length
      pipedOutputStream.close();

      SpannerException exception = assertThrows(SpannerException.class, parser::iterator);
      assertEquals(ErrorCode.INTERNAL, exception.getErrorCode());
      assertTrue(exception.getCause() instanceof EOFException);
    }
  }

  @Test
  public void testGetIterator_NegativeHeaderExtensionLength() throws IOException {
    for (int invalidLength : new int[] {-1, Integer.MIN_VALUE}) {
      try (PipedOutputStream pipedOutputStream = new PipedOutputStream();
          PipedInputStream pipedInputStream = new PipedInputStream(pipedOutputStream, 256);
          DataOutputStream data = new DataOutputStream(pipedOutputStream)) {
        BinaryCopyParser parser = new BinaryCopyParser(pipedInputStream);
        data.write(COPY_BINARY_HEADER);
        data.writeInt(0); // flags
        data.writeInt(invalidLength); // negative header extension length
        pipedOutputStream.close();

        SpannerException exception = assertThrows(SpannerException.class, parser::iterator);
        assertEquals(ErrorCode.FAILED_PRECONDITION, exception.getErrorCode());
        assertEquals(
            "FAILED_PRECONDITION: Invalid header extension length: " + invalidLength,
            exception.getMessage());
      }
    }
  }

  @Test
  public void testIteratorHasNext_Trailer() throws IOException {
    PipedOutputStream pipedOutputStream = new PipedOutputStream();
    BinaryCopyParser parser = new BinaryCopyParser(new PipedInputStream(pipedOutputStream, 256));

    DataOutputStream data = new DataOutputStream(pipedOutputStream);
    data.write(COPY_BINARY_HEADER);
    data.writeInt(0);
    data.writeInt(0);

    // Write trailer.
    data.writeShort(-1);

    Iterator<CopyRecord> iterator = parser.iterator();
    assertFalse(iterator.hasNext());
  }

  @Test
  public void testIteratorHasNext() throws IOException {
    PipedOutputStream pipedOutputStream = new PipedOutputStream();
    BinaryCopyParser parser = new BinaryCopyParser(new PipedInputStream(pipedOutputStream, 256));

    DataOutputStream data = new DataOutputStream(pipedOutputStream);
    data.write(COPY_BINARY_HEADER);
    data.writeInt(0);
    data.writeInt(0);

    // Write a tuple.
    data.writeShort(2);
    data.writeInt(10);
    data.write(new byte[10]);
    data.writeInt(4);
    data.writeInt(100);
    // Then write the trailer.
    data.writeShort(-1);

    Iterator<CopyRecord> iterator = parser.iterator();
    assertTrue(iterator.hasNext());
    iterator.next();
    assertFalse(iterator.hasNext());
  }

  @Test
  public void testIteratorHasNext_InvalidFieldCount() throws IOException {
    PipedOutputStream pipedOutputStream = new PipedOutputStream();
    BinaryCopyParser parser = new BinaryCopyParser(new PipedInputStream(pipedOutputStream, 256));

    DataOutputStream data = new DataOutputStream(pipedOutputStream);
    data.write(COPY_BINARY_HEADER);
    data.writeInt(0);
    data.writeInt(0);

    // Write an invalid field count.
    data.writeShort(-2);

    Iterator<CopyRecord> iterator = parser.iterator();
    SpannerException spannerException = assertThrows(SpannerException.class, iterator::hasNext);
    assertEquals(ErrorCode.FAILED_PRECONDITION, spannerException.getErrorCode());
    assertEquals(
        "FAILED_PRECONDITION: Invalid field count encountered: -2", spannerException.getMessage());
  }

  @Test
  public void testIteratorHasNext_DifferentFieldCounts() throws IOException {
    PipedOutputStream pipedOutputStream = new PipedOutputStream();
    BinaryCopyParser parser = new BinaryCopyParser(new PipedInputStream(pipedOutputStream, 256));

    DataOutputStream data = new DataOutputStream(pipedOutputStream);
    data.write(COPY_BINARY_HEADER);
    data.writeInt(0);
    data.writeInt(0);

    // Write two tuples with two different field counts.
    data.writeShort(1);
    data.writeInt(5);
    data.write(new byte[5]);
    data.writeShort(2);

    Iterator<CopyRecord> iterator = parser.iterator();
    assertTrue(iterator.hasNext());
    assertNotNull(iterator.next());
    SpannerException spannerException = assertThrows(SpannerException.class, iterator::hasNext);
    assertEquals(ErrorCode.FAILED_PRECONDITION, spannerException.getErrorCode());
    assertEquals(
        "FAILED_PRECONDITION: Invalid field count encountered: 2, expected 1",
        spannerException.getMessage());
  }

  @Test
  public void testIteratorHasNext_EndOfFile() throws IOException {
    PipedOutputStream pipedOutputStream = new PipedOutputStream();
    BinaryCopyParser parser = new BinaryCopyParser(new PipedInputStream(pipedOutputStream, 256));

    DataOutputStream data = new DataOutputStream(pipedOutputStream);
    data.write(COPY_BINARY_HEADER);
    data.writeInt(0);
    data.writeInt(0);

    // Closing the underlying output stream causes an EOFException. This is handled internally and
    // considered an indication that there are no more rows.
    pipedOutputStream.close();

    Iterator<CopyRecord> iterator = parser.iterator();
    assertFalse(iterator.hasNext());
  }

  @Test
  public void testIteratorNext_WithNoMoreElements() throws IOException {
    PipedOutputStream pipedOutputStream = new PipedOutputStream();
    BinaryCopyParser parser = new BinaryCopyParser(new PipedInputStream(pipedOutputStream, 256));

    DataOutputStream data = new DataOutputStream(pipedOutputStream);
    data.write(COPY_BINARY_HEADER);
    data.writeInt(0);
    data.writeInt(0);

    // Write the trailer indicator to indicate that there are no more rows.
    data.writeShort(-1);

    Iterator<CopyRecord> iterator = parser.iterator();
    assertFalse(iterator.hasNext());
    assertThrows(NoSuchElementException.class, iterator::next);
  }

  @Test
  public void testIteratorNext_NullField() throws IOException {
    PipedOutputStream pipedOutputStream = new PipedOutputStream();
    BinaryCopyParser parser = new BinaryCopyParser(new PipedInputStream(pipedOutputStream, 256));

    DataOutputStream data = new DataOutputStream(pipedOutputStream);
    data.write(COPY_BINARY_HEADER);
    data.writeInt(0);
    data.writeInt(0);

    // Write a tuple with a single null field.
    data.writeShort(1);
    data.writeInt(-1);

    // Trailer.
    data.writeShort(-1);

    Iterator<CopyRecord> iterator = parser.iterator();
    assertTrue(iterator.hasNext());
    CopyRecord record = iterator.next();
    assertTrue(record.getValue(Type.int64(), 0).isNull());
    assertFalse(iterator.hasNext());
  }

  @Test
  public void testIteratorNext_GetValue() throws IOException {
    PipedOutputStream pipedOutputStream = new PipedOutputStream();
    BinaryCopyParser parser = new BinaryCopyParser(new PipedInputStream(pipedOutputStream, 256));

    DataOutputStream data = new DataOutputStream(pipedOutputStream);
    data.write(COPY_BINARY_HEADER);
    data.writeInt(0);
    data.writeInt(0);

    // Write a tuple with a single field.
    data.writeShort(1);
    data.writeInt(8);
    data.writeLong(100L);

    // Trailer.
    data.writeShort(-1);

    Iterator<CopyRecord> iterator = parser.iterator();
    assertTrue(iterator.hasNext());
    CopyRecord record = iterator.next();
    assertEquals(Value.int64(100L), record.getValue(Type.int64(), 0));
    assertFalse(iterator.hasNext());
  }

  @Test
  public void testIteratorNext_NegativeFieldLength() throws IOException {
    PipedOutputStream pipedOutputStream = new PipedOutputStream();
    BinaryCopyParser parser = new BinaryCopyParser(new PipedInputStream(pipedOutputStream, 256));

    DataOutputStream data = new DataOutputStream(pipedOutputStream);
    data.write(COPY_BINARY_HEADER);
    data.writeInt(0);
    data.writeInt(0);

    // Write a tuple with a single field with an invalid length.
    data.writeShort(1);
    data.writeInt(-2);

    Iterator<CopyRecord> iterator = parser.iterator();
    assertTrue(iterator.hasNext());
    assertThrows(SpannerException.class, iterator::next);
  }

  @Test
  public void testIteratorNext_EndOfFile() throws IOException {
    PipedOutputStream pipedOutputStream = new PipedOutputStream();
    BinaryCopyParser parser = new BinaryCopyParser(new PipedInputStream(pipedOutputStream, 256));

    DataOutputStream data = new DataOutputStream(pipedOutputStream);
    data.write(COPY_BINARY_HEADER);
    data.writeInt(0);
    data.writeInt(0);

    // Write a tuple with a single field with an invalid length.
    data.writeShort(1);
    data.writeInt(10);
    pipedOutputStream.close();

    Iterator<CopyRecord> iterator = parser.iterator();
    assertTrue(iterator.hasNext());
    assertThrows(SpannerException.class, iterator::next);
  }

  @Test
  public void testIteratorNext_WithOid() throws IOException {
    PipedOutputStream pipedOutputStream = new PipedOutputStream();
    BinaryCopyParser parser = new BinaryCopyParser(new PipedInputStream(pipedOutputStream, 256));

    DataOutputStream data = new DataOutputStream(pipedOutputStream);
    data.write(COPY_BINARY_HEADER);
    data.writeInt(1 << 16);
    data.writeInt(0);

    // Write a tuple with two normal fields and an oid field.
    data.writeShort(2);
    data.writeInt(4);
    data.writeInt(100); // oid
    data.writeInt(8);
    data.writeLong(100L);
    data.writeInt(4);
    data.write("test".getBytes(StandardCharsets.UTF_8));

    // Trailer.
    data.writeShort(-1);

    Iterator<CopyRecord> iterator = parser.iterator();
    assertTrue(iterator.hasNext());
    CopyRecord record = iterator.next();
    assertEquals(Value.int64(100L), record.getValue(Type.int64(), 0));
    assertEquals(Value.string("test"), record.getValue(Type.string(), 1));
    assertFalse(iterator.hasNext());
  }

  @Test
  public void testIteratorNext_InvalidOidLength() throws IOException {
    PipedOutputStream pipedOutputStream = new PipedOutputStream();
    BinaryCopyParser parser = new BinaryCopyParser(new PipedInputStream(pipedOutputStream, 256));

    DataOutputStream data = new DataOutputStream(pipedOutputStream);
    data.write(COPY_BINARY_HEADER);
    data.writeInt(1 << 16);
    data.writeInt(0);

    // Write a tuple with two normal fields and an oid field.
    data.writeShort(2);
    data.writeInt(8); // Invalid length for an oid

    Iterator<CopyRecord> iterator = parser.iterator();
    assertTrue(iterator.hasNext());
    SpannerException spannerException = assertThrows(SpannerException.class, iterator::next);
    assertEquals(ErrorCode.FAILED_PRECONDITION, spannerException.getErrorCode());
    assertEquals("FAILED_PRECONDITION: Invalid length for OID: 8", spannerException.getMessage());
  }

  @Test
  public void testBinaryRecord() {
    BinaryRecord record = new BinaryRecord(new BinaryField[1]);
    assertFalse(record.hasColumnNames());
    assertThrows(
        UnsupportedOperationException.class, () -> record.getValue(Type.string(), "column_name"));
    assertThrows(IllegalArgumentException.class, () -> record.getValue(Type.string(), 10));
    assertThrows(SpannerException.class, () -> record.getValue(Type.numeric(), 0));
  }

  @Test
  public void testIsNull() throws IOException {
    PipedOutputStream pipedOutputStream = new PipedOutputStream();
    BinaryCopyParser parser = new BinaryCopyParser(new PipedInputStream(pipedOutputStream, 256));

    DataOutputStream data = new DataOutputStream(pipedOutputStream);
    data.write(COPY_BINARY_HEADER);
    data.writeInt(0);
    data.writeInt(0);

    // Write a tuple with two non-null fields.
    data.writeShort(2);
    data.writeInt(8);
    data.writeLong(1L);
    data.writeInt(8);
    data.writeLong(2L);

    // Write a tuple with one non-null and one null field.
    data.writeShort(2);
    data.writeInt(8);
    data.writeLong(1L);
    data.writeInt(-1);

    // Write a tuple with one null and one non-null field.
    data.writeShort(2);
    data.writeInt(-1);
    data.writeInt(8);
    data.writeLong(2L);

    // Write a tuple with two non-null fields.
    data.writeShort(2);
    data.writeInt(-1);
    data.writeInt(-1);

    // Trailer.
    data.writeShort(-1);

    Iterator<CopyRecord> iterator = parser.iterator();
    assertTrue(iterator.hasNext());
    CopyRecord record1 = iterator.next();
    assertFalse(record1.isNull(0));
    assertFalse(record1.isNull(1));
    assertThrows(IllegalArgumentException.class, () -> record1.isNull(-1));
    assertThrows(IllegalArgumentException.class, () -> record1.isNull(2));

    assertTrue(iterator.hasNext());
    CopyRecord record2 = iterator.next();
    assertFalse(record2.isNull(0));
    assertTrue(record2.isNull(1));

    assertTrue(iterator.hasNext());
    CopyRecord record3 = iterator.next();
    assertTrue(record3.isNull(0));
    assertFalse(record3.isNull(1));

    assertTrue(iterator.hasNext());
    CopyRecord record4 = iterator.next();
    assertTrue(record4.isNull(0));
    assertTrue(record4.isNull(1));

    assertFalse(iterator.hasNext());
  }

  @Test
  public void testIteratorNext_FieldLengthExceedsDefaultMax() throws IOException {
    for (int invalidLength :
        new int[] {BinaryCopyParser.DEFAULT_MAX_FIELD_LENGTH + 1, 0x7ffffff0, Integer.MAX_VALUE}) {
      try (PipedOutputStream pipedOutputStream = new PipedOutputStream();
          PipedInputStream pipedInputStream = new PipedInputStream(pipedOutputStream, 256);
          DataOutputStream dataOutputStream = new DataOutputStream(pipedOutputStream)) {
        BinaryCopyParser parser = new BinaryCopyParser(pipedInputStream);
        dataOutputStream.write(COPY_BINARY_HEADER);
        dataOutputStream.writeInt(0);
        dataOutputStream.writeInt(0);
        dataOutputStream.writeShort(1);
        dataOutputStream.writeInt(invalidLength);
        dataOutputStream.flush();

        Iterator<CopyRecord> iterator = parser.iterator();
        assertTrue(iterator.hasNext());
        SpannerException spannerException = assertThrows(SpannerException.class, iterator::next);
        assertEquals(ErrorCode.FAILED_PRECONDITION, spannerException.getErrorCode());
        assertTrue(
            spannerException
                .getMessage()
                .contains(
                    String.format(
                        "Field length %d exceeds maximum allowed length of %d bytes",
                        invalidLength, BinaryCopyParser.DEFAULT_MAX_FIELD_LENGTH)));
      }
    }
  }

  @Test
  public void testIteratorNext_FieldLengthCustomMaxBoundary() throws IOException {
    byte[] exactPayload = new byte[16];
    for (int i = 0; i < exactPayload.length; i++) {
      exactPayload[i] = (byte) i;
    }

    try (PipedOutputStream pipedOutputStream = new PipedOutputStream();
        PipedInputStream pipedInputStream = new PipedInputStream(pipedOutputStream, 256);
        DataOutputStream dataOutputStream = new DataOutputStream(pipedOutputStream)) {
      BinaryCopyParser parser = new BinaryCopyParser(pipedInputStream, 16);
      dataOutputStream.write(COPY_BINARY_HEADER);
      dataOutputStream.writeInt(0);
      dataOutputStream.writeInt(0);

      // Row 1: exact max length (16) should succeed.
      dataOutputStream.writeShort(1);
      dataOutputStream.writeInt(16);
      dataOutputStream.write(exactPayload);

      // Row 2: length 17 exceeds custom max (16) and must be rejected immediately.
      dataOutputStream.writeShort(1);
      dataOutputStream.writeInt(17);
      dataOutputStream.flush();

      Iterator<CopyRecord> iterator = parser.iterator();
      assertTrue(iterator.hasNext());
      CopyRecord record = iterator.next();
      assertArrayEquals(exactPayload, record.getValue(Type.bytes(), 0).getBytes().toByteArray());

      assertTrue(iterator.hasNext());
      SpannerException spannerException = assertThrows(SpannerException.class, iterator::next);
      assertEquals(ErrorCode.FAILED_PRECONDITION, spannerException.getErrorCode());
    }
  }

  @Test
  public void testConstructor_NegativeAndZeroMaxFieldLength() throws IOException {
    try (PipedInputStream pipedInputStream = new PipedInputStream()) {
      assertThrows(
          IllegalArgumentException.class, () -> new BinaryCopyParser(pipedInputStream, -1));
    }

    try (PipedOutputStream pipedOutputStream = new PipedOutputStream();
        PipedInputStream pipedInputStream = new PipedInputStream(pipedOutputStream, 256);
        DataOutputStream dataOutputStream = new DataOutputStream(pipedOutputStream)) {
      BinaryCopyParser parser = new BinaryCopyParser(pipedInputStream, 0);
      dataOutputStream.write(COPY_BINARY_HEADER);
      dataOutputStream.writeInt(0);
      dataOutputStream.writeInt(0);
      dataOutputStream.writeShort(1);
      dataOutputStream.writeInt(0);
      dataOutputStream.writeShort(1);
      dataOutputStream.writeInt(1);
      dataOutputStream.flush();

      Iterator<CopyRecord> iterator = parser.iterator();
      assertTrue(iterator.hasNext());
      assertEquals(
          Value.bytes(ByteArray.copyFrom(new byte[0])), iterator.next().getValue(Type.bytes(), 0));

      assertTrue(iterator.hasNext());
      SpannerException spannerException = assertThrows(SpannerException.class, iterator::next);
      assertEquals(ErrorCode.FAILED_PRECONDITION, spannerException.getErrorCode());
    }
  }

  @Test
  public void testIteratorNext_LargeFieldReadInChunks() throws IOException {
    int payloadLength = BinaryCopyParser.MAX_READ_CHUNK_SIZE * 2 + 123;
    byte[] expectedPayload = new byte[payloadLength];
    for (int i = 0; i < payloadLength; i++) {
      expectedPayload[i] = (byte) (i * 31);
    }

    try (PipedOutputStream pipedOutputStream = new PipedOutputStream();
        PipedInputStream pipedInputStream =
            new PipedInputStream(pipedOutputStream, payloadLength + 256);
        DataOutputStream dataOutputStream = new DataOutputStream(pipedOutputStream)) {
      BinaryCopyParser parser = new BinaryCopyParser(pipedInputStream);
      dataOutputStream.write(COPY_BINARY_HEADER);
      dataOutputStream.writeInt(0);
      dataOutputStream.writeInt(0);
      dataOutputStream.writeShort(1);
      dataOutputStream.writeInt(payloadLength);
      dataOutputStream.write(expectedPayload);
      dataOutputStream.writeShort(-1);
      dataOutputStream.flush();

      Iterator<CopyRecord> iterator = parser.iterator();
      assertTrue(iterator.hasNext());
      CopyRecord record = iterator.next();
      assertEquals(
          Value.bytes(ByteArray.copyFrom(expectedPayload)), record.getValue(Type.bytes(), 0));
      assertFalse(iterator.hasNext());
    }
  }

  @Test
  public void testIteratorNext_TruncatedLargeFieldDoesNotAllocateFullLength() throws IOException {
    try (PipedOutputStream pipedOutputStream = new PipedOutputStream();
        PipedInputStream pipedInputStream = new PipedInputStream(pipedOutputStream, 256);
        DataOutputStream dataOutputStream = new DataOutputStream(pipedOutputStream)) {
      BinaryCopyParser parser = new BinaryCopyParser(pipedInputStream);
      dataOutputStream.write(COPY_BINARY_HEADER);
      dataOutputStream.writeInt(0);
      dataOutputStream.writeInt(0);
      dataOutputStream.writeShort(1);
      // Claim the maximum allowed field length, but send only 10 bytes before closing the stream.
      dataOutputStream.writeInt(BinaryCopyParser.DEFAULT_MAX_FIELD_LENGTH);
      dataOutputStream.write(new byte[10]);
      dataOutputStream.close();

      Iterator<CopyRecord> iterator = parser.iterator();
      assertTrue(iterator.hasNext());
      SpannerException spannerException = assertThrows(SpannerException.class, iterator::next);
      assertEquals(ErrorCode.INTERNAL, spannerException.getErrorCode());
      assertTrue(spannerException.getCause() instanceof EOFException);
    }
  }

  @Test
  public void testIteratorNext_ZeroLengthField() throws IOException {
    try (PipedOutputStream pipedOutputStream = new PipedOutputStream();
        PipedInputStream pipedInputStream = new PipedInputStream(pipedOutputStream, 256);
        DataOutputStream dataOutputStream = new DataOutputStream(pipedOutputStream)) {
      BinaryCopyParser parser = new BinaryCopyParser(pipedInputStream);
      dataOutputStream.write(COPY_BINARY_HEADER);
      dataOutputStream.writeInt(0);
      dataOutputStream.writeInt(0);
      dataOutputStream.writeShort(1);
      dataOutputStream.writeInt(0);
      dataOutputStream.writeShort(-1);
      dataOutputStream.flush();

      Iterator<CopyRecord> iterator = parser.iterator();
      assertTrue(iterator.hasNext());
      CopyRecord record = iterator.next();
      assertEquals(Value.bytes(ByteArray.copyFrom(new byte[0])), record.getValue(Type.bytes(), 0));
      assertFalse(iterator.hasNext());
    }
  }

  @Test
  public void testIteratorNext_ArrayInt2AndInt4ConvertedAndInvalidOidsRejected()
      throws IOException {
    // 1. Valid INT2 array copied into INT64[] column should convert elements to Long.
    ByteArrayOutputStream validInt2Array = new ByteArrayOutputStream();
    DataOutputStream validInt2ArrayOutputStream = new DataOutputStream(validInt2Array);
    validInt2ArrayOutputStream.writeInt(1); // dimensions = 1
    validInt2ArrayOutputStream.writeInt(0); // null flag
    validInt2ArrayOutputStream.writeInt(Oid.INT2); // element OID
    validInt2ArrayOutputStream.writeInt(2); // size = 2
    validInt2ArrayOutputStream.writeInt(1); // lower bound = 1
    validInt2ArrayOutputStream.writeInt(2);
    validInt2ArrayOutputStream.writeShort(1);
    validInt2ArrayOutputStream.writeInt(2);
    validInt2ArrayOutputStream.writeShort(2);
    byte[] validInt2ArrayBytes = validInt2Array.toByteArray();

    // 2. Valid INT4 array copied into INT64[] column should convert elements to Long.
    ByteArrayOutputStream validInt4Array = new ByteArrayOutputStream();
    DataOutputStream validInt4ArrayOutputStream = new DataOutputStream(validInt4Array);
    validInt4ArrayOutputStream.writeInt(1); // dimensions = 1
    validInt4ArrayOutputStream.writeInt(0); // null flag
    validInt4ArrayOutputStream.writeInt(Oid.INT4); // element OID
    validInt4ArrayOutputStream.writeInt(2); // size = 2
    validInt4ArrayOutputStream.writeInt(1); // lower bound = 1
    validInt4ArrayOutputStream.writeInt(4);
    validInt4ArrayOutputStream.writeInt(10);
    validInt4ArrayOutputStream.writeInt(4);
    validInt4ArrayOutputStream.writeInt(20);
    byte[] validInt4ArrayBytes = validInt4Array.toByteArray();

    // 3. Nested array OID inside array payload.
    byte[] nestedArrayBytes = new byte[24 + 12];
    ByteConverter.int4(nestedArrayBytes, 0, 1);
    ByteConverter.int4(nestedArrayBytes, 4, 0);
    ByteConverter.int4(nestedArrayBytes, 8, Oid.INT8_ARRAY);
    ByteConverter.int4(nestedArrayBytes, 12, 1);
    ByteConverter.int4(nestedArrayBytes, 16, 1);
    ByteConverter.int4(nestedArrayBytes, 20, 12);
    ByteConverter.int4(nestedArrayBytes, 24, 0);
    ByteConverter.int4(nestedArrayBytes, 28, 0);
    ByteConverter.int4(nestedArrayBytes, 32, Oid.INT8);

    // 4. Mismatched scalar OID (TEXT for INT64[] column).
    ByteArrayOutputStream textArray = new ByteArrayOutputStream();
    DataOutputStream textArrayOutputStream = new DataOutputStream(textArray);
    textArrayOutputStream.writeInt(1);
    textArrayOutputStream.writeInt(0);
    textArrayOutputStream.writeInt(Oid.TEXT);
    textArrayOutputStream.writeInt(1);
    textArrayOutputStream.writeInt(1);
    textArrayOutputStream.writeInt(3);
    textArrayOutputStream.write("abc".getBytes(StandardCharsets.UTF_8));
    byte[] textArrayBytes = textArray.toByteArray();

    try (PipedOutputStream pipedOutputStream = new PipedOutputStream();
        PipedInputStream pipedInputStream = new PipedInputStream(pipedOutputStream, 1024);
        DataOutputStream dataOutputStream = new DataOutputStream(pipedOutputStream)) {
      BinaryCopyParser parser = new BinaryCopyParser(pipedInputStream);
      dataOutputStream.write(COPY_BINARY_HEADER);
      dataOutputStream.writeInt(0);
      dataOutputStream.writeInt(0);

      dataOutputStream.writeShort(1);
      dataOutputStream.writeInt(validInt2ArrayBytes.length);
      dataOutputStream.write(validInt2ArrayBytes);

      dataOutputStream.writeShort(1);
      dataOutputStream.writeInt(validInt4ArrayBytes.length);
      dataOutputStream.write(validInt4ArrayBytes);

      dataOutputStream.writeShort(1);
      dataOutputStream.writeInt(nestedArrayBytes.length);
      dataOutputStream.write(nestedArrayBytes);

      dataOutputStream.writeShort(1);
      dataOutputStream.writeInt(textArrayBytes.length);
      dataOutputStream.write(textArrayBytes);

      dataOutputStream.writeShort(-1);
      dataOutputStream.flush();

      Iterator<CopyRecord> iterator = parser.iterator();
      assertTrue(iterator.hasNext());
      assertEquals(
          Value.int64Array(ImmutableList.of(1L, 2L)),
          iterator.next().getValue(Type.array(Type.int64()), 0));

      assertTrue(iterator.hasNext());
      assertEquals(
          Value.int64Array(ImmutableList.of(10L, 20L)),
          iterator.next().getValue(Type.array(Type.int64()), 0));

      assertTrue(iterator.hasNext());
      CopyRecord nestedRecord = iterator.next();
      PGException nestedException =
          assertThrows(PGException.class, () -> nestedRecord.getValue(Type.array(Type.int64()), 0));
      assertEquals(SQLState.InvalidParameterValue, nestedException.getSQLState());

      assertTrue(iterator.hasNext());
      CopyRecord mismatchRecord = iterator.next();
      PGException mismatchException =
          assertThrows(
              PGException.class, () -> mismatchRecord.getValue(Type.array(Type.int64()), 0));
      assertEquals(SQLState.InvalidParameterValue, mismatchException.getSQLState());

      assertFalse(iterator.hasNext());
    }
  }

  @Test
  public void testIteratorNext_AllSupportedArrayTypes() throws IOException {
    byte[] stringArray = binaryArrayField(Oid.VARCHAR, "hello".getBytes(StandardCharsets.UTF_8));
    byte[] jsonbArray = binaryArrayField(Oid.JSONB, "\1{\"a\":1}".getBytes(StandardCharsets.UTF_8));
    byte[] boolArray = binaryArrayField(Oid.BOOL, new byte[] {1});
    byte[] int64Array = binaryArrayField(Oid.INT8, new byte[] {0, 0, 0, 0, 0, 0, 0, 42});
    byte[] float32Bytes = new byte[4];
    ByteConverter.float4(float32Bytes, 0, 1.5f);
    byte[] float32Array = binaryArrayField(Oid.FLOAT4, float32Bytes);
    byte[] float64Bytes = new byte[8];
    ByteConverter.float8(float64Bytes, 0, 2.5d);
    byte[] float64Array = binaryArrayField(Oid.FLOAT8, float64Bytes);
    byte[] numericArray =
        binaryArrayField(Oid.NUMERIC, ByteConverter.numeric(new BigDecimal("3.14")));
    byte[] bytesArray = binaryArrayField(Oid.BYTEA, "raw".getBytes(StandardCharsets.UTF_8));
    byte[] dateArray = binaryArrayField(Oid.DATE, new byte[4]); // 0 days since 2000-01-01
    byte[] timestampArray =
        binaryArrayField(Oid.TIMESTAMPTZ, new byte[8]); // 0 micros since 2000-01-01
    ByteArrayOutputStream intervalBytes = new ByteArrayOutputStream();
    DataOutputStream intervalOutputStream = new DataOutputStream(intervalBytes);
    intervalOutputStream.writeLong(0L);
    intervalOutputStream.writeInt(1);
    intervalOutputStream.writeInt(2);
    byte[] intervalArray = binaryArrayField(Oid.INTERVAL, intervalBytes.toByteArray());

    byte[][] fields =
        new byte[][] {
          stringArray,
          jsonbArray,
          boolArray,
          int64Array,
          float32Array,
          float64Array,
          numericArray,
          bytesArray,
          dateArray,
          timestampArray,
          intervalArray,
        };

    try (PipedOutputStream pipedOutputStream = new PipedOutputStream();
        PipedInputStream pipedInputStream = new PipedInputStream(pipedOutputStream, 2048);
        DataOutputStream dataOutputStream = new DataOutputStream(pipedOutputStream)) {
      BinaryCopyParser parser = new BinaryCopyParser(pipedInputStream);
      dataOutputStream.write(COPY_BINARY_HEADER);
      dataOutputStream.writeInt(0);
      dataOutputStream.writeInt(0);
      dataOutputStream.writeShort(fields.length);
      for (byte[] field : fields) {
        dataOutputStream.writeInt(field.length);
        dataOutputStream.write(field);
      }
      dataOutputStream.writeShort(-1);
      dataOutputStream.flush();

      Iterator<CopyRecord> iterator = parser.iterator();
      assertTrue(iterator.hasNext());
      CopyRecord record = iterator.next();
      assertEquals(
          Value.stringArray(ImmutableList.of("hello")),
          record.getValue(Type.array(Type.string()), 0));
      assertEquals(
          Value.pgJsonbArray(ImmutableList.of("{\"a\":1}")),
          record.getValue(Type.array(Type.pgJsonb()), 1));
      assertEquals(
          Value.boolArray(ImmutableList.of(true)), record.getValue(Type.array(Type.bool()), 2));
      assertEquals(
          Value.int64Array(ImmutableList.of(42L)), record.getValue(Type.array(Type.int64()), 3));
      assertEquals(
          Value.float32Array(ImmutableList.of(1.5f)),
          record.getValue(Type.array(Type.float32()), 4));
      assertEquals(
          Value.float64Array(ImmutableList.of(2.5d)),
          record.getValue(Type.array(Type.float64()), 5));
      assertEquals(
          Value.pgNumericArray(ImmutableList.of("3.14")),
          record.getValue(Type.array(Type.pgNumeric()), 6));
      assertEquals(
          Value.bytesArray(ImmutableList.of(ByteArray.copyFrom("raw"))),
          record.getValue(Type.array(Type.bytes()), 7));
      assertEquals(
          Value.dateArray(ImmutableList.of(Date.fromYearMonthDay(2000, 1, 1))),
          record.getValue(Type.array(Type.date()), 8));
      assertEquals(
          Value.timestampArray(ImmutableList.of(Timestamp.parseTimestamp("2000-01-01T00:00:00Z"))),
          record.getValue(Type.array(Type.timestamp()), 9));
      assertEquals(
          Value.intervalArray(
              ImmutableList.of(Interval.fromMonthsDaysNanos(2, 1, BigInteger.ZERO))),
          record.getValue(Type.array(Type.interval()), 10));
      assertFalse(iterator.hasNext());
    }
  }

  private static byte[] binaryArrayField(int elementOid, byte[] elementBytes) throws IOException {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    DataOutputStream outputStream = new DataOutputStream(bytes);
    outputStream.writeInt(1); // dimensions = 1
    outputStream.writeInt(0); // null flag = 0
    outputStream.writeInt(elementOid);
    outputStream.writeInt(1); // size = 1
    outputStream.writeInt(1); // lower bound = 1
    outputStream.writeInt(elementBytes.length);
    outputStream.write(elementBytes);
    return bytes.toByteArray();
  }
}
