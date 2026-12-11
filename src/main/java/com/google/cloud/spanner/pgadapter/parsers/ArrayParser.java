// Copyright 2020 Google LLC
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

import com.google.cloud.ByteArray;
import com.google.cloud.Date;
import com.google.cloud.Timestamp;
import com.google.cloud.spanner.ErrorCode;
import com.google.cloud.spanner.Interval;
import com.google.cloud.spanner.ResultSet;
import com.google.cloud.spanner.SpannerException;
import com.google.cloud.spanner.SpannerExceptionFactory;
import com.google.cloud.spanner.Type;
import com.google.cloud.spanner.Type.Code;
import com.google.cloud.spanner.Value;
import com.google.cloud.spanner.pgadapter.error.PGException;
import com.google.cloud.spanner.pgadapter.error.PGExceptionFactory;
import com.google.cloud.spanner.pgadapter.error.SQLState;
import com.google.cloud.spanner.pgadapter.session.SessionState;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableMap;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedList;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.postgresql.core.Oid;
import org.postgresql.util.ByteConverter;

/**
 * Translate wire protocol to array. Since arrays house any other specified types (including
 * potentially arrays), we use all parser types to parse each item within.
 */
public class ArrayParser extends Parser<List<?>> {
  private static final String STRING_TOGGLE = "\"";
  private static final String ARRAY_DELIMITER = ",";
  private static final String PG_ARRAY_OPEN = "{", PG_ARRAY_CLOSE = "}";
  private static final String SPANNER_ARRAY_OPEN = "[", SPANNER_ARRAY_CLOSE = "]";

  private final Type arrayElementType;
  private final int elementOid;
  private final boolean isStringEquivalent;
  private final SessionState sessionState;

  public ArrayParser(ResultSet item, int position, SessionState sessionState) {
    Preconditions.checkArgument(!item.isNull(position));
    this.sessionState = sessionState;
    this.arrayElementType = item.getColumnType(position).getArrayElementType();
    this.elementOid = Parser.toOid(item.getColumnType(position).getArrayElementType());
    if (this.arrayElementType.getCode() == Code.ARRAY) {
      throw new IllegalArgumentException(
          "Spanner does not support embedded Arrays."
              + " If you are seeing this, something went wrong!");
    }
    this.item = toList(item.getValue(position), this.arrayElementType.getCode());
    this.isStringEquivalent = stringEquivalence(this.arrayElementType.getCode());
  }

  public ArrayParser(
      byte[] item,
      FormatCode formatCode,
      SessionState sessionState,
      Type arrayElementType,
      int elementOid) {
    this.sessionState = sessionState;
    this.arrayElementType = arrayElementType;
    this.elementOid = elementOid;
    this.isStringEquivalent = stringEquivalence(elementOid);
    if (item != null) {
      switch (formatCode) {
        case TEXT:
          this.item =
              stringArrayToList(
                  new String(item, StandardCharsets.UTF_8), elementOid, this.sessionState, false);
          break;
        case BINARY:
          this.item = binaryArrayToList(item, elementOid, elementOid == Oid.INT8);
          break;
        default:
      }
    }
  }

  private List<?> toList(Value value, Code arrayElementType) {
    switch (arrayElementType) {
      case BOOL:
        return value.getBoolArray();
      case DATE:
        return value.getDateArray();
      case PG_JSONB:
        return value.getPgJsonbArray();
      case BYTES:
        return value.getBytesArray();
      case INT64:
      case PG_OID:
        return value.getInt64Array();
      case STRING:
      case PG_NUMERIC:
        // Get numeric arrays as a string array instead of as an array of BigDecimal, as numeric
        // arrays could contain 'NaN' values, which are not supported by BigDecimal.
        return value.getStringArray();
      case UUID:
        return value.getUuidArray();
      case TIMESTAMP:
        return value.getTimestampArray();
      case INTERVAL:
        return value.getIntervalArray();
      case FLOAT32:
        return value.getFloat32Array();
      case FLOAT64:
        return value.getFloat64Array();
      case NUMERIC: // Only PG_NUMERIC is supported
      case ARRAY:
      case STRUCT:
      default:
        throw SpannerExceptionFactory.newSpannerException(
            ErrorCode.INVALID_ARGUMENT,
            String.format("Array of %s is not supported", arrayElementType));
    }
  }

  /** Converts an array literal to the corresponding list of objects. */
  public static List<?> stringArrayToList(
      @Nullable String value,
      int elementOid,
      SessionState sessionState,
      boolean convertToValidSpannerElements) {
    if (value == null) {
      return null;
    }
    List<String> values = ArrayLiteralParser.readArrayLiteral(value);
    ArrayList<Object> result = new ArrayList<>(values.size());
    for (String element : values) {
      if (element == null) {
        result.add(null);
      } else {
        Object parsedElement =
            Parser.create(
                    sessionState,
                    element.getBytes(StandardCharsets.UTF_8),
                    elementOid,
                    FormatCode.TEXT)
                .item;
        result.add(
            convertToValidSpannerElements
                ? toValidSpannerElement(parsedElement, elementOid)
                : parsedElement);
      }
    }
    return result;
  }

  /** Converts the given binary array value into a list of objects. */
  public static List<?> binaryArrayToList(
      @Nullable byte[] value, boolean convertToValidSpannerElements) {
    return binaryArrayToList(value, Oid.UNSPECIFIED, convertToValidSpannerElements);
  }

  /**
   * Converts the given binary array value into a list of objects, verifying that the element OID in
   * the array header is compatible with {@code expectedElementType}.
   */
  public static List<?> binaryArrayToList(
      @Nullable byte[] value, Type expectedElementType, boolean convertToValidSpannerElements) {
    if (value == null) {
      return null;
    }
    int expectedElementOid;
    try {
      expectedElementOid = Parser.toOid(Preconditions.checkNotNull(expectedElementType));
    } catch (PGException exception) {
      throw PGExceptionFactory.newPGException(
          "Unsupported array element type: " + expectedElementType, SQLState.InvalidParameterValue);
    }
    if (!isSupportedScalarElementOid(expectedElementOid)) {
      throw PGExceptionFactory.newPGException(
          "Unsupported array element type: " + expectedElementType, SQLState.InvalidParameterValue);
    }
    return binaryArrayToList(value, expectedElementOid, convertToValidSpannerElements);
  }

  /**
   * Converts the given binary array value into a list of objects, verifying that the element OID in
   * the array header is compatible with {@code expectedElementOid}.
   */
  public static List<?> binaryArrayToList(
      @Nullable byte[] value, int expectedElementOid, boolean convertToValidSpannerElements) {
    if (value == null) {
      return null;
    }
    if (value.length < 12) {
      throw invalidArrayEofException();
    }
    int dimensions = ByteConverter.int4(value, 0);
    // Null flag at offset 4 indicates whether there is at least one null element in the array.
    // This is ignored by PGAdapter, as we check for null elements in the conversion function below.
    int oid = ByteConverter.int4(value, 8);
    int offset = 12;
    if (dimensions == 0) {
      if (offset < value.length) {
        throw PGExceptionFactory.newPGException(
            "Invalid array value", SQLState.InvalidParameterValue);
      }
      validateElementOid(oid, expectedElementOid, convertToValidSpannerElements);
      return new ArrayList<>();
    }
    if (dimensions != 1) {
      throw PGExceptionFactory.newPGException(
          "Only single-dimension arrays are supported", SQLState.InvalidParameterValue);
    }
    validateElementOid(oid, expectedElementOid, convertToValidSpannerElements);
    if (value.length - offset < 8) {
      throw invalidArrayEofException();
    }
    int size = ByteConverter.int4(value, offset);
    // Lower bound at offset + 4 indicates whether the lower bound of the array is 1 or 0. This is
    // irrelevant for Cloud Spanner.
    offset += 8;
    if (size < 0) {
      throw PGExceptionFactory.newPGException(
          "Invalid array value", SQLState.InvalidParameterValue);
    }
    if (size > (value.length - offset) / 4) {
      throw invalidArrayEofException();
    }
    ArrayList<Object> result = new ArrayList<>(size);
    for (int index = 0; index < size; index++) {
      if (value.length - offset < 4) {
        throw invalidArrayEofException();
      }
      int elementSize = ByteConverter.int4(value, offset);
      offset += 4;
      if (elementSize == -1) {
        result.add(null);
      } else if (elementSize < -1) {
        throw PGExceptionFactory.newPGException(
            "Invalid array value", SQLState.InvalidParameterValue);
      } else if (elementSize > value.length - offset) {
        throw invalidArrayEofException();
      } else {
        Object element = parseBinaryElement(value, offset, elementSize, oid);
        offset += elementSize;
        result.add(convertToValidSpannerElements ? toValidSpannerElement(element, oid) : element);
      }
    }
    if (offset < value.length) {
      throw PGExceptionFactory.newPGException(
          "Invalid array value", SQLState.InvalidParameterValue);
    }
    return result;
  }

  private static PGException invalidArrayEofException() {
    return PGException.newBuilder("Invalid array value")
        .setSQLState(SQLState.InvalidParameterValue)
        .setCause(new EOFException())
        .build();
  }

  private static void validateElementOid(
      int oid, int expectedElementOid, boolean convertToValidSpannerElements) {
    if (!isSupportedScalarElementOid(oid)) {
      throw PGExceptionFactory.newPGException(
          "Unsupported array element type: " + oid, SQLState.InvalidParameterValue);
    }
    if (expectedElementOid != Oid.UNSPECIFIED
        && !isCompatibleElementOid(oid, expectedElementOid, convertToValidSpannerElements)) {
      throw PGExceptionFactory.newPGException(
          String.format(
              "Array element OID %d does not match expected element OID %d",
              oid, expectedElementOid),
          SQLState.InvalidParameterValue);
    }
  }

  private static boolean isSupportedScalarElementOid(int oid) {
    switch (oid) {
      case Oid.BOOL:
      case Oid.BIT:
      case Oid.BYTEA:
      case Oid.DATE:
      case Oid.FLOAT4:
      case Oid.FLOAT8:
      case Oid.INT2:
      case Oid.INT4:
      case Oid.INT8:
      case Oid.OID:
      case Oid.NUMERIC:
      case Oid.TEXT:
      case Oid.VARCHAR:
      case Oid.UUID:
      case Oid.TIMESTAMP:
      case Oid.TIMESTAMPTZ:
      case Oid.INTERVAL:
      case Oid.JSONB:
        return true;
      default:
        return false;
    }
  }

  private static boolean isCompatibleElementOid(
      int oid, int expectedElementOid, boolean convertToValidSpannerElements) {
    if (oid == expectedElementOid) {
      return true;
    }
    switch (expectedElementOid) {
      case Oid.BOOL:
      case Oid.BIT:
        return oid == Oid.BOOL || oid == Oid.BIT;
      case Oid.INT8:
        return oid == Oid.OID
            || (convertToValidSpannerElements && (oid == Oid.INT2 || oid == Oid.INT4));
      case Oid.OID:
        return oid == Oid.INT8;
      case Oid.TEXT:
      case Oid.VARCHAR:
        return oid == Oid.TEXT || oid == Oid.VARCHAR;
      case Oid.TIMESTAMP:
      case Oid.TIMESTAMPTZ:
        return oid == Oid.TIMESTAMP || oid == Oid.TIMESTAMPTZ;
      default:
        return false;
    }
  }

  private static Object parseBinaryElement(byte[] value, int offset, int length, int oid) {
    try {
      switch (oid) {
        case Oid.BOOL:
        case Oid.BIT:
          return BooleanParser.toBoolean(value, offset, length);
        case Oid.BYTEA:
          return BinaryParser.toByteArray(value, offset, length);
        case Oid.DATE:
          return DateParser.toDate(value, offset, length);
        case Oid.FLOAT4:
          return FloatParser.toFloat(value, offset, length);
        case Oid.FLOAT8:
          return DoubleParser.toDouble(value, offset, length);
        case Oid.INT2:
          return ShortParser.toShort(value, offset, length);
        case Oid.INT4:
          return IntegerParser.toInteger(value, offset, length);
        case Oid.INT8:
        case Oid.OID:
          return LongParser.toLong(value, offset, length);
        case Oid.NUMERIC:
          return NumericParser.toNumericString(value, offset, length);
        case Oid.TEXT:
        case Oid.VARCHAR:
          return StringParser.toString(value, offset, length);
        case Oid.UUID:
          return UuidParser.verifyBinaryValue(value, offset, length);
        case Oid.TIMESTAMP:
        case Oid.TIMESTAMPTZ:
          return TimestampParser.toTimestamp(value, offset, length);
        case Oid.INTERVAL:
          return IntervalParser.toInterval(value, offset, length);
        case Oid.JSONB:
          return JsonbParser.toString(value, offset, length);
        default:
          throw PGExceptionFactory.newPGException(
              "Unsupported array element type: " + oid, SQLState.InvalidParameterValue);
      }
    } catch (SpannerException exception) {
      if (exception.getErrorCode() == ErrorCode.INVALID_ARGUMENT) {
        throw PGException.newBuilder(exception.getMessage())
            .setSQLState(SQLState.InvalidParameterValue)
            .setCause(exception)
            .build();
      }
      throw exception;
    } catch (IllegalArgumentException exception) {
      throw PGException.newBuilder(exception.getMessage())
          .setSQLState(SQLState.InvalidParameterValue)
          .setCause(exception)
          .build();
    }
  }

  private static Object toValidSpannerElement(@Nonnull Object value, int elementOid) {
    switch (elementOid) {
      case Oid.INT2:
        return ((Short) value).longValue();
      case Oid.INT4:
        return ((Integer) value).longValue();
    }
    return value;
  }

  @Override
  public List<?> getItem() {
    return this.item;
  }

  /**
   * Whether a type is represented as string.
   *
   * @param arrayElementType The type to check.
   * @return True if the type uses strings, false otherwise.
   */
  private boolean stringEquivalence(Code arrayElementType) {
    return arrayElementType == Code.BYTES
        || arrayElementType == Code.DATE
        || arrayElementType == Code.STRING
        || arrayElementType == Code.TIMESTAMP
        || arrayElementType == Code.PG_JSONB
        || arrayElementType == Code.UUID;
  }

  /**
   * Whether a type is represented as string.
   *
   * @param arrayElementTypeOid The type to check.
   * @return True if the type uses strings, false otherwise.
   */
  private boolean stringEquivalence(int arrayElementTypeOid) {
    switch (arrayElementTypeOid) {
      case Oid.BYTEA:
      case Oid.DATE:
      case Oid.TIMESTAMPTZ:
      case Oid.TIMESTAMP:
      case Oid.VARCHAR:
      case Oid.UUID:
      case Oid.TEXT:
      case Oid.JSONB:
        return true;
      default:
        return false;
    }
  }

  /**
   * Put quotes around the item if it is string equivalent, otherwise do not modify it.
   *
   * @param value The value to stringify.
   * @return Value with quotes around if string, otherwise just the item.
   */
  private String stringify(String value) {
    if (value == null) {
      // This must be upper-case.
      return "NULL";
    }
    if (this.isStringEquivalent) {
      value = escapeArrayElement(value);
      return STRING_TOGGLE + value + STRING_TOGGLE;
    }
    return value;
  }

  static String escapeArrayElement(String value) {
    if (value == null) {
      return null;
    }
    int nextQuote = value.indexOf('"');
    int nextBackslash = value.indexOf('\\');
    if (nextQuote == -1 && nextBackslash == -1) {
      return value;
    }
    StringBuilder builder = new StringBuilder(value.length() + 32);
    int current = 0;
    while (true) {
      int next;
      if (nextQuote == -1) {
        next = nextBackslash;
      } else if (nextBackslash == -1) {
        next = nextQuote;
      } else {
        next = Math.min(nextQuote, nextBackslash);
      }
      if (next == -1) {
        builder.append(value, current, value.length());
        break;
      }
      builder.append(value, current, next);
      builder.append('\\');
      builder.append(value.charAt(next));
      current = next + 1;
      if (nextQuote == next) {
        nextQuote = value.indexOf('"', current);
      }
      if (nextBackslash == next) {
        nextBackslash = value.indexOf('\\', current);
      }
    }
    return builder.toString();
  }

  @Override
  public String stringParse() {
    if (this.item == null) {
      return null;
    }
    List<String> results = new LinkedList<>();
    for (Object currentItem : this.item) {
      results.add(
          stringify(
              Parser.create(currentItem, this.arrayElementType.getCode(), sessionState)
                  .stringParse()));
    }
    return results.stream()
        .collect(Collectors.joining(ARRAY_DELIMITER, PG_ARRAY_OPEN, PG_ARRAY_CLOSE));
  }

  @Override
  protected String spannerParse() {
    if (this.item == null) {
      return null;
    }
    List<String> results = new LinkedList<>();
    for (Object currentItem : this.item) {
      results.add(
          stringify(
              Parser.create(currentItem, this.arrayElementType.getCode(), sessionState)
                  .spannerParse()));
    }
    return results.stream()
        .collect(Collectors.joining(ARRAY_DELIMITER, SPANNER_ARRAY_OPEN, SPANNER_ARRAY_CLOSE));
  }

  @Override
  protected byte[] binaryParse() {
    if (this.item == null) {
      return null;
    }
    ByteArrayOutputStream arrayStream = new ByteArrayOutputStream();
    try {
      if (this.item.isEmpty()) {
        arrayStream.write(IntegerParser.binaryParse(0)); // dimension
        arrayStream.write(IntegerParser.binaryParse(0)); // Set null flag
        arrayStream.write(
            IntegerParser.binaryParse(Parser.toOid(this.arrayElementType))); // Set type
        return arrayStream.toByteArray();
      }
      arrayStream.write(IntegerParser.binaryParse(1)); // dimension
      arrayStream.write(IntegerParser.binaryParse(1)); // Set null flag
      arrayStream.write(IntegerParser.binaryParse(Parser.toOid(this.arrayElementType))); // Set type
      arrayStream.write(IntegerParser.binaryParse(this.item.size())); // Set array length
      // Use lower bound 1 for all arrays. This is the only possible value in the text format, as
      // it does not have a field for the lower bound. It is also the default that is used by PG.
      arrayStream.write(IntegerParser.binaryParse(1)); // Lower bound.
      for (Object currentItem : this.item) {
        if (currentItem == null) {
          arrayStream.write(IntegerParser.binaryParse(-1));
        } else {
          byte[] data =
              Parser.create(currentItem, this.arrayElementType.getCode(), sessionState)
                  .binaryParse();
          arrayStream.write(IntegerParser.binaryParse(data.length));
          arrayStream.write(data);
        }
      }
      return arrayStream.toByteArray();
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
  }

  public static void bind(
      ImmutableMap.Builder<String, Value> parametersBuilder,
      String name,
      byte[] item,
      int oidType,
      FormatCode formatCode,
      SessionState sessionState) {
    int elementOid = Parser.getArrayElementOid(oidType);
    List<?> list;
    if (item == null) {
      list = null;
    } else {
      switch (formatCode) {
        case TEXT:
          list =
              stringArrayToList(
                  new String(item, StandardCharsets.UTF_8), elementOid, sessionState, false);
          break;
        case BINARY:
          list = binaryArrayToList(item, elementOid, elementOid == Oid.INT8);
          break;
        default:
          throw new IllegalArgumentException("Unsupported format: " + formatCode);
      }
    }
    bind(parametersBuilder, name, list, elementOid);
  }

  @SuppressWarnings("unchecked")
  public static void bind(
      ImmutableMap.Builder<String, Value> parametersBuilder,
      String name,
      List<?> list,
      int elementOid) {
    switch (elementOid) {
      case Oid.BIT:
      case Oid.BOOL:
        parametersBuilder.put(name, Value.boolArray((List<Boolean>) list));
        break;
      case Oid.INT2:
        if (list == null) {
          parametersBuilder.put(name, Value.int64Array((long[]) null));
        } else {
          parametersBuilder.put(
              name,
              Value.int64Array(
                  ((List<Short>) list)
                      .stream()
                          .map(s -> s == null ? null : s.longValue())
                          .collect(Collectors.toList())));
        }
        break;
      case Oid.INT4:
        if (list == null) {
          parametersBuilder.put(name, Value.int64Array((long[]) null));
        } else {
          parametersBuilder.put(
              name,
              Value.int64Array(
                  ((List<Integer>) list)
                      .stream()
                          .map(i -> i == null ? null : i.longValue())
                          .collect(Collectors.toList())));
        }
        break;
      case Oid.INT8:
        parametersBuilder.put(name, Value.int64Array((List<Long>) list));
        break;
      case Oid.OID:
        parametersBuilder.put(name, Value.pgOidArray((List<Long>) list));
        break;
      case Oid.NUMERIC:
        parametersBuilder.put(name, Value.pgNumericArray((List<String>) list));
        break;
      case Oid.FLOAT4:
        parametersBuilder.put(name, Value.float32Array((List<Float>) list));
        break;
      case Oid.FLOAT8:
        parametersBuilder.put(name, Value.float64Array((List<Double>) list));
        break;
      case Oid.UUID:
        parametersBuilder.put(name, Value.uuidArray((List<UUID>) list));
        break;
      case Oid.VARCHAR:
      case Oid.TEXT:
        parametersBuilder.put(name, Value.stringArray((List<String>) list));
        break;
      case Oid.JSONB:
        parametersBuilder.put(name, Value.pgJsonbArray((List<String>) list));
        break;
      case Oid.BYTEA:
        parametersBuilder.put(name, Value.bytesArray((List<ByteArray>) list));
        break;
      case Oid.TIMESTAMPTZ:
      case Oid.TIMESTAMP:
        parametersBuilder.put(name, Value.timestampArray((List<Timestamp>) list));
        break;
      case Oid.DATE:
        parametersBuilder.put(name, Value.dateArray((List<Date>) list));
        break;
      case Oid.INTERVAL:
        parametersBuilder.put(name, Value.intervalArray((List<Interval>) list));
        break;
      default:
        throw PGExceptionFactory.newPGException(
            "Unsupported array element type: " + elementOid, SQLState.InvalidParameterValue);
    }
  }

  @Override
  public void bind(ImmutableMap.Builder<String, Value> parametersBuilder, String name) {
    bind(parametersBuilder, name, this.item, this.elementOid);
  }
}
