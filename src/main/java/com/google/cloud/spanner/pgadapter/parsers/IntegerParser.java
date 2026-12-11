// Copyright 2021 Google LLC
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

import com.google.cloud.spanner.ErrorCode;
import com.google.cloud.spanner.ResultSet;
import com.google.cloud.spanner.SpannerExceptionFactory;
import com.google.cloud.spanner.Value;
import com.google.common.collect.ImmutableMap;
import javax.annotation.Nonnull;
import org.postgresql.util.ByteConverter;

/** Translate from wire protocol to int. */
class IntegerParser extends Parser<Integer> {

  IntegerParser(ResultSet item, int position) {
    this.item = Math.toIntExact(item.getLong(position));
  }

  IntegerParser(Object item) {
    this.item = (Integer) item;
  }

  IntegerParser(byte[] item, FormatCode formatCode) {
    this.item = toInteger(item, formatCode);
  }

  /** Converts the given data to an integer based on the format code. */
  public static Integer toInteger(byte[] item, FormatCode formatCode) {
    if (item == null) {
      return null;
    }
    switch (formatCode) {
      case TEXT:
        return Math.toIntExact(
            LongParser.parseTextInteger(item, "int4", Integer.MIN_VALUE, Integer.MAX_VALUE));
      case BINARY:
        return toInteger(item, 0, item.length);
      default:
        throw new IllegalArgumentException("Unsupported format: " + formatCode);
    }
  }

  /** Converts the binary data slice to an integer. */
  static int toInteger(@Nonnull byte[] data, int offset, int length) {
    if (length < 4) {
      throw SpannerExceptionFactory.newSpannerException(
          ErrorCode.INVALID_ARGUMENT, "Invalid length for int4: " + length);
    }
    return ByteConverter.int4(data, offset);
  }

  @Override
  public String stringParse() {
    return this.item == null ? null : Integer.toString(this.item);
  }

  @Override
  protected byte[] binaryParse() {
    return this.item == null ? null : binaryParse(this.item);
  }

  static byte[] binaryParse(int value) {
    byte[] result = new byte[4];
    ByteConverter.int4(result, 0, value);
    return result;
  }

  public static void bind(
      ImmutableMap.Builder<String, Value> parametersBuilder,
      String name,
      byte[] item,
      FormatCode formatCode) {
    Integer value = toInteger(item, formatCode);
    parametersBuilder.put(name, Value.int64(value == null ? null : value.longValue()));
  }

  @Override
  public void bind(ImmutableMap.Builder<String, Value> parametersBuilder, String name) {
    parametersBuilder.put(name, Value.int64(this.item == null ? null : this.item.longValue()));
  }
}
