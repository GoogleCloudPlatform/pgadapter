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

import com.google.cloud.spanner.ErrorCode;
import com.google.cloud.spanner.SpannerExceptionFactory;
import com.google.cloud.spanner.Value;
import com.google.common.collect.ImmutableMap;
import javax.annotation.Nonnull;
import org.postgresql.util.ByteConverter;

/** Translate from wire protocol to short. */
class ShortParser extends Parser<Short> {

  ShortParser(Object item) {
    this.item = (Short) item;
  }

  ShortParser(byte[] item, FormatCode formatCode) {
    this.item = toShort(item, formatCode);
  }

  /** Converts the given data to a short based on the format code. */
  public static Short toShort(byte[] item, FormatCode formatCode) {
    if (item == null) {
      return null;
    }
    switch (formatCode) {
      case TEXT:
        return (short) LongParser.parseTextInteger(item, "int2", Short.MIN_VALUE, Short.MAX_VALUE);
      case BINARY:
        return toShort(item, 0, item.length);
      default:
        throw new IllegalArgumentException("Unsupported format: " + formatCode);
    }
  }

  /** Converts the binary data slice to a short. */
  static short toShort(@Nonnull byte[] data, int offset, int length) {
    if (length < 2) {
      throw SpannerExceptionFactory.newSpannerException(
          ErrorCode.INVALID_ARGUMENT, "Invalid length for int2: " + length);
    }
    return ByteConverter.int2(data, offset);
  }

  @Override
  public String stringParse() {
    return this.item == null ? null : Short.toString(this.item);
  }

  @Override
  protected byte[] binaryParse() {
    return this.item == null ? null : binaryParse(this.item);
  }

  public static byte[] binaryParse(int value) {
    byte[] result = new byte[2];
    ByteConverter.int2(result, 0, value);
    return result;
  }

  public static void bind(
      ImmutableMap.Builder<String, Value> parametersBuilder,
      String name,
      byte[] item,
      FormatCode formatCode) {
    Short value = toShort(item, formatCode);
    parametersBuilder.put(name, Value.int64(value == null ? null : value.longValue()));
  }

  @Override
  public void bind(ImmutableMap.Builder<String, Value> parametersBuilder, String name) {
    parametersBuilder.put(name, Value.int64(this.item == null ? null : this.item.longValue()));
  }
}
