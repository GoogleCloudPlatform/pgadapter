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

import com.google.api.core.InternalApi;
import com.google.cloud.ByteArray;
import com.google.cloud.spanner.ProtobufResultSet;
import com.google.cloud.spanner.ResultSet;
import com.google.cloud.spanner.Value;
import com.google.cloud.spanner.pgadapter.ProxyServer.DataFormat;
import com.google.cloud.spanner.pgadapter.error.PGExceptionFactory;
import com.google.cloud.spanner.pgadapter.error.SQLState;
import com.google.cloud.spanner.pgadapter.session.SessionState;
import com.google.common.collect.ImmutableMap;
import com.google.common.io.CharSource;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import javax.annotation.Nonnull;
import org.postgresql.util.PGbytea;

/**
 * Parse specified type to binary (generally this is the simplest parse class, as items are
 * generally represented in binary for wire format).
 */
@InternalApi
public class BinaryParser extends Parser<ByteArray> {

  BinaryParser(ResultSet item, int position) {
    this.item = item.getBytes(position);
  }

  BinaryParser(Object item) {
    this.item = (ByteArray) item;
  }

  BinaryParser(byte[] item, FormatCode formatCode) {
    this.item = toByteArray(item, formatCode);
  }

  /** Converts the given data to a {@link ByteArray} based on the format code. */
  public static ByteArray toByteArray(byte[] item, FormatCode formatCode) {
    if (item == null) {
      return null;
    }
    switch (formatCode) {
      case TEXT:
        try {
          return ByteArray.copyFrom(PGbytea.toBytes(item));
        } catch (Exception exception) {
          throw PGExceptionFactory.newPGException(
              "Invalid binary value: " + new String(item, StandardCharsets.UTF_8),
              SQLState.SyntaxError);
        }
      case BINARY:
        return toByteArray(item);
      default:
        throw new IllegalArgumentException("Unsupported format: " + formatCode);
    }
  }

  /** Converts the binary data to a {@link ByteArray}. */
  public static ByteArray toByteArray(@Nonnull byte[] data) {
    return toByteArray(data, 0, data.length);
  }

  /** Converts the binary data slice to a {@link ByteArray}. */
  static ByteArray toByteArray(@Nonnull byte[] data, int offset, int length) {
    return ByteArray.copyFrom(ByteBuffer.wrap(data, offset, length));
  }

  @Override
  public String stringParse() {
    return this.item == null ? null : new String(bytesToHex(this.item.toByteArray()));
  }

  private static final byte[] HEX_ARRAY = "0123456789abcdef".getBytes(StandardCharsets.UTF_8);

  static byte[] bytesToHex(byte[] bytes) {
    byte[] hexChars = new byte[bytes.length * 2 + 2];
    hexChars[0] = '\\';
    hexChars[1] = 'x';
    for (int j = 0; j < bytes.length; j++) {
      int v = bytes[j] & 0xFF;
      hexChars[j * 2 + 2] = HEX_ARRAY[v >>> 4];
      hexChars[j * 2 + 3] = HEX_ARRAY[v & 0x0F];
    }
    return hexChars;
  }

  @Override
  protected byte[] spannerBinaryParse() {
    return this.item == null ? null : this.item.toByteArray();
  }

  @Override
  protected byte[] binaryParse() {
    return this.item == null ? null : this.item.toByteArray();
  }

  public static byte[] convertToPG(
      @Nonnull SessionState sessionState,
      DataOutputStream dataOutputStream,
      ResultSet resultSet,
      int position,
      DataFormat format)
      throws IOException {
    writeToPG(sessionState, dataOutputStream, resultSet, position, format);
    return null;
  }

  static void writeToPG(
      @Nonnull SessionState sessionState,
      DataOutputStream dataOutputStream,
      ResultSet resultSet,
      int position,
      DataFormat format)
      throws IOException {
    int bufferSize = sessionState.getBinaryConversionBufferSize();
    String base64 = getBase64(resultSet, position);
    switch (format) {
      case SPANNER:
      case POSTGRESQL_BINARY:
        int length = base64ByteLength(base64);
        dataOutputStream.writeInt(length);
        if (bufferSize > 0 && length > bufferSize) {
          try (InputStream inputStream =
              Base64.getDecoder()
                  .wrap(
                      CharSource.wrap(base64)
                          .asByteSource(StandardCharsets.ISO_8859_1)
                          .openStream())) {
            copy(length, inputStream, dataOutputStream, bufferSize);
          }
        } else {
          dataOutputStream.write(Base64.getDecoder().decode(base64));
        }
        break;
      case POSTGRESQL_TEXT:
        byte[] hexBytes = bytesToHex(Base64.getDecoder().decode(base64));
        dataOutputStream.writeInt(hexBytes.length);
        dataOutputStream.write(hexBytes);
        break;
      default:
        throw new IllegalArgumentException("unknown data format: " + format);
    }
  }

  static String getBase64(ResultSet resultSet, int column) {
    if (resultSet instanceof ProtobufResultSet
        && ((ProtobufResultSet) resultSet).canGetProtobufValue(column)) {
      return ((ProtobufResultSet) resultSet).getProtobufValue(column).getStringValue();
    }
    return resultSet.getValue(column).getAsString();
  }

  static int copy(int length, InputStream from, DataOutputStream to, int bufferSize)
      throws IOException {
    byte[] buf = new byte[Math.min(length, bufferSize)];
    int total = 0;
    int numRead;
    while ((numRead = from.read(buf)) > -1) {
      total += numRead;
      // Some Java 8 implementations read 2 bytes more from the byte source than there actually are.
      // So we limit that here by ensuring that we never write more than 'length' bytes.
      if (total > length) {
        numRead -= (total - length);
        total = length;
      }
      to.write(buf, 0, numRead);
    }
    return total;
  }

  static int base64ByteLength(String base64) {
    int padding = 0;
    int index = base64.length();
    while (--index >= 0 && base64.charAt(index) == '=') {
      padding++;
    }
    int length = 3 * ((base64.length() - padding) / 4);
    if (padding == 2) {
      length += 1;
    } else if (padding == 1) {
      length += 2;
    }
    return length;
  }

  public static void bind(
      ImmutableMap.Builder<String, Value> parametersBuilder,
      String name,
      byte[] item,
      FormatCode formatCode) {
    parametersBuilder.put(name, Value.bytes(toByteArray(item, formatCode)));
  }

  @Override
  public void bind(ImmutableMap.Builder<String, Value> parametersBuilder, String name) {
    parametersBuilder.put(name, Value.bytes(this.item));
  }
}
