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

package com.google.cloud.spanner.pgadapter.utils;

import com.google.cloud.Tuple;
import com.google.cloud.spanner.pgadapter.statements.SqlRewriter;
import com.google.cloud.spanner.pgadapter.statements.SqlRewriter.FunctionCallMatch;
import com.google.cloud.spanner.pgadapter.statements.SqlRewriter.FunctionCallReplacementSelector;
import javax.annotation.Nullable;

/**
 * {@link QueryPartReplacer} that replaces calls to a SQL function while respecting string literals,
 * double-quoted identifiers, SQL comments, and balanced parentheses.
 */
public class FunctionCallQueryPartReplacer implements QueryPartReplacer {
  private final String functionName;
  private final boolean caseInsensitive;
  private final FunctionCallReplacementSelector replacementSelector;

  /** Replaces all occurrences of {@code functionName(...)} with {@code replacement}. */
  public static FunctionCallQueryPartReplacer replace(String functionName, String replacement) {
    return new FunctionCallQueryPartReplacer(
        functionName,
        /* caseInsensitive= */ false,
        match -> Tuple.of(match.getAfterCloseParenPosition(), replacement));
  }

  /**
   * Replaces occurrences of {@code functionName(...)} (case-insensitively), consuming an optional
   * trailing {@code AS} clause when present.
   */
  public static FunctionCallQueryPartReplacer replaceCaseInsensitiveWithOptionalAs(
      String functionName, String replacementWithAs, String replacementWithoutAs) {
    return withTrailingAs(
        functionName, /* caseInsensitive= */ true, replacementWithAs, replacementWithoutAs);
  }

  /**
   * Replaces occurrences of {@code functionName(...)} only when immediately followed by an {@code
   * AS} clause, consuming the {@code AS} clause as well.
   */
  public static FunctionCallQueryPartReplacer replaceWhenFollowedByAs(
      String functionName, String replacementWithAs) {
    return withTrailingAs(functionName, /* caseInsensitive= */ false, replacementWithAs, null);
  }

  /**
   * Replaces two-argument occurrences of {@code functionName(arg1, expectedSecondArg)}, consuming
   * an optional trailing {@code AS} clause when present.
   */
  public static FunctionCallQueryPartReplacer replaceWithSecondArgOptionalAs(
      String functionName,
      String expectedSecondArg,
      String replacementWithAs,
      String replacementWithoutAs) {
    return new FunctionCallQueryPartReplacer(
        functionName,
        /* caseInsensitive= */ false,
        match -> {
          if (!match.hasTwoArgsWithSecondEqual(expectedSecondArg)) {
            return null;
          }
          return selectWithTrailingAs(match, replacementWithAs, replacementWithoutAs);
        });
  }

  private static FunctionCallQueryPartReplacer withTrailingAs(
      String functionName,
      boolean caseInsensitive,
      String replacementWithAs,
      @Nullable String replacementWithoutAs) {
    return new FunctionCallQueryPartReplacer(
        functionName,
        caseInsensitive,
        match -> selectWithTrailingAs(match, replacementWithAs, replacementWithoutAs));
  }

  @Nullable
  private static Tuple<Integer, String> selectWithTrailingAs(
      FunctionCallMatch match, String replacementWithAs, @Nullable String replacementWithoutAs) {
    int afterAsPosition = match.findAfterTrailingAs();
    if (afterAsPosition >= 0) {
      return Tuple.of(afterAsPosition, replacementWithAs);
    }
    return replacementWithoutAs == null
        ? null
        : Tuple.of(match.getAfterCloseParenPosition(), replacementWithoutAs);
  }

  private FunctionCallQueryPartReplacer(
      String functionName,
      boolean caseInsensitive,
      FunctionCallReplacementSelector replacementSelector) {
    this.functionName = functionName;
    this.caseInsensitive = caseInsensitive;
    this.replacementSelector = replacementSelector;
  }

  @Override
  public Tuple<String, ReplacementStatus> replace(String sql) {
    return Tuple.of(
        SqlRewriter.replaceFunctionCall(sql, functionName, caseInsensitive, replacementSelector),
        ReplacementStatus.CONTINUE);
  }
}
