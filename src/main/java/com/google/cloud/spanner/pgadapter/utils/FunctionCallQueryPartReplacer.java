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
import com.google.cloud.spanner.pgadapter.statements.SqlRewriter.FunctionCallReplacement;
import com.google.cloud.spanner.pgadapter.statements.SqlRewriter.FunctionCallReplacementSelector;
import javax.annotation.Nullable;

/**
 * {@link QueryPartReplacer} that replaces calls to a SQL function while respecting string literals,
 * double-quoted identifiers, SQL comments, and balanced parentheses. Unqualified {@code
 * functionName} values do not match schema-qualified calls (pass e.g. {@code
 * "pg_catalog.obj_description"} to match a qualified call).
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
        match -> FunctionCallReplacement.replaceCall(match, replacement));
  }

  /**
   * Replaces occurrences of {@code functionName(...)} (matching {@code functionName}
   * case-insensitively). If followed by {@code AS <alias>}, replaces the call and {@code AS} (up to
   * the alias) with {@code replacementWithAs} (for example, {@code "''::varchar AS "} turns {@code
   * fn(x) as col} into {@code ''::varchar AS col}); otherwise replaces just the call with {@code
   * replacementWithoutAs}.
   */
  public static FunctionCallQueryPartReplacer replaceCaseInsensitiveWithOptionalAs(
      String functionName, String replacementWithAs, String replacementWithoutAs) {
    return withTrailingAs(
        functionName, /* caseInsensitive= */ true, replacementWithAs, replacementWithoutAs);
  }

  /**
   * Replaces occurrences of {@code functionName(...)} only when followed by {@code AS <alias>}.
   * Replaces the call and {@code AS} (up to the alias) with {@code replacementWithAs} (for example,
   * {@code "conbin AS "} turns {@code pg_get_constraintdef(oid) AS def} into {@code conbin AS
   * def}); calls without {@code AS} are left unchanged.
   */
  public static FunctionCallQueryPartReplacer replaceWhenFollowedByAs(
      String functionName, String replacementWithAs) {
    return withTrailingAs(functionName, /* caseInsensitive= */ false, replacementWithAs, null);
  }

  /**
   * Replaces two-argument occurrences of {@code functionName(arg1, expectedSecondArg)} where the
   * second argument exactly matches {@code expectedSecondArg} (ignoring surrounding whitespace and
   * comments). If followed by {@code AS <alias>}, replaces the call and {@code AS} (up to the
   * alias) with {@code replacementWithAs} (which must include a trailing space, such as {@code
   * "''::varchar AS "}); otherwise replaces just the call with {@code replacementWithoutAs}.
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

  /**
   * Creates a replacer that rewrites {@code functionName(...)} using {@code replacementWithAs} when
   * followed by {@code AS <alias>}, or {@code replacementWithoutAs} otherwise (leaving calls
   * without {@code AS} unchanged if {@code replacementWithoutAs} is {@code null}).
   */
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

  /**
   * Chooses the replacement for a matched call based on whether it is followed by {@code AS
   * <alias>}, returning {@code null} to leave the call unchanged when no {@code AS} clause is
   * present and {@code replacementWithoutAs} is {@code null}.
   */
  @Nullable
  private static FunctionCallReplacement selectWithTrailingAs(
      FunctionCallMatch match, String replacementWithAs, @Nullable String replacementWithoutAs) {
    int afterAsPosition = match.findAfterTrailingAs();
    if (afterAsPosition >= 0) {
      return FunctionCallReplacement.replaceThrough(afterAsPosition, replacementWithAs);
    }
    return replacementWithoutAs == null
        ? null
        : FunctionCallReplacement.replaceCall(match, replacementWithoutAs);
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
