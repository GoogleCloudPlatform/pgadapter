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

package com.google.cloud.spanner.pgadapter.statements;

import com.google.api.core.InternalApi;
import com.google.cloud.Tuple;
import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import java.util.Arrays;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.annotation.Nullable;

/**
 * Literal- and comment-aware SQL search and rewriting utilities built on top of {@link
 * SimpleParser}.
 */
@InternalApi
public final class SqlRewriter {
  private SqlRewriter() {}

  /**
   * Decides whether a matched {@code functionName(...)} call should be rewritten and what should
   * replace it.
   */
  @FunctionalInterface
  public interface FunctionCallReplacementSelector {
    /**
     * Returns the replacement for the matched call, or {@code null} to leave the call untouched.
     */
    @Nullable
    FunctionCallReplacement select(FunctionCallMatch match);
  }

  /**
   * Describes how a matched {@code functionName(...)} call should be replaced, specifying the end
   * position in the original SQL up to which text is replaced and the replacement SQL string.
   */
  public static final class FunctionCallReplacement {
    private final int replaceUntilPosition;
    private final String replacementSql;

    private FunctionCallReplacement(int replaceUntilPosition, String replacementSql) {
      this.replaceUntilPosition = replaceUntilPosition;
      this.replacementSql =
          Preconditions.checkNotNull(replacementSql, "Replacement SQL must not be null");
    }

    /** Replaces just the matched {@code functionName(...)} call with {@code replacementSql}. */
    public static FunctionCallReplacement replaceCall(
        FunctionCallMatch match, String replacementSql) {
      return new FunctionCallReplacement(match.getAfterCloseParenPosition(), replacementSql);
    }

    /**
     * Replaces from the start of {@code functionName} through {@code replaceUntilPosition} (for
     * example, up to the alias after a trailing {@code AS} clause) with {@code replacementSql}.
     */
    public static FunctionCallReplacement replaceThrough(
        int replaceUntilPosition, String replacementSql) {
      return new FunctionCallReplacement(replaceUntilPosition, replacementSql);
    }
  }

  /**
   * Represents a matched {@code functionName(...)} call and exposes stateful helpers backed by the
   * active {@link SimpleParser} instance.
   */
  public static final class FunctionCallMatch {
    private final SimpleParser parser;
    private final int openParenPosition;
    private final int afterCloseParenPosition;
    private final boolean hasCachedSingleComma;
    private final int cachedSingleCommaPosition;

    private FunctionCallMatch(
        SimpleParser parser,
        int openParenPosition,
        int afterCloseParenPosition,
        boolean hasCachedSingleComma,
        int cachedSingleCommaPosition) {
      this.parser = parser;
      this.openParenPosition = openParenPosition;
      this.afterCloseParenPosition = afterCloseParenPosition;
      this.hasCachedSingleComma = hasCachedSingleComma;
      this.cachedSingleCommaPosition = cachedSingleCommaPosition;
    }

    public int getAfterCloseParenPosition() {
      return afterCloseParenPosition;
    }

    /**
     * Returns {@code true} if the call has exactly two top-level arguments where the first is
     * non-empty and the second (trimmed of surrounding whitespace and comments) equals {@code
     * expectedSecondArg}.
     */
    public boolean hasTwoArgsWithSecondEqual(String expectedSecondArg) {
      if (hasCachedSingleComma) {
        return cachedSingleCommaPosition >= 0
            && parser.hasTwoArgsWithSecondEqualAtComma(
                openParenPosition,
                afterCloseParenPosition,
                cachedSingleCommaPosition,
                expectedSecondArg);
      }
      return parser.hasTwoArgsWithSecondEqual(
          openParenPosition, afterCloseParenPosition, expectedSecondArg);
    }

    /**
     * If the call is immediately followed by optional whitespace/comments and an {@code AS} alias
     * clause, returns the position right before the alias identifier; otherwise returns {@code -1}.
     */
    public int findAfterTrailingAs() {
      int originalPosition = parser.getPos();
      try {
        parser.setPos(afterCloseParenPosition);
        return parser.skipTrailingAs() ? parser.getPos() : -1;
      } finally {
        parser.setPos(originalPosition);
      }
    }
  }

  /**
   * Applies {@code replacer} only to unquoted, non-comment segments of {@code sql}, preserving
   * single/double/dollar-quoted strings and SQL comments verbatim so rewrites cannot alter string
   * literals or match across quote boundaries.
   */
  static String replaceOutsideLiteralsAndComments(String sql, UnaryOperator<String> replacer) {
    if (sql == null) {
      return null;
    }
    ProtectedSpans spans = ProtectedSpans.scan(sql);
    if (spans.isEmpty()) {
      return replacer.apply(sql);
    }
    StringBuilder result = new StringBuilder(sql.length());
    int unquotedStart = 0;
    for (int spanIndex = 0; spanIndex < spans.size(); spanIndex++) {
      int spanStart = spans.start(spanIndex);
      int spanEnd = spans.end(spanIndex);
      if (spanStart > unquotedStart) {
        result.append(replacer.apply(sql.substring(unquotedStart, spanStart)));
      }
      result.append(sql, spanStart, spanEnd);
      unquotedStart = spanEnd;
    }
    if (unquotedStart < sql.length()) {
      result.append(replacer.apply(sql.substring(unquotedStart)));
    }
    return result.toString();
  }

  /**
   * Returns {@code true} if any non-empty target in {@code targets} occurs completely outside
   * string literals, double-quoted identifiers, and SQL comments in {@code sql}.
   */
  static boolean containsAnyOutsideLiteralsAndComments(String sql, String... targets) {
    if (sql == null || targets == null || targets.length == 0) {
      return false;
    }
    int[] initialMatches = findInitialMatches(sql, targets);
    if (initialMatches == null) {
      return false;
    }
    return new UnquotedTargetScanner(sql, 0, targets, initialMatches).findFirstMatch() >= 0;
  }

  /**
   * Returns the index of the first occurrence of {@code target} in {@code sql} that lies completely
   * outside string literals, double-quoted identifiers, and SQL comments, or {@code -1} if none.
   */
  static int indexOfOutsideLiteralsAndComments(String sql, String target) {
    return indexOfOutsideLiteralsAndComments(sql, target, 0);
  }

  /**
   * Returns the index of the first occurrence of {@code target} in {@code sql} at or after {@code
   * fromIndex} that lies completely outside string literals, double-quoted identifiers, and SQL
   * comments, or {@code -1} if none.
   */
  static int indexOfOutsideLiteralsAndComments(String sql, String target, int fromIndex) {
    if (sql == null || target == null || target.isEmpty() || fromIndex >= sql.length()) {
      return -1;
    }
    int searchFrom = Math.max(0, fromIndex);
    int firstMatch = sql.indexOf(target, searchFrom);
    if (firstMatch < 0) {
      return -1;
    }
    return new UnquotedTargetScanner(sql, searchFrom, new String[] {target}, new int[] {firstMatch})
        .findFirstMatch();
  }

  /**
   * Returns the start index of the first match of {@code pattern} in {@code sql} that respects
   * string literal, double-quoted identifier, and SQL comment boundaries, or {@code -1} if none.
   */
  static int indexOfPatternRespectingLiteralsAndComments(Pattern pattern, String sql) {
    if (sql == null) {
      return -1;
    }
    Matcher matcher = createMatcher(pattern, sql);
    if (!matcher.find()) {
      return -1;
    }
    ProtectedSpans spans = ProtectedSpans.scan(sql);
    return findNextValidMatch(matcher, sql, spans) ? matcher.start() : -1;
  }

  /**
   * Replaces matches of {@code pattern} in {@code sql} while ensuring no match starts or ends
   * strictly inside a string literal, double-quoted identifier, or comment, and no match is wholly
   * contained inside one (or crosses from a leading quote/comment delimiter into a second
   * literal/comment).
   */
  static String replacePatternRespectingLiteralsAndComments(
      Pattern pattern, String sql, String replacement) {
    return replacePatternRespectingLiteralsAndComments(
            pattern, sql, () -> replacement, /* replaceEntireStatement= */ false)
        .y();
  }

  /**
   * Replaces matches of {@code pattern} in {@code sql} while respecting literal, quoted-identifier,
   * and comment boundaries. Returns {@code Tuple.of(true, replacedSql)} if at least one valid match
   * was replaced, or {@code Tuple.of(false, sql)} otherwise.
   */
  public static Tuple<Boolean, String> replacePatternRespectingLiteralsAndComments(
      Pattern pattern, String sql, Supplier<String> replacement, boolean replaceEntireStatement) {
    if (sql == null) {
      return Tuple.of(Boolean.FALSE, null);
    }
    Matcher matcher = createMatcher(pattern, sql);
    if (!matcher.find()) {
      return Tuple.of(Boolean.FALSE, sql);
    }
    ProtectedSpans spans = ProtectedSpans.scan(sql);
    if (spans.isEmpty()) {
      String replacementValue = replacement.get();
      return Tuple.of(
          Boolean.TRUE,
          replaceEntireStatement ? replacementValue : matcher.replaceAll(replacementValue));
    }

    String replacementValue = null;
    StringBuilder result = null;
    int lastAppended = 0;
    while (findNextValidMatch(matcher, sql, spans)) {
      if (replacementValue == null) {
        replacementValue = replacement.get();
      }
      if (replaceEntireStatement) {
        return Tuple.of(Boolean.TRUE, replacementValue);
      }
      if (result == null) {
        result = new StringBuilder(sql.length());
      }
      result.append(sql, lastAppended, matcher.start());
      appendExpandedReplacement(matcher, replacementValue, result);
      lastAppended = matcher.end();
      if (!matcher.find()) {
        break;
      }
    }
    if (result == null) {
      return Tuple.of(Boolean.FALSE, sql);
    }
    if (lastAppended < sql.length()) {
      result.append(sql, lastAppended, sql.length());
    }
    return Tuple.of(Boolean.TRUE, result.toString());
  }

  /**
   * Replaces calls to {@code functionName(...)} occurring outside string literals, double-quoted
   * identifiers, and SQL comments with {@code replacement}. Parentheses inside nested calls,
   * literals, and comments within the argument list are balanced properly.
   */
  static String replaceFunctionCall(
      String sql, String functionName, boolean caseInsensitive, String replacement) {
    return replaceFunctionCall(
        sql,
        functionName,
        caseInsensitive,
        match -> FunctionCallReplacement.replaceCall(match, replacement));
  }

  /**
   * Replaces calls to {@code functionName(...)} occurring outside string literals, double-quoted
   * identifiers, and SQL comments using {@code replacementSelector}, which receives a {@link
   * FunctionCallMatch} and returns a {@link FunctionCallReplacement}, or {@code null} to leave the
   * call untouched.
   */
  public static String replaceFunctionCall(
      String sql,
      String functionName,
      boolean caseInsensitive,
      FunctionCallReplacementSelector replacementSelector) {
    if (!mightContainFunctionCall(sql, functionName, caseInsensitive)) {
      return sql;
    }
    return new FunctionCallRewriter(sql, functionName, caseInsensitive, replacementSelector)
        .rewrite();
  }

  private static Matcher createMatcher(Pattern pattern, String sql) {
    Matcher matcher = pattern.matcher(sql);
    matcher.useTransparentBounds(true);
    matcher.useAnchoringBounds(false);
    return matcher;
  }

  /**
   * Validates the current match on {@code matcher} against {@code spans}, advancing {@code matcher}
   * past rejected spans until a valid match is positioned or no matches remain.
   */
  private static boolean findNextValidMatch(Matcher matcher, String sql, ProtectedSpans spans) {
    if (spans.isEmpty()) {
      return true;
    }
    while (true) {
      int nextSearchPosition = spans.validateMatch(matcher.start(), matcher.end());
      if (nextSearchPosition < 0) {
        return true;
      }
      if (nextSearchPosition >= sql.length()) {
        return false;
      }
      matcher.region(nextSearchPosition, sql.length());
      if (!matcher.find()) {
        return false;
      }
    }
  }

  private static void appendExpandedReplacement(
      Matcher matcher, String replacement, StringBuilder result) {
    if (replacement.indexOf('\\') < 0 && replacement.indexOf('$') < 0) {
      result.append(replacement);
      return;
    }
    int cursor = 0;
    while (cursor < replacement.length()) {
      char currentChar = replacement.charAt(cursor);
      if (currentChar == '\\') {
        cursor = appendEscapedCharacter(replacement, cursor, result);
      } else if (currentChar == '$') {
        cursor = appendGroupReference(matcher, replacement, cursor, result);
      } else {
        result.append(currentChar);
        cursor++;
      }
    }
  }

  private static int appendEscapedCharacter(String replacement, int cursor, StringBuilder result) {
    int escapedIndex = cursor + 1;
    if (escapedIndex >= replacement.length()) {
      throw new IllegalArgumentException("character to be escaped is missing");
    }
    result.append(replacement.charAt(escapedIndex));
    return escapedIndex + 1;
  }

  private static int appendGroupReference(
      Matcher matcher, String replacement, int cursor, StringBuilder result) {
    int referenceStart = cursor + 1;
    if (referenceStart >= replacement.length()) {
      throw new IllegalArgumentException("Illegal group reference: group index is missing");
    }
    char nextChar = replacement.charAt(referenceStart);
    if (nextChar == '{') {
      return appendNamedGroupReference(matcher, replacement, referenceStart, result);
    }
    if (nextChar >= '0' && nextChar <= '9') {
      return appendNumberedGroupReference(matcher, replacement, referenceStart, result);
    }
    throw new IllegalArgumentException("Illegal group reference");
  }

  private static int appendNamedGroupReference(
      Matcher matcher, String replacement, int openBraceIndex, StringBuilder result) {
    int closingBrace = replacement.indexOf('}', openBraceIndex + 1);
    if (closingBrace < 0) {
      throw new IllegalArgumentException("named capturing group is missing trailing '}'");
    }
    String groupName = replacement.substring(openBraceIndex + 1, closingBrace);
    String groupValue = matcher.group(groupName);
    if (groupValue != null) {
      result.append(groupValue);
    }
    return closingBrace + 1;
  }

  private static int appendNumberedGroupReference(
      Matcher matcher, String replacement, int firstDigitIndex, StringBuilder result) {
    int groupIndex = replacement.charAt(firstDigitIndex) - '0';
    int cursor = firstDigitIndex + 1;
    while (cursor < replacement.length()) {
      int nextDigit = replacement.charAt(cursor) - '0';
      if (nextDigit < 0 || nextDigit > 9) {
        break;
      }
      int candidateIndex = groupIndex * 10 + nextDigit;
      if (matcher.groupCount() < candidateIndex) {
        break;
      }
      groupIndex = candidateIndex;
      cursor++;
    }
    String groupValue = matcher.group(groupIndex);
    if (groupValue != null) {
      result.append(groupValue);
    }
    return cursor;
  }

  private static boolean mightContainFunctionCall(
      String sql, String functionName, boolean caseInsensitive) {
    if (sql == null
        || functionName == null
        || functionName.isEmpty()
        || sql.length() < functionName.length() + 2) {
      return false;
    }
    return caseInsensitive ? containsIgnoreCase(sql, functionName) : sql.contains(functionName);
  }

  private static boolean containsIgnoreCase(String haystack, String needle) {
    int needleLength = needle.length();
    int maxStart = haystack.length() - needleLength;
    char firstLower = Character.toLowerCase(needle.charAt(0));
    char firstUpper = Character.toUpperCase(needle.charAt(0));
    for (int index = 0; index <= maxStart; index++) {
      char currentChar = haystack.charAt(index);
      if ((currentChar == firstLower || currentChar == firstUpper)
          && haystack.regionMatches(true, index, needle, 0, needleLength)) {
        return true;
      }
    }
    return false;
  }

  @Nullable
  private static int[] findInitialMatches(String sql, String[] targets) {
    int[] nextMatches = null;
    for (int targetIndex = 0; targetIndex < targets.length; targetIndex++) {
      String target = targets[targetIndex];
      if (target == null || target.isEmpty()) {
        continue;
      }
      int matchIndex = sql.indexOf(target);
      if (matchIndex >= 0) {
        if (nextMatches == null) {
          nextMatches = new int[targets.length];
          Arrays.fill(nextMatches, -1);
        }
        nextMatches[targetIndex] = matchIndex;
      }
    }
    return nextMatches;
  }

  /**
   * Sorted, non-overlapping {@code [start, end)} offsets of string literals, double-quoted
   * identifiers, dollar-quoted strings, and SQL comments in a SQL string.
   */
  private static final class ProtectedSpans {
    private static final ProtectedSpans EMPTY = new ProtectedSpans(new int[0]);

    private final int[] offsets;

    private ProtectedSpans(int[] offsets) {
      this.offsets = offsets;
    }

    static ProtectedSpans scan(String sql) {
      if (Strings.isNullOrEmpty(sql)) {
        return EMPTY;
      }
      SimpleParser parser = new SimpleParser(sql);
      int[] offsets = EMPTY.offsets;
      int count = 0;
      while (parser.getPos() < sql.length()) {
        int positionBefore = parser.getPos();
        if (parser.advanceIfCommentOrLiteral()) {
          if (count == offsets.length) {
            offsets = Arrays.copyOf(offsets, offsets.length == 0 ? 8 : offsets.length * 2);
          }
          offsets[count++] = positionBefore;
          offsets[count++] = parser.getPos();
        } else {
          parser.setPos(positionBefore + 1);
        }
      }
      if (count == 0) {
        return EMPTY;
      }
      return new ProtectedSpans(count == offsets.length ? offsets : Arrays.copyOf(offsets, count));
    }

    boolean isEmpty() {
      return offsets.length == 0;
    }

    int size() {
      return offsets.length / 2;
    }

    int start(int spanIndex) {
      return offsets[spanIndex * 2];
    }

    int end(int spanIndex) {
      return offsets[spanIndex * 2 + 1];
    }

    /**
     * Validates {@code [matchStart, matchEnd)} against these spans. Returns {@code -1} if valid, or
     * the next search position ({@code > matchStart}) if invalid.
     */
    int validateMatch(int matchStart, int matchEnd) {
      int spanIndex = findFirstSpanEndingAfter(matchStart);
      if (spanIndex >= size() || start(spanIndex) >= matchEnd) {
        return -1;
      }
      int spanStart = start(spanIndex);
      int spanEnd = end(spanIndex);
      if (spanStart < matchStart) {
        // Match starts strictly inside a literal/comment; jump past it.
        return spanEnd;
      }
      if (spanStart == matchStart) {
        // Match starts at a literal/comment delimiter: reject if wholly contained inside that span
        // or if it crosses into a second literal/comment.
        if (matchEnd <= spanEnd || (spanIndex + 1 < size() && start(spanIndex + 1) < matchEnd)) {
          return spanEnd;
        }
        return -1;
      }
      // Match starts in unquoted SQL: reject if it ends strictly inside any overlapped span.
      for (int index = spanIndex; index < size() && start(index) < matchEnd; index++) {
        if (matchEnd < end(index)) {
          return end(index);
        }
      }
      return -1;
    }

    private int findFirstSpanEndingAfter(int position) {
      int low = 0;
      int high = size();
      while (low < high) {
        int mid = (low + high) >>> 1;
        if (end(mid) <= position) {
          low = mid + 1;
        } else {
          high = mid;
        }
      }
      return low;
    }
  }

  /**
   * Single-pass {@code O(N)} scanner that finds the earliest occurrence of any target string lying
   * completely outside string literals, double-quoted identifiers, and SQL comments.
   */
  private static final class UnquotedTargetScanner {
    private final String sql;
    private final int searchFrom;
    private final String[] targets;
    private final int[] nextMatches;
    private int earliestMatch;

    private UnquotedTargetScanner(
        String sql, int searchFrom, String[] targets, int[] initialMatches) {
      this.sql = sql;
      this.searchFrom = searchFrom;
      this.targets = targets;
      this.nextMatches = initialMatches;
      this.earliestMatch = computeEarliestMatch();
    }

    int findFirstMatch() {
      if (earliestMatch < 0) {
        return -1;
      }
      SimpleParser parser = new SimpleParser(sql);
      int unquotedStart = 0;
      while (parser.getPos() < sql.length()) {
        int positionBefore = parser.getPos();
        if (parser.advanceIfCommentOrLiteral()) {
          int found = findMatchInGap(unquotedStart, positionBefore);
          if (found >= 0 || earliestMatch < 0) {
            return found;
          }
          unquotedStart = parser.getPos();
          advancePast(unquotedStart);
          if (earliestMatch < 0) {
            return -1;
          }
        } else {
          parser.setPos(positionBefore + 1);
        }
      }
      return findMatchInGap(unquotedStart, sql.length());
    }

    private int findMatchInGap(int unquotedStart, int unquotedEnd) {
      if (unquotedEnd <= unquotedStart
          || unquotedEnd <= searchFrom
          || earliestMatch >= unquotedEnd) {
        return -1;
      }
      int rangeStart = Math.max(unquotedStart, searchFrom);
      int bestMatch = -1;
      for (int index = 0; index < targets.length; index++) {
        int matchIndex = nextMatches[index];
        if (matchIndex < 0) {
          continue;
        }
        String target = targets[index];
        if (matchIndex < rangeStart) {
          matchIndex = sql.indexOf(target, rangeStart);
          nextMatches[index] = matchIndex;
        }
        if (matchIndex >= 0
            && matchIndex + target.length() <= unquotedEnd
            && (bestMatch < 0 || matchIndex < bestMatch)) {
          bestMatch = matchIndex;
        }
      }
      if (bestMatch < 0) {
        earliestMatch = computeEarliestMatch();
      }
      return bestMatch;
    }

    private void advancePast(int position) {
      if (earliestMatch >= position) {
        return;
      }
      int fromIndex = Math.max(position, searchFrom);
      for (int index = 0; index < targets.length; index++) {
        if (nextMatches[index] >= 0 && nextMatches[index] < fromIndex) {
          nextMatches[index] = sql.indexOf(targets[index], fromIndex);
        }
      }
      earliestMatch = computeEarliestMatch();
    }

    private int computeEarliestMatch() {
      int earliest = -1;
      for (int matchIndex : nextMatches) {
        if (matchIndex >= 0 && (earliest < 0 || matchIndex < earliest)) {
          earliest = matchIndex;
        }
      }
      return earliest;
    }
  }

  /**
   * Single-pass {@code O(N)} rewriter for {@code functionName(...)} calls outside string literals,
   * double-quoted identifiers, and SQL comments.
   */
  private static final class FunctionCallRewriter {
    private final String sql;
    private final String functionName;
    private final boolean caseInsensitive;
    private final FunctionCallReplacementSelector replacementSelector;
    private final SimpleParser parser;
    private ParenSpanCache parenCache;
    private boolean precededByDot;
    private StringBuilder result;
    private int lastAppended;

    private FunctionCallRewriter(
        String sql,
        String functionName,
        boolean caseInsensitive,
        FunctionCallReplacementSelector replacementSelector) {
      this.sql = sql;
      this.functionName = functionName;
      this.caseInsensitive = caseInsensitive;
      this.replacementSelector = replacementSelector;
      this.parser = new SimpleParser(sql);
    }

    String rewrite() {
      while (parser.getPos() < sql.length()) {
        int positionBefore = parser.getPos();
        if (skipCommentOrLiteral(positionBefore)) {
          continue;
        }
        int openParenPosition = findFunctionCallOpenParen(positionBefore);
        if (openParenPosition < 0) {
          advancePastNonCallChar(positionBefore);
          continue;
        }
        if (!rewriteOrSkipCall(positionBefore, openParenPosition)) {
          break;
        }
      }
      if (result == null) {
        return sql;
      }
      if (lastAppended < sql.length()) {
        result.append(sql, lastAppended, sql.length());
      }
      return result.toString();
    }

    private boolean skipCommentOrLiteral(int positionBefore) {
      if (!parser.advanceIfCommentOrLiteral()) {
        return false;
      }
      char startChar = sql.charAt(positionBefore);
      if (startChar != '-' && startChar != '/') {
        precededByDot = false;
      }
      return true;
    }

    private void advancePastNonCallChar(int position) {
      char currentChar = sql.charAt(position);
      if (!Character.isWhitespace(currentChar)) {
        precededByDot = currentChar == '.';
      }
      parser.setPos(position + 1);
    }

    private int findFunctionCallOpenParen(int position) {
      if (!isFunctionNameAt(position)) {
        return -1;
      }
      parser.setPos(position + functionName.length());
      parser.skipWhitespaces();
      int scanPosition = parser.getPos();
      return scanPosition < sql.length() && sql.charAt(scanPosition) == '(' ? scanPosition : -1;
    }

    private boolean isFunctionNameAt(int position) {
      if (precededByDot || position + functionName.length() > sql.length()) {
        return false;
      }
      if (position > 0 && SimpleParser.isValidIdentifierChar(sql.charAt(position - 1))) {
        return false;
      }
      return sql.regionMatches(caseInsensitive, position, functionName, 0, functionName.length());
    }

    private boolean rewriteOrSkipCall(int functionStart, int openParenPosition) {
      FunctionCallMatch match = createMatch(openParenPosition);
      if (match == null) {
        return false;
      }
      FunctionCallReplacement replacement = replacementSelector.select(match);
      if (replacement == null) {
        markIgnoredCall(openParenPosition, match.getAfterCloseParenPosition());
        return true;
      }
      appendReplacement(functionStart, match.getAfterCloseParenPosition(), replacement);
      return true;
    }

    @Nullable
    private FunctionCallMatch createMatch(int openParenPosition) {
      int cachedIndex =
          parenCache == null ? -1 : parenCache.findEntryInIgnoredSpan(parser, openParenPosition);
      if (cachedIndex >= 0) {
        return new FunctionCallMatch(
            parser,
            openParenPosition,
            parenCache.afterCloseParenPosition(cachedIndex),
            true,
            parenCache.singleCommaPosition(cachedIndex));
      }
      parser.setPos(openParenPosition);
      if (!parser.skipToMatchingCloseParen()) {
        // Unclosed '(' reaches EOF; stop scanning to remain O(N) on invalid SQL.
        return null;
      }
      return new FunctionCallMatch(parser, openParenPosition, parser.getPos(), false, -1);
    }

    private void markIgnoredCall(int openParenPosition, int afterCloseParenPosition) {
      if (parenCache == null) {
        parenCache = new ParenSpanCache();
      }
      parenCache.markIgnoredCall(openParenPosition, afterCloseParenPosition);
      parser.setPos(openParenPosition + 1);
      precededByDot = false;
    }

    private void appendReplacement(
        int functionStart, int afterCloseParenPosition, FunctionCallReplacement replacement) {
      int replaceUntilPosition =
          validateReplaceUntilPosition(replacement.replaceUntilPosition, afterCloseParenPosition);
      if (result == null) {
        result = new StringBuilder(sql.length());
      }
      result.append(sql, lastAppended, functionStart);
      result.append(replacement.replacementSql);
      lastAppended = replaceUntilPosition;
      parser.setPos(replaceUntilPosition);
      precededByDot = false;
    }

    private int validateReplaceUntilPosition(
        int replaceUntilPosition, int afterCloseParenPosition) {
      if (replaceUntilPosition < afterCloseParenPosition || replaceUntilPosition > sql.length()) {
        throw new IllegalArgumentException(
            "Invalid replaceUntilPosition: "
                + replaceUntilPosition
                + " (afterCloseParen="
                + afterCloseParenPosition
                + ")");
      }
      return replaceUntilPosition;
    }
  }

  /**
   * Pre-ordered index of balanced parentheses within an ignored outer function call span, keeping
   * nested call scanning and single-comma checks {@code O(N)} in worst-case nesting depth.
   */
  private static final class ParenSpanCache {
    private static final int INITIAL_CAPACITY = 16;

    private int ignoredSpanStart = -1;
    private int ignoredSpanEnd = -1;
    private int rangeStart = -1;
    private int rangeEnd = -1;
    private int count;
    private int cursor;
    private int[] openPositions = new int[0];
    private int[] afterClosePositions = new int[0];
    private int[] singleCommaPositions = new int[0];

    private int[] stackEntryIndices = new int[0];
    private int[] stackCommaCounts = new int[0];
    private int[] stackFirstCommaPositions = new int[0];

    void markIgnoredCall(int openParenPosition, int afterCloseParenPosition) {
      if (openParenPosition < ignoredSpanStart || openParenPosition >= ignoredSpanEnd) {
        ignoredSpanStart = openParenPosition + 1;
        ignoredSpanEnd = afterCloseParenPosition - 1;
      }
    }

    int findEntryInIgnoredSpan(SimpleParser parser, int openParenPosition) {
      if (openParenPosition < ignoredSpanStart || openParenPosition >= ignoredSpanEnd) {
        return -1;
      }
      if (!covers(openParenPosition)) {
        scanBalancedSpan(parser, ignoredSpanStart, ignoredSpanEnd);
      }
      return findIndex(openParenPosition);
    }

    private boolean covers(int openParenPosition) {
      return openParenPosition >= rangeStart && openParenPosition < rangeEnd;
    }

    private void scanBalancedSpan(SimpleParser parser, int spanStart, int spanEnd) {
      rangeStart = spanStart;
      rangeEnd = spanEnd;
      count = 0;
      cursor = 0;
      String sql = parser.getSql();
      int originalPosition = parser.getPos();
      try {
        parser.setPos(spanStart);
        int stackDepth = 0;
        while (parser.getPos() < spanEnd) {
          if (parser.advanceIfCommentOrLiteral()) {
            continue;
          }
          int currentPosition = parser.getPos();
          char currentChar = sql.charAt(currentPosition);
          if (currentChar == '(') {
            stackDepth = pushOpenParen(currentPosition, stackDepth);
          } else if (currentChar == ',' && stackDepth > 0) {
            recordComma(stackDepth - 1, currentPosition);
          } else if (currentChar == ')' && stackDepth > 0) {
            stackDepth = popCloseParen(stackDepth, currentPosition);
          }
          parser.setPos(currentPosition + 1);
        }
      } finally {
        parser.setPos(originalPosition);
      }
    }

    private int pushOpenParen(int openParenPosition, int stackDepth) {
      ensureEntryCapacity(count + 1);
      ensureStackCapacity(stackDepth + 1);
      int entryIndex = count++;
      openPositions[entryIndex] = openParenPosition;
      stackEntryIndices[stackDepth] = entryIndex;
      stackCommaCounts[stackDepth] = 0;
      stackFirstCommaPositions[stackDepth] = -1;
      return stackDepth + 1;
    }

    private void recordComma(int top, int commaPosition) {
      stackCommaCounts[top]++;
      if (stackCommaCounts[top] == 1) {
        stackFirstCommaPositions[top] = commaPosition;
      }
    }

    private int popCloseParen(int stackDepth, int closeParenPosition) {
      int top = stackDepth - 1;
      int entryIndex = stackEntryIndices[top];
      afterClosePositions[entryIndex] = closeParenPosition + 1;
      singleCommaPositions[entryIndex] =
          stackCommaCounts[top] == 1 ? stackFirstCommaPositions[top] : -1;
      return top;
    }

    private int findIndex(int openParenPosition) {
      while (cursor < count && openPositions[cursor] < openParenPosition) {
        cursor++;
      }
      return cursor < count && openPositions[cursor] == openParenPosition ? cursor : -1;
    }

    int afterCloseParenPosition(int entryIndex) {
      return afterClosePositions[entryIndex];
    }

    int singleCommaPosition(int entryIndex) {
      return singleCommaPositions[entryIndex];
    }

    private void ensureEntryCapacity(int requiredCapacity) {
      if (requiredCapacity <= openPositions.length) {
        return;
      }
      int nextCapacity = growCapacity(openPositions.length, requiredCapacity);
      openPositions = Arrays.copyOf(openPositions, nextCapacity);
      afterClosePositions = Arrays.copyOf(afterClosePositions, nextCapacity);
      singleCommaPositions = Arrays.copyOf(singleCommaPositions, nextCapacity);
    }

    private void ensureStackCapacity(int requiredCapacity) {
      if (requiredCapacity <= stackEntryIndices.length) {
        return;
      }
      int nextCapacity = growCapacity(stackEntryIndices.length, requiredCapacity);
      stackEntryIndices = Arrays.copyOf(stackEntryIndices, nextCapacity);
      stackCommaCounts = Arrays.copyOf(stackCommaCounts, nextCapacity);
      stackFirstCommaPositions = Arrays.copyOf(stackFirstCommaPositions, nextCapacity);
    }

    private static int growCapacity(int currentLength, int requiredCapacity) {
      int grown = currentLength == 0 ? INITIAL_CAPACITY : currentLength * 2;
      return Math.max(grown, requiredCapacity);
    }
  }
}
