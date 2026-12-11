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

package com.google.cloud.spanner.pgadapter.statements;

import com.google.api.core.InternalApi;
import com.google.cloud.spanner.Statement;
import com.google.cloud.spanner.Value;
import com.google.cloud.spanner.pgadapter.error.PGExceptionFactory;
import com.google.cloud.spanner.pgadapter.error.SQLState;
import com.google.cloud.spanner.pgadapter.parsers.ArrayLiteralParser;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.collect.ImmutableList;
import java.nio.CharBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.apache.commons.text.StringEscapeUtils;

/** A very simple parser that can interpret SQL statements to find specific parts in the string. */
@InternalApi
public class SimpleParser {
  private static final char STATEMENT_DELIMITER = ';';
  private static final char SINGLE_QUOTE = '\'';
  private static final char DOUBLE_QUOTE = '"';
  private static final char HYPHEN = '-';
  private static final char SLASH = '/';
  private static final char ASTERISK = '*';
  private static final char DOLLAR = '$';

  /** Name of table or index. */
  static class TableOrIndexName {
    /** Schema is an optional schema name prefix. */
    final String schema;

    /** Name is the actual object name. */
    final String name;

    /**
     * Parses an unquoted, qualified identifier. Use this to quickly parse strings like 'foo' and
     * 'foo.bar' as an identifier.
     */
    static TableOrIndexName parse(String qualifiedName) {
      SimpleParser parser = new SimpleParser(qualifiedName);
      TableOrIndexName result = parser.readTableOrIndexName();
      if (result == null || parser.hasMoreTokens()) {
        throw new IllegalArgumentException("Invalid identifier: " + qualifiedName);
      }
      return result;
    }

    static TableOrIndexName of(String name) {
      return new TableOrIndexName(name);
    }

    static TableOrIndexName of(String schema, String name) {
      return new TableOrIndexName(schema, name);
    }

    TableOrIndexName(String name) {
      this.schema = null;
      this.name = name;
    }

    TableOrIndexName(String schema, String name) {
      this.schema = schema;
      this.name = name;
    }

    public String getUnquotedSchema() {
      return unquoteOrFoldIdentifier(this.schema);
    }

    public String getUnquotedName() {
      return unquoteOrFoldIdentifier(this.name);
    }

    public String getUnquotedQualifiedName() {
      if (schema == null) {
        return getUnquotedName();
      }
      return getUnquotedSchema() + "." + getUnquotedName();
    }

    @Override
    public String toString() {
      if (schema == null) {
        return name;
      }
      return schema + "." + name;
    }

    @Override
    public boolean equals(Object o) {
      if (!(o instanceof TableOrIndexName)) {
        return false;
      }
      TableOrIndexName other = (TableOrIndexName) o;
      return Objects.equals(
              unquoteOrFoldIdentifier(this.schema), unquoteOrFoldIdentifier(other.schema))
          && Objects.equals(
              unquoteOrFoldIdentifier(this.name), unquoteOrFoldIdentifier(other.name));
    }

    @Override
    public int hashCode() {
      return Objects.hash(unquoteOrFoldIdentifier(this.schema), unquoteOrFoldIdentifier(this.name));
    }
  }

  static class TypeDefinition {
    final String name;
    final int length;
    final int scale;
    final boolean array;

    TypeDefinition(String name, int length, int scale, boolean array) {
      this.name = name;
      this.length = length;
      this.scale = scale;
      this.array = array;
    }

    String getNameAndArrayBrackets() {
      return array ? name + "[]" : name;
    }
  }

  static class QuotedString {
    final boolean escaped;
    final char quote;
    final String rawValue;
    private String value;

    QuotedString(boolean escaped, char quote, String rawValue) {
      this.escaped = escaped;
      this.quote = quote;
      this.rawValue = rawValue;
    }

    String getValue() {
      if (this.value == null) {
        this.value =
            this.escaped
                ? unescapeQuotedStringValue(this.rawValue, this.quote)
                : quotedStringValue(this.rawValue, this.quote);
      }
      return this.value;
    }

    static String quotedStringValue(String quotedString, char quoteChar) {
      if (quotedString.length() < 2
          || quotedString.charAt(0) != quoteChar
          || quotedString.charAt(quotedString.length() - 1) != quoteChar) {
        throw PGExceptionFactory.newPGException(
            quotedString + " is not a valid string", SQLState.SyntaxError);
      }
      String doubleQuotes = String.valueOf(quoteChar) + quoteChar;
      String singleQuote = String.valueOf(quoteChar);
      return quotedString
          .substring(1, quotedString.length() - 1)
          .replace(doubleQuotes, singleQuote);
    }

    static String unescapeQuotedStringValue(String quotedString, char quoteChar) {
      if (quotedString.length() < 2
          || quotedString.charAt(0) != quoteChar
          || quotedString.charAt(quotedString.length() - 1) != quoteChar) {
        throw PGExceptionFactory.newPGException(
            quotedString + " is not a valid string", SQLState.SyntaxError);
      }
      if (quotedString.startsWith(quoteChar + "\\x")) {
        throw PGExceptionFactory.newPGException(
            "PGAdapter does not support hexadecimal byte values in string literals",
            SQLState.SyntaxError);
      }
      String result =
          StringEscapeUtils.unescapeJava(quotedString.substring(1, quotedString.length() - 1));
      String doubleQuotes = String.valueOf(quoteChar) + quoteChar;
      String singleQuote = String.valueOf(quoteChar);
      return result.replace(doubleQuotes, singleQuote);
    }
  }

  static String unquoteOrFoldIdentifier(String identifier) {
    if (Strings.isNullOrEmpty(identifier)) {
      return null;
    }
    if (identifier.charAt(0) == '"'
        && identifier.charAt(identifier.length() - 1) == '"'
        && identifier.length() > 1) {
      return identifier.substring(1, identifier.length() - 1);
    }
    return identifier.toLowerCase();
  }

  static Statement copyStatement(Statement original, String sql) {
    Statement.Builder builder = Statement.newBuilder(sql);
    Map<String, Value> parameters = original.getParameters();
    for (Entry<String, Value> param : parameters.entrySet()) {
      builder.bind(param.getKey()).to(param.getValue());
    }
    return builder.build();
  }

  /**
   * Replaces any 'for update' clause with a LOCK_SCANNED_RANGES=exclusive hint and/or removes any
   * 'of table1[, table2[,...]]' clauses. This method only replaces the 'for update' clause if it
   * fulfills these criteria:
   *
   * <ol>
   *   <li>The 'for update' clause is on the outermost expression
   *   <li>The clause does not include NOWAIT or SKIP LOCKED
   *   <li>The clause does not use any other lock mode than 'UPDATE'
   * </ol>
   *
   * Any 'OF table_name[, ...]' clauses in the expression are ignored.
   */
  static Statement replaceForUpdate(
      Statement statement, String lowerCaseSql, boolean replaceWithHint) {
    // If there is no 'for' clause, then we know that we don't have to analyze any further.
    if (!lowerCaseSql.contains("for")) {
      return statement;
    }
    SimpleParser parser = new SimpleParser(statement.getSql());
    parser.parseExpressionUntilKeyword(ImmutableList.of("for"), true, false, false);
    if (parser.pos >= parser.getSql().length()) {
      return statement;
    }
    int startPos = parser.pos;
    if (!replaceWithHint
        && parser.eatKeyword("for", "no", "key", "update")
        && !parser.hasMoreTokens()) {
      // Replace FOR NO KEY UPDATE with FOR UPDATE.
      return statement.withReplacedSql(statement.getSql().substring(0, startPos) + " for update");
    }
    parser.pos = startPos;
    if (parser.eatKeyword("for") && parser.eatKeyword("update")) {
      if (!replaceWithHint) {
        startPos = parser.pos;
      }
      int endPos = parser.pos;
      // Skip 'of table1[, table2[, ...]] clauses
      if (parser.eatKeyword("of")) {
        List<TableOrIndexName> tables = parser.readTableList();
        if (tables.isEmpty()) {
          return statement;
        }
        endPos = parser.pos;
      } else if (!replaceWithHint) {
        // Stop here if the statement does not contain an 'of table' clause.
        return statement;
      }
      // 'nowait' and 'skip locked' clauses are not supported.
      if (parser.eatKeyword("nowait") || parser.eatKeyword("skip")) {
        return statement;
      }
      if (parser.hasMoreTokens()) {
        return statement;
      }
      // This is a simple 'for update' clause. Replace it with a 'LOCK_SCANNED_RANGES=exclusive'
      // hint and/or remove the 'of table' clause.
      if (replaceWithHint) {
        return statement.withReplacedSql(
            "/*@ LOCK_SCANNED_RANGES=exclusive */"
                + statement.getSql().substring(0, startPos)
                + statement.getSql().substring(endPos));
      } else {
        return statement.withReplacedSql(
            statement.getSql().substring(0, startPos) + statement.getSql().substring(endPos));
      }
    }
    return statement;
  }

  /**
   * Adds a LIMIT clause to the given statement if the statement contains a parameterized OFFSET
   * clause and no LIMIT clause.
   */
  static Statement addLimitIfParameterizedOffset(Statement statement, String lowerCaseSql) {
    // If there is no offset clause, then we know that we don't have to analyze any further.
    if (!lowerCaseSql.contains("offset")) {
      return statement;
    }
    SimpleParser parser = new SimpleParser(statement.getSql());
    parser.parseExpressionUntilKeyword(ImmutableList.of("limit", "offset"), true, false, false);
    if (parser.pos >= parser.getSql().length()) {
      return statement;
    }
    if (parser.eatKeyword("limit")) {
      // If the statement contains a LIMIT clause, then we're OK.
      return statement;
    }
    String parameter;
    if (parser.eatKeyword("offset") && (parameter = parser.readQueryParameter()) != null) {
      // Check if we have a LIMIT clause after the OFFSET clause.
      if (parser.peekKeyword("limit")) {
        return statement;
      }
      // This is probably an invalid query. Do not modify it to prevent the user getting an error
      // message for a query that they did not write.
      if (parser.hasMoreTokens()) {
        return statement;
      }
      // The statement contains an OFFSET clause using a query parameter and no LIMIT clause.
      // Append a LIMIT clause equal to Long.MAX_VALUE / 2.
      // We could also calculate it based on the actual OFFSET value, but that would make the
      // query more prone to cache misses. Also, adding the LIMIT clause with a query parameter
      // would structurally change the query, something that we also don't want.
      long limit = Long.MAX_VALUE / 2;
      return copyStatement(
          statement,
          parser.sql.substring(0, parser.pos)
              + " limit "
              + limit
              + parser.sql.substring(parser.pos));
    }
    return statement;
  }

  private String sql;
  private int pos;

  SimpleParser(String sql) {
    this.sql = sql;
  }

  String getSql() {
    return sql;
  }

  void setSql(String sql) {
    this.sql = sql;
  }

  int getPos() {
    return pos;
  }

  void setPos(int pos) {
    this.pos = pos;
  }

  public static boolean isEmpty(String sql) {
    SimpleParser parser = new SimpleParser(sql);
    return !parser.hasMoreTokens();
  }

  /** Returns the command tag of the given SQL string */
  public static String parseCommand(String sql) {
    SimpleParser parser = new SimpleParser(sql);
    parser.skipOpeningParentheses();
    if (parser.eatKeyword("with")) {
      parser.eatKeyword("recursive");
      do {
        if (!parser.skipCommonTableExpression()) {
          // Return WITH as the command tag if we encounter an invalid CTE. This is for safety, as
          // the chances that we encounter an invalid CTE is a lot larger than encountering any
          // other statement without a logical first keyword.
          return "WITH";
        }
      } while (parser.eatToken(","));
      parser.skipOpeningParentheses();
    }
    CharSequence keyword = parser.readKeyword();
    if (keyword.length() == 0) {
      parser.setPos(0);
      parser.skipOpeningParentheses();
      keyword = parser.readKeyword();
    }
    return keyword.toString().toUpperCase();
  }

  /** Returns true if the given sql string is the given command. */
  public static boolean isCommand(String command, String query) {
    Preconditions.checkNotNull(command);
    Preconditions.checkNotNull(query);
    SimpleParser parser = new SimpleParser(query);
    parser.skipOpeningParentheses();
    return parser.peekKeyword(command);
  }

  public static boolean isCommand(ImmutableList<String> commands, String query) {
    Preconditions.checkNotNull(commands);
    Preconditions.checkNotNull(query);
    SimpleParser parser = new SimpleParser(query);
    parser.skipOpeningParentheses();
    for (String command : commands) {
      if (!parser.eatKeyword(command)) {
        return false;
      }
    }
    return true;
  }

  public static List<String> readArrayLiteral(String expression) {
    return ArrayLiteralParser.readArrayLiteral(expression);
  }

  /**
   * Splits the given sql string into multiple sql statements. A semi-colon (;) indicates the end of
   * a statement.
   */
  ImmutableList<String> splitStatements() {
    // First check trivial cases with only one statement.
    int firstIndexOfDelimiter = sql.indexOf(STATEMENT_DELIMITER);
    if (firstIndexOfDelimiter == -1) {
      return ImmutableList.of(sql);
    }
    if (firstIndexOfDelimiter == sql.length() - 1) {
      return ImmutableList.of(sql.substring(0, sql.length() - 1));
    }

    ImmutableList.Builder<String> builder = ImmutableList.builder();
    int lastFoundSeparatorPos = 0;
    while (skipCommentsAndLiterals() && pos < sql.length()) {
      if (sql.charAt(pos) == STATEMENT_DELIMITER) {
        String stmt = sql.substring(lastFoundSeparatorPos, pos).trim();
        builder.add(stmt);
        lastFoundSeparatorPos = pos + 1;
      }
      pos++;
    }

    if (lastFoundSeparatorPos < sql.length()) {
      String trimmed = sql.substring(lastFoundSeparatorPos).trim();
      if (trimmed.length() > 0) {
        builder.add(trimmed);
      }
    }
    return builder.build();
  }

  boolean skipCommonTableExpression() {
    if (readIdentifierPart() == null) {
      return false;
    }
    if (eatToken("(")) {
      List<String> columnNames = parseExpressionList();
      if (columnNames == null || columnNames.isEmpty()) {
        return false;
      }
      if (!eatToken(")")) {
        return false;
      }
    }
    if (!eatKeyword("as")) {
      return false;
    }
    eatKeyword("not");
    eatKeyword("materialized");
    if (!eatToken("(")) {
      return false;
    }
    // Parse the CTE query expression until the matching closing parenthesis of 'AS (...)'.
    // Do not stop at commas, as the CTE query may contain comma-separated expressions or columns.
    parseExpressionUntilKeyword(
        ImmutableList.of(),
        /* sameParensLevelAsStart= */ false,
        /* stopAtEndOfExpression= */ true,
        /* stopAtComma= */ false);
    if (!eatToken(")")) {
      return false;
    }
    return true;
  }

  List<String> parseExpressionList() {
    return parseExpressionListUntilKeyword(null, false);
  }

  List<String> parseExpressionListUntilKeyword(
      @Nullable String keyword, boolean sameParensLevelAsStart) {
    skipWhitespaces();
    List<String> result = new ArrayList<>();
    int start = pos;
    while (pos < sql.length()) {
      String expression =
          parseExpressionUntilKeyword(
              keyword == null ? ImmutableList.of() : ImmutableList.of(keyword),
              sameParensLevelAsStart,
              true);
      if (expression == null) {
        return null;
      }
      result.add(expression);
      if (!eatToken(",")) {
        break;
      }
    }
    if (start == pos) {
      return null;
    }
    return result;
  }

  String parseExpression() {
    return parseExpressionUntilKeyword(ImmutableList.of());
  }

  String parseExpressionUntilKeyword(ImmutableList<String> keywords) {
    return parseExpressionUntilKeyword(keywords, false, true);
  }

  String parseExpressionUntilKeyword(
      ImmutableList<String> keywords,
      boolean sameParensLevelAsStart,
      boolean stopAtEndOfExpression) {
    return parseExpressionUntilKeyword(
        keywords, sameParensLevelAsStart, stopAtEndOfExpression, true);
  }

  String parseExpressionUntilKeyword(
      ImmutableList<String> keywords,
      boolean sameParensLevelAsStart,
      boolean stopAtEndOfExpression,
      boolean stopAtComma) {
    skipWhitespaces();
    int start = pos;
    boolean valid;
    int parens = 0;
    while ((valid = skipCommentsAndLiterals()) && pos < sql.length()) {
      if (sql.charAt(pos) == '(') {
        parens++;
      } else if (sql.charAt(pos) == ')') {
        parens--;
        if (stopAtEndOfExpression && parens < 0) {
          break;
        }
      } else if (stopAtEndOfExpression && parens == 0 && stopAtComma && sql.charAt(pos) == ',') {
        break;
      }
      if ((!sameParensLevelAsStart || parens == 0) && peekAnyKeyword(keywords)) {
        break;
      }
      pos++;
    }
    if (pos == start || !valid || parens > 0) {
      return null;
    }
    return sql.substring(start, pos).trim();
  }

  /** Returns true if any of the given keywords is found at the current position. */
  @VisibleForTesting
  boolean peekAnyKeyword(ImmutableList<String> keywords) {
    if (keywords.isEmpty()) {
      return false;
    }
    // This is called for every character of an expression, so skip whitespace once and use an
    // indexed loop. Both a stream and an iterator would allocate.
    int originalPosition = pos;
    skipWhitespaces();
    if (pos >= sql.length()) {
      pos = originalPosition;
      return false;
    }
    int size = keywords.size();
    for (int index = 0; index < size; index++) {
      if (peek(false, true, keywords.get(index))) {
        pos = originalPosition;
        return true;
      }
    }
    pos = originalPosition;
    return false;
  }

  List<TableOrIndexName> readTableList() {
    ImmutableList.Builder<TableOrIndexName> tables = ImmutableList.builder();
    while (hasMoreTokens()) {
      TableOrIndexName table = readTableOrIndexName();
      if (table == null) {
        break;
      }
      tables.add(table);
      if (!eatToken(",")) {
        break;
      }
    }
    return tables.build();
  }

  List<TableOrIndexName> readColumnList(String name) {
    return expressionListToColumnNames(name, parseExpressionListUntilKeyword(null, true));
  }

  List<TableOrIndexName> readColumnListInParentheses(String name) {
    return readColumnListInParentheses(name, true);
  }

  List<TableOrIndexName> readColumnListInParentheses(String name, boolean required) {
    if (eatToken("(")) {
      List<String> expressions = parseExpressionListUntilKeyword(")", true);
      if (!eatToken(")")) {
        throw PGExceptionFactory.newPGException(
            String.format("missing closing parentheses for %s column list", name),
            SQLState.SyntaxError);
      }
      return expressionListToColumnNames(name, expressions);
    } else if (required) {
      throw PGExceptionFactory.newPGException(
          String.format("missing opening parentheses for %s", name), SQLState.SyntaxError);
    } else {
      return null;
    }
  }

  List<TableOrIndexName> expressionListToColumnNames(String name, List<String> expressions) {
    if (expressions == null || expressions.isEmpty()) {
      throw PGExceptionFactory.newPGException(
          String.format("empty %s columns list", name), SQLState.SyntaxError);
    }
    List<TableOrIndexName> result = new ArrayList<>(expressions.size());
    for (String expression : expressions) {
      TableOrIndexName column = new SimpleParser(expression).readTableOrIndexName();
      if (column == null) {
        throw PGExceptionFactory.newPGException(
            "Invalid column name: " + expression, SQLState.SyntaxError);
      }
      result.add(column);
    }
    return result;
  }

  @Nonnull
  CharSequence readKeyword() {
    skipWhitespaces();
    int startPos = pos;
    while (pos < sql.length() && !isValidEndOfKeyword(pos)) {
      pos++;
    }
    return CharBuffer.wrap(sql, startPos, pos);
  }

  TypeDefinition readType() {
    StringBuilder name = new StringBuilder();
    int length = 0;
    int scale = 0;
    boolean array = false;
    CharSequence keyword;
    while ((keyword = readKeyword()).length() != 0) {
      if (name.length() > 0) {
        name.append(' ');
      }
      name.append(keyword);
    }
    if (eatToken("(")) {
      String lengthString = parseExpression();
      length = parseInt(lengthString);
      if (eatToken(",")) {
        String scaleExpression = parseExpression();
        scale = parseInt(scaleExpression);
      }
      if (!eatToken(")")) {
        throw PGExceptionFactory.newPGException(
            "missing ')' for type length", SQLState.SyntaxError);
      }
    }
    if (eatToken("[")) {
      if (!eatToken("]")) {
        throw PGExceptionFactory.newPGException(
            "missing ']' for array definition", SQLState.SyntaxError);
      }
      array = true;
    }
    return new TypeDefinition(name.toString(), length, scale, array);
  }

  int parseInt(String value) {
    try {
      return Integer.parseInt(value);
    } catch (NumberFormatException exception) {
      throw PGExceptionFactory.toPGException(exception);
    }
  }

  TableOrIndexName readTableOrIndexName() {
    String nameOrSchema = readIdentifierPart();
    if (nameOrSchema == null) {
      return null;
    }
    if (peek(false, false, ".")) {
      String name = "";
      if (eatDotOperator()) {
        name = readIdentifierPart();
        if (name == null) {
          name = "";
        }
      }
      return new TableOrIndexName(nameOrSchema, name);
    }
    return new TableOrIndexName(nameOrSchema);
  }

  String readIdentifierPart() {
    skipWhitespaces();
    if (pos >= sql.length()) {
      return null;
    }
    boolean quoted = sql.charAt(pos) == '"';
    int start = pos;
    if (quoted) {
      pos++;
    }
    boolean first = true;
    while (pos < sql.length()) {
      if (quoted) {
        if (sql.charAt(pos) == '"') {
          if (pos < (sql.length() - 1) && sql.charAt(pos + 1) == '"') {
            pos++;
          } else {
            return sql.substring(start, ++pos);
          }
        }
      } else {
        if (first) {
          if (!isValidIdentifierFirstChar(sql.charAt(pos))) {
            return null;
          }
          first = false;
        } else {
          if (!isValidIdentifierChar(sql.charAt(pos))) {
            return sql.substring(start, pos);
          }
        }
      }
      pos++;
    }
    if (quoted) {
      return null;
    }
    return sql.substring(start);
  }

  private static boolean isValidIdentifierFirstChar(char c) {
    return Character.isLetter(c) || c == '_';
  }

  static boolean isValidIdentifierChar(char c) {
    return isValidIdentifierFirstChar(c) || Character.isDigit(c) || c == '$';
  }

  boolean peekKeyword(String keyword) {
    return peek(true, true, keyword);
  }

  boolean peekToken(String token) {
    return peek(true, false, token);
  }

  boolean peek(boolean skipWhitespaceBefore, boolean requireWhitespaceAfter, String keyword) {
    return internalEat(keyword, skipWhitespaceBefore, requireWhitespaceAfter, false);
  }

  boolean eatKeyword(String... keywords) {
    return eat(true, true, keywords);
  }

  boolean eatToken(String token) {
    return eat(true, false, token);
  }

  /** Skips any opening parentheses at the current position and returns the number skipped. */
  int skipOpeningParentheses() {
    int count = 0;
    while (eatToken("(")) {
      count++;
    }
    return count;
  }

  /** Eats the specified number of closing parentheses, or throws a syntax error if not found. */
  void eatClosingParentheses(int count) {
    for (int index = 0; index < count; index++) {
      if (!eatToken(")")) {
        throw PGExceptionFactory.newPGException("missing ')' for statement", SQLState.SyntaxError);
      }
    }
  }

  /** Eats everything until an end parentheses at the same level as the current level. */
  String eatSubExpression() {
    int start = pos;
    boolean valid;
    int parens = 0;
    while ((valid = skipCommentsAndLiterals()) && pos < sql.length()) {
      if (sql.charAt(pos) == '(') {
        parens++;
      } else if (sql.charAt(pos) == ')') {
        parens--;
        if (parens < 0) {
          break;
        }
      }
      pos++;
    }
    if (pos == start || !valid || parens >= 0) {
      return null;
    }
    return sql.substring(start, pos);
  }

  boolean eatDotOperator() {
    if (eat(false, false, ".")) {
      if (pos == sql.length() || Character.isWhitespace(sql.charAt(pos))) {
        return false;
      }
      return true;
    }
    return false;
  }

  String readQueryParameter() {
    if (eat(true, false, "$")) {
      int startPos = pos - 1;
      if (pos == sql.length() || !Character.isDigit(sql.charAt(pos))) {
        return null;
      }
      while (pos < sql.length() && Character.isDigit(sql.charAt(pos))) {
        pos++;
      }
      if (Character.isDigit(sql.charAt(pos - 1))) {
        return sql.substring(startPos, pos);
      }
    }
    return null;
  }

  boolean peekJoinKeyword() {
    return peekKeyword("join")
        || peekKeyword("left")
        || peekKeyword("right")
        || peekKeyword("full")
        || peekKeyword("inner")
        || peekKeyword("outer")
        || peekKeyword("cross")
        || peekKeyword("on")
        || peekKeyword("using");
  }

  boolean eatJoinType() {
    boolean foundValidJoin;
    if (eatKeyword("left") || eatKeyword("right") || eatKeyword("full")) {
      eatKeyword("outer");
      foundValidJoin = eatKeyword("join");
    } else if (eatKeyword("inner")) {
      foundValidJoin = eatKeyword("join");
    } else if (eatKeyword("cross")) {
      foundValidJoin = eatKeyword("join");
    } else {
      foundValidJoin = eatKeyword("join");
    }
    return foundValidJoin;
  }

  boolean eatJoinCondition() {
    if (eatKeyword("on")) {
      parseExpressionUntilKeyword(
          ImmutableList.of("left", "right", "full", "inner", "cross", "join", "where"), true, true);
    } else if (eatKeyword("using")) {
      if (eatToken("(")) {
        parseExpressionList();
        return eatToken(")");
      }
    }
    return false;
  }

  boolean eat(boolean skipWhitespaceBefore, boolean requireWhitespaceAfter, String... keywords) {
    boolean result = true;
    for (String keyword : keywords) {
      result &= internalEat(keyword, skipWhitespaceBefore, requireWhitespaceAfter, true);
    }
    return result;
  }

  private boolean internalEat(
      String keyword,
      boolean skipWhitespaceBefore,
      boolean requireWhitespaceAfter,
      boolean updatePos) {
    int originalPos = pos;
    if (skipWhitespaceBefore) {
      skipWhitespaces();
    }
    if (pos + keyword.length() > sql.length()) {
      if (!updatePos) {
        pos = originalPos;
      }
      return false;
    }
    if (sql.regionMatches(true, pos, keyword, 0, keyword.length())
        && (!requireWhitespaceAfter || isValidEndOfKeyword(pos + keyword.length()))) {
      if (updatePos) {
        pos = pos + keyword.length();
      } else {
        pos = originalPos;
      }
      return true;
    }
    if (!updatePos) {
      pos = originalPos;
    }
    return false;
  }

  private boolean isValidEndOfKeyword(int index) {
    if (sql.length() == index) {
      return true;
    }
    return !isValidIdentifierChar(sql.charAt(index));
  }

  boolean skipCommentsAndLiterals() {
    if (pos >= sql.length()) {
      return true;
    }
    if ((sql.charAt(pos) == 'e' || sql.charAt(pos) == 'E')
        && (pos == 0 || !isValidIdentifierChar(sql.charAt(pos - 1)))
        && sql.length() > (pos + 1)
        && sql.charAt(pos + 1) == '\'') {
      pos++;
      return skipQuotedString(true);
    } else if (sql.charAt(pos) == SINGLE_QUOTE || sql.charAt(pos) == DOUBLE_QUOTE) {
      return skipQuotedString(false);
    } else if (sql.charAt(pos) == HYPHEN
        && sql.length() > (pos + 1)
        && sql.charAt(pos + 1) == HYPHEN) {
      return skipSingleLineComment();
    } else if (sql.charAt(pos) == SLASH
        && sql.length() > (pos + 1)
        && sql.charAt(pos + 1) == ASTERISK) {
      return skipMultiLineComment();
    } else if (sql.charAt(pos) == DOLLAR
        && (pos == 0 || !isValidIdentifierChar(sql.charAt(pos - 1)))
        && sql.length() > (pos + 1)
        && (sql.charAt(pos + 1) == DOLLAR || isValidIdentifierFirstChar(sql.charAt(pos + 1)))
        && sql.indexOf(DOLLAR, pos + 1) > -1) {
      return skipDollarQuotedString();
    } else {
      return true;
    }
  }

  Long readIntegerLiteral() {
    skipWhitespaces();
    int startPos = pos;
    if (skipNumericLiteral()) {
      try {
        return Long.valueOf(sql.substring(startPos, pos));
      } catch (NumberFormatException ignore) {
        return null;
      }
    }
    return null;
  }

  boolean peekNumericLiteral() {
    int originalPos = pos;
    if (skipNumericLiteral()) {
      pos = originalPos;
      return true;
    }
    return false;
  }

  boolean skipNumericLiteral() {
    skipWhitespaces();
    int startPos = pos;
    if (eatToken("+") || eatToken("-")) {
      startPos++;
    }
    if (eatKeyword("inf")) {
      return true;
    }
    boolean foundDecimalDot = false;
    while (pos < sql.length()) {
      if (!foundDecimalDot && sql.charAt(pos) == '.') {
        foundDecimalDot = true;
        pos++;
      } else if (Character.isDigit(sql.charAt(pos))) {
        pos++;
      } else if (!isValidEndOfKeyword(pos)) {
        return false;
      } else {
        break;
      }
    }
    return pos > startPos;
  }

  @Nonnull
  QuotedString readSingleQuotedString() {
    return readQuotedString(SINGLE_QUOTE, false);
  }

  @Nonnull
  QuotedString readDoubleQuotedString() {
    return readQuotedString(DOUBLE_QUOTE, false);
  }

  @Nonnull
  QuotedString readQuotedString(char quote) {
    return readQuotedString(quote, false);
  }

  @Nonnull
  QuotedString readQuotedString(char quote, boolean alwaysEscaped) {
    skipWhitespaces();
    if (pos >= sql.length()) {
      throw PGExceptionFactory.newPGException("Unexpected end of expression", SQLState.SyntaxError);
    }
    boolean escaped = eatToken("e") || alwaysEscaped;
    if (sql.charAt(pos) != quote) {
      throw PGExceptionFactory.newPGException(
          "Invalid quote character: " + sql.charAt(pos), SQLState.SyntaxError);
    }
    int startPos = pos;
    if (skipQuotedString(escaped)) {
      return new QuotedString(escaped, quote, sql.substring(startPos, pos));
    }
    throw PGExceptionFactory.newPGException("Missing end quote character", SQLState.SyntaxError);
  }

  boolean skipQuotedString(boolean escaped) {
    char quote = sql.charAt(pos);
    pos++;
    while (pos < sql.length()) {
      if (sql.charAt(pos) == quote) {
        if (sql.length() > (pos + 1) && sql.charAt(pos + 1) == quote) {
          // This is an escaped quote. Skip one ahead.
          pos++;
        } else {
          pos++;
          return true;
        }
      } else if (escaped
          && sql.charAt(pos) == '\\'
          && sql.length() > (pos + 1)
          && sql.charAt(pos + 1) == quote) {
        // This is an escaped quote. Skip one ahead.
        pos++;
      } else if (escaped
          && sql.charAt(pos) == '\\'
          && sql.length() > (pos + 1)
          && sql.charAt(pos + 1) == '\\') {
        // This is an escaped backslash. Skip one ahead.
        pos++;
      }
      pos++;
    }
    pos = sql.length();
    return false;
  }

  void skipWhitespaces() {
    while (pos < sql.length()) {
      if (sql.charAt(pos) == HYPHEN && sql.length() > (pos + 1) && sql.charAt(pos + 1) == HYPHEN) {
        skipSingleLineComment();
      } else if (sql.charAt(pos) == SLASH
          && sql.length() > (pos + 1)
          && sql.charAt(pos + 1) == ASTERISK) {
        skipMultiLineComment();
      } else if (Character.isWhitespace(sql.charAt(pos))) {
        pos++;
      } else {
        break;
      }
    }
  }

  boolean skipSingleLineComment() {
    pos += 2;
    while (pos < sql.length()) {
      char currentChar = sql.charAt(pos);
      pos++;
      if (currentChar == '\n') {
        return true;
      }
      if (currentChar == '\r') {
        if (pos < sql.length() && sql.charAt(pos) == '\n') {
          pos++;
        }
        return true;
      }
    }
    return true;
  }

  boolean skipMultiLineComment() {
    int level = 1;
    pos += 2;
    while (pos < sql.length()) {
      if (sql.charAt(pos) == SLASH && sql.length() > (pos + 1) && sql.charAt(pos + 1) == ASTERISK) {
        level++;
        pos += 2;
      } else if (sql.charAt(pos) == ASTERISK
          && sql.length() > (pos + 1)
          && sql.charAt(pos + 1) == SLASH) {
        level--;
        pos += 2;
        if (level == 0) {
          return true;
        }
      } else {
        pos++;
      }
    }
    pos = sql.length();
    return false;
  }

  String parseDollarQuotedTag() {
    // Look ahead to the next dollar sign (if any). Everything in between is the quote tag.
    StringBuilder tag = new StringBuilder();
    while (pos < sql.length()) {
      char c = sql.charAt(pos);
      if (c == DOLLAR) {
        pos++;
        return tag.toString();
      }
      if (!isValidIdentifierChar(c)) {
        break;
      }
      tag.append(c);
      pos++;
    }
    return null;
  }

  boolean skipDollarQuotedString() {
    if (sql.charAt(pos) != DOLLAR) {
      return false;
    }
    pos++;
    String tag = parseDollarQuotedTag();
    if (tag == null) {
      return false;
    }
    while (pos < sql.length()) {
      if (sql.charAt(pos++) == DOLLAR) {
        int currentPos = pos;
        String endTag = parseDollarQuotedTag();
        if (Objects.equals(tag, endTag)) {
          return true;
        }
        pos = currentPos;
      }
    }
    return false;
  }

  boolean hasMoreTokens() {
    skipWhitespaces();
    return getPos() < getSql().length();
  }

  void throwIfHasMoreTokens() {
    skipWhitespaces();
    if (getPos() < getSql().length()) {
      throw PGExceptionFactory.newPGException(
          "Syntax error. Unexpected tokens: " + getSql().substring(getPos()), SQLState.SyntaxError);
    }
  }

  @Override
  public String toString() {
    if (sql.contains("\n")) {
      return sql.substring(0, pos) + "|" + sql.substring(Math.min(pos, sql.length() - 1));
    }
    return sql
        + "\n"
        + Strings.repeat(" ", pos)
        + "^"
        + Strings.repeat(" ", Math.max(sql.length() - pos - 1, 0));
  }

  /**
   * Advances {@code pos} past a single comment or string/quoted-identifier literal at the current
   * position, returning {@code true} if the cursor advanced.
   */
  boolean advanceIfCommentOrLiteral() {
    int positionBefore = pos;
    boolean valid = skipCommentsAndLiterals();
    if (!valid && pos < sql.length()) {
      // False-start '$' (not a $tag$...$tag$ dollar quote); reset and treat '$' as normal SQL.
      pos = positionBefore;
      return false;
    }
    return pos > positionBefore;
  }

  /**
   * Starting with {@code pos} at {@code '('}, advances {@code pos} past the matching {@code ')'}
   * while skipping comments and string/quoted-identifier literals. Returns {@code true} if a
   * matching {@code ')'} was found, or {@code false} if the end of SQL was reached first.
   */
  boolean skipToMatchingCloseParen() {
    if (pos >= sql.length() || sql.charAt(pos) != '(') {
      return false;
    }
    pos++;
    int depth = 1;
    while (pos < sql.length() && depth > 0) {
      if (advanceIfCommentOrLiteral()) {
        continue;
      }
      char currentChar = sql.charAt(pos);
      if (currentChar == '(') {
        depth++;
      } else if (currentChar == ')') {
        depth--;
      }
      pos++;
    }
    return depth == 0;
  }

  /**
   * Advances {@code pos} past optional whitespace/comments, a case-insensitive {@code AS} keyword
   * followed by whitespace, a comment, or a double-quoted identifier, and trailing
   * whitespace/comments. Restores {@code pos} and returns {@code false} if no {@code AS} clause
   * with a following alias token is present.
   */
  boolean skipTrailingAs() {
    int originalPosition = pos;
    if (eatKeyword("as")) {
      skipWhitespaces();
      if (pos < sql.length()
          && (sql.charAt(pos) == DOUBLE_QUOTE || isValidIdentifierFirstChar(sql.charAt(pos)))) {
        return true;
      }
    }
    pos = originalPosition;
    return false;
  }

  /**
   * Returns {@code true} if the parenthesized argument list {@code [openParenPosition,
   * afterCloseParenPosition)} has exactly two top-level arguments where the first is non-empty and
   * the second (trimmed of surrounding whitespace and comments) equals {@code expectedSecondArg}.
   */
  boolean hasTwoArgsWithSecondEqual(
      int openParenPosition, int afterCloseParenPosition, String expectedSecondArg) {
    if (Strings.isNullOrEmpty(expectedSecondArg)) {
      return false;
    }
    int argsEnd = afterCloseParenPosition - 1;
    if (argsEnd <= openParenPosition + 1) {
      return false;
    }
    int originalPosition = pos;
    try {
      pos = openParenPosition + 1;
      skipWhitespaces();
      int firstArgStart = pos;
      int commaPosition = findSingleTopLevelComma(argsEnd);
      return hasValidSecondArgAfterComma(firstArgStart, commaPosition, argsEnd, expectedSecondArg);
    } finally {
      pos = originalPosition;
    }
  }

  /**
   * Variant of {@link #hasTwoArgsWithSecondEqual(int, int, String)} that reuses the already-known
   * position of the single top-level comma so deeply nested ignored calls avoid {@code O(N^2)}
   * scans.
   */
  boolean hasTwoArgsWithSecondEqualAtComma(
      int openParenPosition,
      int afterCloseParenPosition,
      int singleCommaPosition,
      String expectedSecondArg) {
    if (Strings.isNullOrEmpty(expectedSecondArg)) {
      return false;
    }
    int argsEnd = afterCloseParenPosition - 1;
    if (singleCommaPosition <= openParenPosition + 1 || singleCommaPosition >= argsEnd) {
      return false;
    }
    int originalPosition = pos;
    try {
      pos = openParenPosition + 1;
      skipWhitespaces();
      return hasValidSecondArgAfterComma(pos, singleCommaPosition, argsEnd, expectedSecondArg);
    } finally {
      pos = originalPosition;
    }
  }

  private boolean hasValidSecondArgAfterComma(
      int firstArgStart, int commaPosition, int argsEnd, String expectedSecondArg) {
    if (commaPosition <= firstArgStart) {
      return false;
    }
    pos = commaPosition + 1;
    return matchesExactTokenBefore(expectedSecondArg, argsEnd);
  }

  private int findSingleTopLevelComma(int endPosition) {
    int depth = 0;
    int commaPosition = -1;
    while (pos < endPosition) {
      if (advanceIfCommentOrLiteral()) {
        continue;
      }
      char currentChar = sql.charAt(pos);
      if (currentChar == '(') {
        depth++;
      } else if (currentChar == ')') {
        depth--;
      } else if (currentChar == ',' && depth == 0) {
        if (commaPosition >= 0) {
          return -1;
        }
        commaPosition = pos;
      }
      pos++;
    }
    return commaPosition;
  }

  private boolean matchesExactTokenBefore(String expectedToken, int endPosition) {
    skipWhitespaces();
    int tokenStart = pos;
    if (tokenStart + expectedToken.length() > endPosition
        || !sql.regionMatches(false, tokenStart, expectedToken, 0, expectedToken.length())) {
      return false;
    }
    pos = tokenStart + expectedToken.length();
    skipWhitespaces();
    return pos == endPosition;
  }
}
