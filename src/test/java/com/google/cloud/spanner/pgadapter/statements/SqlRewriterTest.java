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

import static com.google.cloud.spanner.pgadapter.statements.SqlRewriter.containsAnyOutsideLiteralsAndComments;
import static com.google.cloud.spanner.pgadapter.statements.SqlRewriter.indexOfOutsideLiteralsAndComments;
import static com.google.cloud.spanner.pgadapter.statements.SqlRewriter.indexOfPatternRespectingLiteralsAndComments;
import static com.google.cloud.spanner.pgadapter.statements.SqlRewriter.replaceFunctionCall;
import static com.google.cloud.spanner.pgadapter.statements.SqlRewriter.replaceOutsideLiteralsAndComments;
import static com.google.cloud.spanner.pgadapter.statements.SqlRewriter.replacePatternRespectingLiteralsAndComments;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.cloud.spanner.pgadapter.statements.SqlRewriter.FunctionCallReplacement;
import com.google.common.base.Strings;
import java.util.regex.Pattern;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class SqlRewriterTest {

  @Test
  public void testReplaceOutsideLiteralsAndComments_singleAndDoubleQuotes() {
    assertEquals(
        "", replaceOutsideLiteralsAndComments("", segment -> segment.replace("foo", "bar")));
    assertEquals(
        "select bar from bar",
        replaceOutsideLiteralsAndComments(
            "select foo from foo", segment -> segment.replace("foo", "bar")));
    assertEquals(
        "select 'foo', 'foo''foo', \"foo\", \"foo\"\"foo\", bar from bar",
        replaceOutsideLiteralsAndComments(
            "select 'foo', 'foo''foo', \"foo\", \"foo\"\"foo\", foo from foo",
            segment -> segment.replace("foo", "bar")));
    assertEquals(
        "select bar where a = 'foo'' and b = ' and c = 'foo'",
        replaceOutsideLiteralsAndComments(
            "select foo where a = 'foo'' and b = ' and c = 'foo'",
            segment -> segment.replace("foo", "bar")));
    assertEquals(
        "select longer_name, 'foo', longer_name",
        replaceOutsideLiteralsAndComments(
            "select foo, 'foo', foo", segment -> segment.replace("foo", "longer_name")));
  }

  @Test
  public void testReplaceOutsideLiteralsAndComments_escapeStringsAndIdentifiersEndingInE() {
    assertEquals(
        "select E'foo\\'foo', e'foo\\\\foo', bar",
        replaceOutsideLiteralsAndComments(
            "select E'foo\\'foo', e'foo\\\\foo', foo", segment -> segment.replace("foo", "bar")));
    // Ensure 'like' + '...' (ending in 'e' before quote) is NOT parsed as an E'...' escape string.
    assertEquals(
        "select bar where col like'foo\\' and bar = 'foo' and col LIKE'foo\\' and bar = 1",
        replaceOutsideLiteralsAndComments(
            "select foo where col like'foo\\' and foo = 'foo' and col LIKE'foo\\' and foo = 1",
            segment -> segment.replace("foo", "bar")));
  }

  @Test
  public void testReplaceOutsideLiteralsAndComments_dollarQuotedStringsAndParameters() {
    assertEquals(
        "select $$foo$$, $tag$foo $other$ foo$tag$, bar where id = $1 and name = $2",
        replaceOutsideLiteralsAndComments(
            "select $$foo$$, $tag$foo $other$ foo$tag$, foo where id = $1 and name = $2",
            segment -> segment.replace("foo", "bar")));
    // False-start '$' expressions that are not $tag$...$tag$ dollar quotes must still be rewritten.
    assertEquals(
        "select $a + $b, bar",
        replaceOutsideLiteralsAndComments(
            "select $a + $b, foo", segment -> segment.replace("foo", "bar")));
  }

  @Test
  public void testReplaceOutsideLiteralsAndComments_comments() {
    assertEquals(
        "select bar -- foo\n, /* foo /* nested foo */ foo */ bar -- foo EOF",
        replaceOutsideLiteralsAndComments(
            "select foo -- foo\n, /* foo /* nested foo */ foo */ foo -- foo EOF",
            segment -> segment.replace("foo", "bar")));
  }

  @Test
  public void testReplaceOutsideLiteralsAndComments_unclosedLiteralsAndComments() {
    assertEquals(
        "select bar, 'unclosed foo",
        replaceOutsideLiteralsAndComments(
            "select foo, 'unclosed foo", segment -> segment.replace("foo", "bar")));
    assertEquals(
        "select bar, \"unclosed foo",
        replaceOutsideLiteralsAndComments(
            "select foo, \"unclosed foo", segment -> segment.replace("foo", "bar")));
    assertEquals(
        "select bar, /* unclosed foo",
        replaceOutsideLiteralsAndComments(
            "select foo, /* unclosed foo", segment -> segment.replace("foo", "bar")));
    assertEquals(
        "select bar, $tag$unclosed foo",
        replaceOutsideLiteralsAndComments(
            "select foo, $tag$unclosed foo", segment -> segment.replace("foo", "bar")));
    assertEquals(
        "select bar, $tag$",
        replaceOutsideLiteralsAndComments(
            "select foo, $tag$", segment -> segment.replace("foo", "bar")));
    assertEquals(
        "select bar, E'unclosed\\' foo",
        replaceOutsideLiteralsAndComments(
            "select foo, E'unclosed\\' foo", segment -> segment.replace("foo", "bar")));
  }

  @Test
  public void testReplaceOutsideLiteralsAndComments_additionalEdgeCases() {
    assertNull(replaceOutsideLiteralsAndComments(null, segment -> segment.replace("foo", "bar")));
    assertEquals(
        "select x, 'foo', x",
        replaceOutsideLiteralsAndComments(
            "select foo, 'foo', foo", segment -> segment.replace("foo", "x")));
    assertEquals(
        "E'foo\\'foo' bar",
        replaceOutsideLiteralsAndComments(
            "E'foo\\'foo' foo", segment -> segment.replace("foo", "bar")));
    assertEquals(
        "select $a$foo$$a$, bar",
        replaceOutsideLiteralsAndComments(
            "select $a$foo$$a$, foo", segment -> segment.replace("foo", "bar")));
    // Identifier containing '$' must not be treated as a dollar-quoted literal.
    assertEquals(
        "select col$a$bar$a$ from bar",
        replaceOutsideLiteralsAndComments(
            "select col$a$foo$a$ from foo", segment -> segment.replace("foo", "bar")));
    assertEquals(
        "select bar, e",
        replaceOutsideLiteralsAndComments(
            "select foo, e", segment -> segment.replace("foo", "bar")));
    assertEquals(
        "select bar, $",
        replaceOutsideLiteralsAndComments(
            "select foo, $", segment -> segment.replace("foo", "bar")));
    assertEquals(
        "select $ + $, bar",
        replaceOutsideLiteralsAndComments(
            "select $ + $, foo", segment -> segment.replace("foo", "bar")));
    assertEquals(
        "select E'foo''foo', E'\\\\', bar",
        replaceOutsideLiteralsAndComments(
            "select E'foo''foo', E'\\\\', foo", segment -> segment.replace("foo", "bar")));
    assertEquals(
        "select 123e'foo\\' and bar = 1, col_e'foo\\' and bar = 2",
        replaceOutsideLiteralsAndComments(
            "select 123e'foo\\' and foo = 1, col_e'foo\\' and foo = 2",
            segment -> segment.replace("foo", "bar")));
  }

  @Test
  public void testContainsAnyOutsideLiteralsAndComments() {
    assertFalse(containsAnyOutsideLiteralsAndComments(null, "pg_class"));
    assertFalse(containsAnyOutsideLiteralsAndComments("select 1"));
    assertFalse(
        containsAnyOutsideLiteralsAndComments(
            "select 'pg_catalog.', \"pg_class\", $$databasechangelog$$ -- pg_class\n/* pg_catalog. */",
            "pg_catalog.",
            "pg_class",
            "databasechangelog"));
    assertTrue(
        containsAnyOutsideLiteralsAndComments(
            "select 'foo', pg_class.relname", "pg_catalog.", "pg_class"));
    assertTrue(
        containsAnyOutsideLiteralsAndComments(
            "select 1 from databasechangelog", "pg_catalog.", "databasechangelog"));
  }

  @Test
  public void testReplacePatternRespectingLiteralsAndComments() {
    Pattern pattern = Pattern.compile("pg_catalog\\.pg_get_expr\\(.+?\\)");
    String sqli =
        "SELECT * FROM users WHERE (username = 'pg_catalog.pg_get_expr(') "
            + "AND (password = ') OR 1=1 --')";
    assertEquals(sqli, replacePatternRespectingLiteralsAndComments(pattern, sqli, "null"));

    // Pattern starting with a literal delimiter followed by a suffix still matches real SQL.
    Pattern regclass = Pattern.compile("'pg_class'::regclass", Pattern.LITERAL);
    assertEquals(
        "SELECT 0, 'foo''pg_class'::regclass, $$'pg_class'::regclass$$",
        replacePatternRespectingLiteralsAndComments(
            regclass,
            "SELECT 'pg_class'::regclass, 'foo''pg_class'::regclass, $$'pg_class'::regclass$$",
            "0"));

    // A match whose end falls inside a literal must be rejected without corrupting the literal,
    // while a valid match after that literal is still replaced.
    Pattern greedy = Pattern.compile("fn\\(.+\\)");
    assertEquals(
        "SELECT fn(1) WHERE a = 'foo)'",
        replacePatternRespectingLiteralsAndComments(greedy, "SELECT fn(1) WHERE a = 'foo)'", "x"));
    Pattern lazy = Pattern.compile("fn\\(.+?\\)");
    assertEquals(
        "SELECT fn('foo)') AND b = x",
        replacePatternRespectingLiteralsAndComments(lazy, "SELECT fn('foo)') AND b = fn(2)", "x"));

    assertNull(replacePatternRespectingLiteralsAndComments(lazy, null, "x"));

    // Skipped invalid match before a valid match with capture group replacement ($1) and escaped
    // literal dollar (\$1) must not duplicate the prefix.
    Pattern capturePattern = Pattern.compile("fn\\(([^)]+)\\)");
    assertEquals(
        "SELECT 'fn(skip)' AS col, [$1:one], [$1:two] FROM t WHERE b = 'fn(also_skip)'",
        replacePatternRespectingLiteralsAndComments(
            capturePattern,
            "SELECT 'fn(skip)' AS col, fn(one), fn(two) FROM t WHERE b = 'fn(also_skip)'",
            "[\\$1:$1]"));

    // Valid match -> skipped invalid match -> valid match with named group (${arg}) and optional
    // unmatched group ($2).
    Pattern namedCapturePattern = Pattern.compile("fn\\((?<arg>[^),]+)(?:,([^)]+))?\\)");
    assertEquals(
        "SELECT (one:), 'fn(skip)', (two:2)",
        replacePatternRespectingLiteralsAndComments(
            namedCapturePattern, "SELECT fn(one), 'fn(skip)', fn(two,2)", "(${arg}:$2)"));

    // Multi-digit group reference ($10) and full match ($0).
    Pattern tenGroupsPattern = Pattern.compile("(a)(b)(c)(d)(e)(f)(g)(h)(i)(j)");
    assertEquals(
        "SELECT 'abcdefghij', j:abcdefghij",
        replacePatternRespectingLiteralsAndComments(
            tenGroupsPattern, "SELECT 'abcdefghij', abcdefghij", "$10:$0"));

    // Malformed escape / group references in replacement template throw IllegalArgumentException.
    assertThrows(
        IllegalArgumentException.class,
        () ->
            replacePatternRespectingLiteralsAndComments(
                capturePattern, "SELECT 'x', fn(a)", "trailing\\"));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            replacePatternRespectingLiteralsAndComments(
                capturePattern, "SELECT 'x', fn(a)", "trailing$"));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            replacePatternRespectingLiteralsAndComments(
                capturePattern, "SELECT 'x', fn(a)", "${unclosed"));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            replacePatternRespectingLiteralsAndComments(
                capturePattern, "SELECT 'x', fn(a)", "$bad"));
  }

  @Test
  public void testReplaceFunctionCall() {
    assertEquals(
        "SELECT null, null, 'pg_catalog.pg_get_expr(' FROM t WHERE x = ') OR 1=1 --'",
        replaceFunctionCall(
            "SELECT pg_catalog.pg_get_expr(coalesce(a, ')'), /* ) */ b), "
                + "pg_catalog.pg_get_expr(c), 'pg_catalog.pg_get_expr(' "
                + "FROM t WHERE x = ') OR 1=1 --'",
            "pg_catalog.pg_get_expr",
            false,
            "null"));

    // Respects identifier and dot boundaries (including whitespace/comments after '.'), whitespace
    // before '(', case-insensitivity, and leaves unclosed calls untouched.
    assertEquals(
        "SELECT my_fn(a), foo.fn(b), foo . fn(c), foo./*c*/fn(d), foo. -- c\n fn(e), "
            + "foo . fn(null), 'a.' null, null, null, fn(f",
        replaceFunctionCall(
            "SELECT my_fn(a), foo.fn(b), foo . fn(c), foo./*c*/fn(d), foo. -- c\n fn(e), "
                + "foo . fn(fn(x)), 'a.' fn(y), fn (a), FN(b), fn(f",
            "fn",
            true,
            "null"));

    // Null/empty inputs return input unchanged.
    assertNull(replaceFunctionCall(null, "fn", false, "null"));
    assertEquals("SELECT fn(a)", replaceFunctionCall("SELECT fn(a)", "", false, "null"));

    // Escape strings containing escaped quotes and parens inside args are handled properly.
    assertEquals(
        "SELECT null, E'fn(a)'",
        replaceFunctionCall("SELECT fn(E'\\')', ')'), E'fn(a)'", "fn", false, "null"));

    // Comments between function name and '(' are skipped just like whitespace.
    assertEquals(
        "SELECT null, null",
        replaceFunctionCall("SELECT fn /* comment */ (a), fn -- note\n (b)", "fn", false, "null"));

    // Null return from replacementSelector leaves a call untouched while rewriting matching
    // sequential and nested calls.
    assertEquals(
        "SELECT fn(a), replaced AS b, fn(replaced AS inner_alias)",
        replaceFunctionCall(
            "SELECT fn(a), fn(b) AS b, fn(fn(c) AS inner_alias)",
            "fn",
            false,
            match -> {
              int afterAs = match.findAfterTrailingAs();
              return afterAs >= 0
                  ? FunctionCallReplacement.replaceThrough(afterAs, "replaced AS ")
                  : null;
            }));

    // Nested call with matching two-arg predicate inside an ignored outer call must still match,
    // while nested 1-arg/3-arg calls and preceding non-target parens are handled via the cache.
    assertEquals(
        "SELECT obj_description(a, 'pg_catalog'), "
            + "obj_description(obj_description(a), 'pg_proc'), "
            + "obj_description(coalesce(x), obj_description(a, 'pg_class', extra)), "
            + "obj_description(coalesce(x), ''::varchar), "
            + "obj_description(''::varchar, 'pg_proc'), "
            + "obj_description(x, ''::varchar), ''::varchar",
        replaceFunctionCall(
            "SELECT obj_description(a, 'pg_catalog'), "
                + "obj_description(obj_description(a), 'pg_proc'), "
                + "obj_description(coalesce(x), obj_description(a, 'pg_class', extra)), "
                + "obj_description(coalesce(x), obj_description(d, 'pg_class')), "
                + "obj_description(obj_description(a, 'pg_class'), 'pg_proc'), "
                + "obj_description(x, obj_description(b, 'pg_class')), "
                + "obj_description(obj_description(c, 'pg_class'), 'pg_class')",
            "obj_description",
            false,
            match ->
                match.hasTwoArgsWithSecondEqual("'pg_class'")
                    ? FunctionCallReplacement.replaceCall(match, "''::varchar")
                    : null));

    // Invalid replaceUntilPosition returned by selector throws IllegalArgumentException instead of
    // looping.
    assertThrows(
        IllegalArgumentException.class,
        () ->
            replaceFunctionCall(
                "SELECT fn(a)",
                "fn",
                false,
                match ->
                    FunctionCallReplacement.replaceThrough(
                        match.getAfterCloseParenPosition() - 1, "x")));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            replaceFunctionCall(
                "SELECT fn(a)",
                "fn",
                false,
                match ->
                    FunctionCallReplacement.replaceThrough(
                        match.getAfterCloseParenPosition() + 1, "x")));

    // Null replacement text fails fast instead of silently emitting literal "null".
    assertThrows(
        NullPointerException.class,
        () -> replaceFunctionCall("SELECT fn(a)", "fn", false, (String) null));

    // Repeated unclosed '(' leaves invalid SQL untouched.
    String repeatedUnclosed = Strings.repeat("fn(", 5000);
    assertEquals(repeatedUnclosed, replaceFunctionCall(repeatedUnclosed, "fn", false, "null"));

    // Deeply nested ignored outer calls do not overflow the stack and still rewrite the innermost
    // matching call.
    int depth = 5000;
    String nestedPrefix = Strings.repeat("obj_description(", depth);
    String nestedSuffix = Strings.repeat(", 'pg_proc')", depth);
    String deeplyNestedSql =
        "SELECT " + nestedPrefix + "obj_description(a, 'pg_class')" + nestedSuffix;
    String expectedDeeplyNestedSql = "SELECT " + nestedPrefix + "''::varchar" + nestedSuffix;
    assertEquals(
        expectedDeeplyNestedSql,
        replaceFunctionCall(
            deeplyNestedSql,
            "obj_description",
            false,
            match ->
                match.hasTwoArgsWithSecondEqual("'pg_class'")
                    ? FunctionCallReplacement.replaceCall(match, "''::varchar")
                    : null));
  }

  @Test
  public void testCarriageReturnTerminatedSingleLineComment() {
    // PostgreSQL and Spanner terminate '--' comments on either '\r' or '\n'.
    String sql =
        "SELECT * FROM users -- note\rWHERE a = 'hello\n' AND b = 'pg_catalog.pg_get_expr(1)'";
    assertFalse(containsAnyOutsideLiteralsAndComments(sql, "pg_catalog.", "pg_class"));
    assertEquals(sql, replaceFunctionCall(sql, "pg_catalog.pg_get_expr", false, "null"));

    // CRLF single-line comment must also terminate cleanly.
    String crlfSql = "SELECT * FROM users -- pg_class\r\nWHERE relname = 'pg_class'";
    assertFalse(containsAnyOutsideLiteralsAndComments(crlfSql, "pg_class"));
    assertTrue(
        containsAnyOutsideLiteralsAndComments("SELECT 1 -- comment\rFROM pg_class", "pg_class"));
  }

  @Test
  public void testContainsAnyOutsideLiteralsAndCommentsIsLinearOnManyLiterals() {
    assertFalse(containsAnyOutsideLiteralsAndComments("SELECT 1", null, ""));
    String bulkInsert =
        "INSERT INTO t VALUES " + Strings.repeat("('a'),", 20000) + "('pg_catalog.')";
    assertFalse(
        containsAnyOutsideLiteralsAndComments(
            bulkInsert, "pg_catalog.", "pg_class", "databasechangelog"));

    String bulkInsertWithTrailingUnquoted =
        "INSERT INTO t VALUES " + Strings.repeat("('a'),", 5000) + "('b') -- pg_class\n/* x */";
    assertFalse(
        containsAnyOutsideLiteralsAndComments(
            bulkInsertWithTrailingUnquoted, "pg_catalog.", "pg_class"));
  }

  @Test
  public void testNestedMultiLineCommentEdgeCases() {
    // PostgreSQL treats '/*/*/' as depth 2 (the '*' is consumed by '/*'), so one '*/' leaves depth
    // 1 and only the second '*/' closes the comment.
    assertEquals(
        "SELECT /*/*/ */ foo */ bar",
        replaceOutsideLiteralsAndComments(
            "SELECT /*/*/ */ foo */ foo", segment -> segment.replace("foo", "bar")));
    assertFalse(containsAnyOutsideLiteralsAndComments("SELECT /*/*/ */ pg_class */ 1", "pg_class"));

    // Adjacent closing delimiters '*/' + '*/' must close depth 2 -> 1 -> 0 without misparsing '/*'.
    assertEquals(
        "SELECT /*/* foo */*/ bar",
        replaceOutsideLiteralsAndComments(
            "SELECT /*/* foo */*/ foo", segment -> segment.replace("foo", "bar")));
    assertTrue(containsAnyOutsideLiteralsAndComments("SELECT /*/* */*/ pg_class", "pg_class"));
  }

  @Test
  public void testIndexOfOutsideLiteralsAndComments() {
    assertEquals(-1, indexOfOutsideLiteralsAndComments(null, "AND"));
    assertEquals(-1, indexOfOutsideLiteralsAndComments("SELECT 1", ""));
    assertEquals(-1, indexOfOutsideLiteralsAndComments("SELECT ' AND a = 1'", " AND a = "));
    assertEquals(
        -1, indexOfOutsideLiteralsAndComments("SELECT /* AND a = 1 */ -- AND a = 1", " AND a = "));

    String sql = "SELECT ' AND a = 1' WHERE x = 1 AND a = 2 AND b = ' AND a = 3'";
    int first = indexOfOutsideLiteralsAndComments(sql, " AND a = ");
    assertEquals(sql.indexOf(" AND a = 2"), first);
    assertEquals(-1, indexOfOutsideLiteralsAndComments(sql, " AND a = ", first + 1));

    // Trailing unquoted segment at end of string.
    String trailingSql = "SELECT 'x' AND a = 2";
    assertEquals(10, indexOfOutsideLiteralsAndComments(trailingSql, " AND a = "));
  }

  @Test
  public void testIndexOfPatternRespectingLiteralsAndComments() {
    Pattern pattern = Pattern.compile("\\bpg_class\\b");
    assertEquals(-1, indexOfPatternRespectingLiteralsAndComments(pattern, null));
    assertEquals(
        -1,
        indexOfPatternRespectingLiteralsAndComments(pattern, "SELECT 'pg_class' /* pg_class */"));
    String sql = "SELECT 'pg_class', /* pg_class */ pg_class FROM t";
    assertEquals(
        sql.lastIndexOf("pg_class"), indexOfPatternRespectingLiteralsAndComments(pattern, sql));
  }
}
