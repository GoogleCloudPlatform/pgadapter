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

import static com.google.cloud.spanner.pgadapter.statements.SimpleParser.QuotedString.unescapeQuotedStringValue;
import static com.google.cloud.spanner.pgadapter.statements.SimpleParser.addLimitIfParameterizedOffset;
import static com.google.cloud.spanner.pgadapter.statements.SimpleParser.parseCommand;
import static com.google.cloud.spanner.pgadapter.statements.SimpleParser.replaceOutsideLiteralsAndComments;
import static com.google.cloud.spanner.pgadapter.statements.SimpleParser.unquoteOrFoldIdentifier;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.cloud.spanner.Statement;
import com.google.cloud.spanner.pgadapter.error.PGException;
import com.google.cloud.spanner.pgadapter.statements.SimpleParser.QuotedString;
import com.google.cloud.spanner.pgadapter.statements.SimpleParser.TableOrIndexName;
import com.google.common.collect.ImmutableList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Locale;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class SimpleParserTest {

  /** Helper methods to reuse existing tests */
  public static ImmutableList<String> splitStatements(String sql) {
    return new SimpleParser(sql).splitStatements();
  }

  public static int skipQuotedString(String sql, int startIndex) {
    SimpleParser parser = new SimpleParser(sql);
    parser.setPos(startIndex);
    parser.skipQuotedString(false);
    return parser.getPos();
  }

  public static int skipSingleLineComment(String sql, int startIndex) {
    SimpleParser parser = new SimpleParser(sql);
    parser.setPos(startIndex);
    parser.skipSingleLineComment();
    return parser.getPos();
  }

  public static int skipMultiLineComment(String sql, int startIndex) {
    SimpleParser parser = new SimpleParser(sql);
    parser.setPos(startIndex);
    parser.skipMultiLineComment();
    return parser.getPos();
  }

  public static int skipDollarQuotedString(String sql, int startIndex) {
    SimpleParser parser = new SimpleParser(sql);
    parser.setPos(startIndex);
    parser.skipDollarQuotedString();
    return parser.getPos();
  }

  @Test
  public void testTableOrIndexName() {
    assertEquals(new TableOrIndexName(null, "foo"), new TableOrIndexName(null, "foo"));
    assertNotEquals(new TableOrIndexName(null, "foo"), new TableOrIndexName(null, "bar"));
    assertFalse(new TableOrIndexName(null, "bar").equals(new Object()));
  }

  @Test
  public void testEatKeyword() {
    assertTrue(new SimpleParser("insert").eatKeyword("insert"));
    assertTrue(new SimpleParser("insert into foo").eatKeyword("insert"));
    assertTrue(new SimpleParser("   insert   into foo").eatKeyword("insert"));
    assertTrue(new SimpleParser("\tinsert   foo").eatKeyword("insert"));

    assertFalse(new SimpleParser("inset into foo").eatKeyword("insert"));
    assertFalse(new SimpleParser("\"insert\" into foo").eatKeyword("insert"));

    assertTrue(new SimpleParser("insert into foo").eatKeyword("insert", "into"));
    assertTrue(new SimpleParser("   insert   into foo").eatKeyword("insert", "into"));

    assertFalse(new SimpleParser("\tinsert   foo").eatKeyword("insert", "into"));
    assertFalse(new SimpleParser("inset into foo").eatKeyword("insert", "into"));
    assertFalse(new SimpleParser("\"insert\" into foo").eatKeyword("insert", "into"));

    assertFalse(new SimpleParser("insertinto foo").eatKeyword("insert", "into"));
    assertFalse(new SimpleParser("insert intofoo").eatKeyword("insert", "into"));
    assertFalse(new SimpleParser("\"insert\"into foo").eatKeyword("insert", "into"));

    assertTrue(new SimpleParser("values (1, 2)").eatKeyword("values"));
    assertTrue(new SimpleParser("values(1, 2)").eatKeyword("values"));
    assertTrue(new SimpleParser("null)").eatKeyword("null"));

    assertTrue(new SimpleParser("select\"id\"from\"foo\"").eatKeyword("select"));
    assertTrue(new SimpleParser("select/*comment*/id from foo").eatKeyword("select"));
    assertFalse(new SimpleParser("select$$foo$$").eatKeyword("select"));
    assertFalse(new SimpleParser("'select").eatKeyword("select"));
  }

  @Test
  public void testEatKeywordIgnoresCase() {
    assertTrue(new SimpleParser("INSERT INTO foo").eatKeyword("insert", "into"));
    assertTrue(new SimpleParser("InSeRt InTo foo").eatKeyword("insert", "into"));
    assertTrue(new SimpleParser("insert into foo").eatKeyword("INSERT", "INTO"));

    assertFalse(new SimpleParser("INSET INTO foo").eatKeyword("insert"));
    assertFalse(new SimpleParser("INSERTINTO foo").eatKeyword("insert", "into"));

    // The keyword is compared with the same case folding as String.equalsIgnoreCase, which maps
    // U+0130 (LATIN CAPITAL LETTER I WITH DOT ABOVE) to 'i'.
    assertTrue(new SimpleParser("\u0130NSERT INTO foo").eatKeyword("insert", "into"));
  }

  @Test
  public void testEatKeywordAtEndOfInput() {
    assertTrue(new SimpleParser("insert").eatKeyword("insert"));
    assertFalse(new SimpleParser("ins").eatKeyword("insert"));
    assertFalse(new SimpleParser("").eatKeyword("insert"));
    assertFalse(new SimpleParser("insert into").eatKeyword("insert", "into", "foo"));
  }

  @Test
  public void testPeekKeywordKeepsPosition() {
    SimpleParser parser = new SimpleParser("  insert into foo");
    assertTrue(parser.peekKeyword("insert"));
    assertEquals(0, parser.getPos());

    assertFalse(parser.peekKeyword("update"));
    assertEquals(0, parser.getPos());

    assertTrue(parser.eatKeyword("insert"));
    assertEquals(8, parser.getPos());
  }

  @Test
  public void testPeekAnyKeyword() {
    // Empty keyword list returns false and preserves position.
    SimpleParser emptyKeywordParser = new SimpleParser("select * from foo");
    assertFalse(emptyKeywordParser.peekAnyKeyword(ImmutableList.of()));
    assertEquals(0, emptyKeywordParser.getPos());

    // Matches first keyword at the current position.
    SimpleParser selectParser = new SimpleParser("select * from foo");
    assertTrue(selectParser.peekAnyKeyword(ImmutableList.of("select", "insert", "update")));
    assertEquals(0, selectParser.getPos());

    // Matches later keyword in the list.
    SimpleParser offsetParser = new SimpleParser("offset 10");
    assertTrue(offsetParser.peekAnyKeyword(ImmutableList.of("limit", "order", "offset")));
    assertEquals(0, offsetParser.getPos());

    // Case-insensitive match.
    SimpleParser upperCaseParser = new SimpleParser("SELECT * FROM foo");
    assertTrue(upperCaseParser.peekAnyKeyword(ImmutableList.of("select")));
    assertEquals(0, upperCaseParser.getPos());

    // Skips leading whitespace before keyword and preserves position.
    SimpleParser whitespaceParser = new SimpleParser("   \t\n  select * from foo");
    assertTrue(whitespaceParser.peekAnyKeyword(ImmutableList.of("insert", "select", "update")));
    assertEquals(0, whitespaceParser.getPos());

    // Skips single-line comment before keyword.
    SimpleParser singleLineCommentParser = new SimpleParser("-- comment\n select * from foo");
    assertTrue(singleLineCommentParser.peekAnyKeyword(ImmutableList.of("select")));
    assertEquals(0, singleLineCommentParser.getPos());

    // Skips multi-line comment before keyword.
    SimpleParser multiLineCommentParser =
        new SimpleParser("/* multi\nline\ncomment */ select * from foo");
    assertTrue(multiLineCommentParser.peekAnyKeyword(ImmutableList.of("select")));
    assertEquals(0, multiLineCommentParser.getPos());

    // No keyword matches.
    SimpleParser deleteParser = new SimpleParser("delete from foo");
    assertFalse(deleteParser.peekAnyKeyword(ImmutableList.of("select", "insert", "update")));
    assertEquals(0, deleteParser.getPos());

    // Partial keyword is not a match (boundary check).
    SimpleParser partialKeywordParser = new SimpleParser("selection from foo");
    assertFalse(partialKeywordParser.peekAnyKeyword(ImmutableList.of("select")));
    assertEquals(0, partialKeywordParser.getPos());

    // At end of input.
    SimpleParser endOfInputParser = new SimpleParser("foo");
    endOfInputParser.setPos(3);
    assertFalse(endOfInputParser.peekAnyKeyword(ImmutableList.of("select", "from")));
    assertEquals(3, endOfInputParser.getPos());

    // Only whitespace remaining until end of input.
    SimpleParser trailingWhitespaceParser = new SimpleParser("foo   \t\n  ");
    trailingWhitespaceParser.setPos(3);
    assertFalse(trailingWhitespaceParser.peekAnyKeyword(ImmutableList.of("select", "from")));
    assertEquals(3, trailingWhitespaceParser.getPos());

    // Only comments and whitespace remaining until end of input.
    SimpleParser trailingCommentParser = new SimpleParser("foo /* comment */ -- line\n ");
    trailingCommentParser.setPos(3);
    assertFalse(trailingCommentParser.peekAnyKeyword(ImmutableList.of("select", "from")));
    assertEquals(3, trailingCommentParser.getPos());
  }

  @Test
  public void testEatToken() {
    assertTrue(new SimpleParser("(foo").eatToken("("));
    assertTrue(new SimpleParser("(").eatToken("("));
    assertTrue(new SimpleParser("( ").eatToken("("));

    assertTrue(new SimpleParser("\t(   foo").eatToken("("));
    assertFalse(new SimpleParser("foo(").eatToken("("));
    assertFalse(new SimpleParser("").eatToken("("));
  }

  @Test
  public void testDotOperator() {
    assertTrue(new SimpleParser(".foo").eatDotOperator());
    assertFalse(new SimpleParser(". foo").eatDotOperator());
    assertFalse(new SimpleParser(" .foo").eatDotOperator());
    assertFalse(new SimpleParser(".").eatDotOperator());
    assertFalse(new SimpleParser(". ").eatDotOperator());

    assertTrue(new SimpleParser("\t(   foo").eatToken("("));
    assertFalse(new SimpleParser("foo(").eatToken("("));
    assertFalse(new SimpleParser("").eatToken("("));
  }

  @Test
  public void testUnquoteOrFoldIdentifier() {
    assertEquals("test", unquoteOrFoldIdentifier("test"));
    assertEquals("test", unquoteOrFoldIdentifier("TEST"));
    assertEquals("test", unquoteOrFoldIdentifier("Test"));
    assertEquals("test", unquoteOrFoldIdentifier("\"test\""));
    assertEquals("TEST", unquoteOrFoldIdentifier("\"TEST\""));
    assertEquals("Test", unquoteOrFoldIdentifier("\"Test\""));
  }

  @Test
  public void testReadTableOrIndexNamePart() {
    assertEquals("\"foo\"", new SimpleParser("\"foo\"(id)").readIdentifierPart());

    assertEquals("foo", new SimpleParser("foo bar").readIdentifierPart());
    assertEquals("foo", new SimpleParser("foo").readIdentifierPart());
    assertEquals("\"foo\"", new SimpleParser("\"foo\" bar").readIdentifierPart());
    assertEquals("\"foo\"", new SimpleParser("\"foo\"").readIdentifierPart());
    assertEquals("foo", new SimpleParser(" foo bar").readIdentifierPart());
    assertEquals("foo", new SimpleParser("\tfoo").readIdentifierPart());
    assertEquals("\"foo\"", new SimpleParser("\n\"foo\" bar").readIdentifierPart());
    assertEquals("\"foo\"", new SimpleParser("    \"foo\"").readIdentifierPart());
    assertEquals("\"foo\"\"bar\"", new SimpleParser("\"foo\"\"bar\"").readIdentifierPart());
    assertEquals("foo", new SimpleParser("foo\"bar\"").readIdentifierPart());
    assertEquals("foo", new SimpleParser("foo.bar").readIdentifierPart());
    assertEquals("foo", new SimpleParser("foo").readIdentifierPart());
    assertEquals("\"foo\"", new SimpleParser("\"foo\".bar").readIdentifierPart());
    assertEquals("\"foo\"", new SimpleParser("\"foo\"").readIdentifierPart());
    assertNull(new SimpleParser("\"foo").readIdentifierPart());

    assertEquals("foo", new SimpleParser("foo) bar").readIdentifierPart());
    assertEquals("foo", new SimpleParser("foo- bar").readIdentifierPart());
    assertEquals("foo", new SimpleParser("foo/ bar").readIdentifierPart());
    assertEquals("foo$", new SimpleParser("foo$ bar").readIdentifierPart());
    assertEquals("f$oo", new SimpleParser("f$oo bar").readIdentifierPart());
    assertEquals("_foo", new SimpleParser("_foo bar").readIdentifierPart());
    assertEquals("øfoo", new SimpleParser("øfoo bar").readIdentifierPart());
    assertNull(new SimpleParser("\\foo").readIdentifierPart());
    assertNull(new SimpleParser("1foo").readIdentifierPart());
    assertNull(new SimpleParser("-foo").readIdentifierPart());
    assertNull(new SimpleParser("$foo").readIdentifierPart());
  }

  @Test
  public void testReadTableOrIndexName() {
    assertEquals(new TableOrIndexName("foo"), new SimpleParser("foo .bar").readTableOrIndexName());
    // The following is an invalid name, but the simple parser should just accept this and let the
    // backend return an error.
    assertEquals(
        new TableOrIndexName("foo", ""), new SimpleParser("foo. bar").readTableOrIndexName());
    assertNull(new SimpleParser(".bar").readTableOrIndexName());
    assertEquals(
        new TableOrIndexName("foo", ""), new SimpleParser("foo.\"bar").readTableOrIndexName());

    assertEquals(new TableOrIndexName("foo"), new SimpleParser("foo bar").readTableOrIndexName());
    assertEquals(new TableOrIndexName("foo"), new SimpleParser("foo").readTableOrIndexName());
    assertEquals(
        new TableOrIndexName("\"foo\""), new SimpleParser("\"foo\" bar").readTableOrIndexName());
    assertEquals(
        new TableOrIndexName("\"foo\""), new SimpleParser("\"foo\"").readTableOrIndexName());
    assertEquals(new TableOrIndexName("foo"), new SimpleParser(" foo bar").readTableOrIndexName());
    assertEquals(new TableOrIndexName("foo"), new SimpleParser("\tfoo").readTableOrIndexName());
    assertEquals(
        new TableOrIndexName("\"foo\""), new SimpleParser("\n\"foo\" bar").readTableOrIndexName());
    assertEquals(
        new TableOrIndexName("\"foo\""), new SimpleParser("    \"foo\"").readTableOrIndexName());
    assertEquals(
        new TableOrIndexName("\"foo\"\"bar\""),
        new SimpleParser("\"foo\"\"bar\"").readTableOrIndexName());
    assertEquals(
        new TableOrIndexName("foo"), new SimpleParser("foo\"bar\"").readTableOrIndexName());
    assertEquals(
        new TableOrIndexName("foo", "bar"), new SimpleParser("foo.bar").readTableOrIndexName());
    assertEquals(new TableOrIndexName("foo"), new SimpleParser("foo").readTableOrIndexName());
    assertEquals(
        new TableOrIndexName("\"foo\"", "bar"),
        new SimpleParser("\"foo\".bar").readTableOrIndexName());
    assertEquals(
        new TableOrIndexName("\"foo\"", "\"bar\""),
        new SimpleParser("\"foo\".\"bar\"").readTableOrIndexName());
    assertEquals(
        new TableOrIndexName("\"foo\""), new SimpleParser("\"foo\"").readTableOrIndexName());
    assertNull(new SimpleParser("\"foo").readTableOrIndexName());
  }

  @Test
  public void testParseExpression() {
    assertEquals("foo bar", new SimpleParser("foo bar").parseExpression());
    assertEquals("foo", new SimpleParser("foo").parseExpression());
    assertEquals("\"foo\" bar", new SimpleParser("\"foo\" bar").parseExpression());
    assertEquals("\"foo\"", new SimpleParser("\"foo\"").parseExpression());
    assertEquals("foo bar", new SimpleParser(" foo bar").parseExpression());
    assertEquals("foo", new SimpleParser("\tfoo").parseExpression());
    assertEquals("\"foo\" bar", new SimpleParser("\n\"foo\" bar").parseExpression());
    assertEquals("\"foo\"", new SimpleParser("    \"foo\"").parseExpression());

    assertEquals("foo+bar", new SimpleParser("foo+bar").parseExpression());
    assertEquals("foo + bar", new SimpleParser("foo + bar").parseExpression());

    assertEquals("foo(bar)", new SimpleParser("foo(bar)").parseExpression());
    assertEquals("foo", new SimpleParser("foo, bar").parseExpression());
    assertEquals("\"foo,bar\"", new SimpleParser("\"foo,bar\", bar").parseExpression());
    assertEquals("\"foo\"", new SimpleParser("\"foo\"").parseExpression());
    assertEquals("foo bar", new SimpleParser(" foo bar").parseExpression());
    assertEquals("foo", new SimpleParser("\tfoo").parseExpression());
    assertEquals("\"foo\" bar", new SimpleParser("\n\"foo\" bar").parseExpression());
    assertEquals("\"foo\n\"", new SimpleParser("    \"foo\n\"").parseExpression());
    assertEquals("foo(bar, test)", new SimpleParser("foo(bar, test)").parseExpression());
    assertEquals("(foo(bar, test))", new SimpleParser("(foo(bar, test))  ").parseExpression());
    assertEquals("(foo(bar, test))", new SimpleParser("  (foo(bar, test)),bar").parseExpression());
    assertEquals("(foo(bar, test))", new SimpleParser("  (foo(bar, test)),bar").parseExpression());
    assertEquals(
        "(foo('bar, test'))", new SimpleParser("  (foo('bar, test')),bar").parseExpression());
    assertEquals(
        "(foo('bar\", test'))", new SimpleParser("  (foo('bar\", test')),bar").parseExpression());
    assertEquals(
        "(foo('bar'', test'))", new SimpleParser("  (foo('bar'', test')),bar").parseExpression());
    assertEquals("''", new SimpleParser("''").parseExpression());
    assertEquals("''''", new SimpleParser("''''").parseExpression());
    assertEquals("'\"'", new SimpleParser("'\"'").parseExpression());

    assertNull(new SimpleParser("\"foo").parseExpression());
    assertNull(new SimpleParser("foo(").parseExpression());
    assertEquals("foo(bar, test)", new SimpleParser("foo(bar, test)) bar").parseExpression());
    assertNull(new SimpleParser("foo((bar, test) bar").parseExpression());
    assertEquals("foo", new SimpleParser("foo)(").parseExpression());
  }

  @Test
  public void testParseExpressionList() {
    assertEquals(Arrays.asList("foo", "bar"), new SimpleParser("foo, bar").parseExpressionList());
    assertEquals(Collections.singletonList("foo"), new SimpleParser("foo").parseExpressionList());
    assertEquals(
        Collections.singletonList("\"foo\" bar"),
        new SimpleParser("\"foo\" bar").parseExpressionList());
    assertEquals(
        Collections.singletonList("\"foo\""), new SimpleParser("\"foo\"").parseExpressionList());
    assertEquals(
        Collections.singletonList("foo bar"), new SimpleParser(" foo bar").parseExpressionList());
    assertEquals(Collections.singletonList("foo"), new SimpleParser("\tfoo").parseExpressionList());
    assertEquals(
        Collections.singletonList("\"foo\" bar"),
        new SimpleParser("\n\"foo\" bar").parseExpressionList());
    assertEquals(
        Collections.singletonList("\"foo\""),
        new SimpleParser("    \"foo\"").parseExpressionList());

    assertEquals(
        Collections.singletonList("foo(bar)"), new SimpleParser("foo(bar)").parseExpressionList());
    assertEquals(Arrays.asList("foo", "bar"), new SimpleParser("foo, bar)").parseExpressionList());
    assertEquals(
        Arrays.asList("\"foo,bar\"", "bar"),
        new SimpleParser("\"foo,bar\", bar").parseExpressionList());
    assertEquals(
        Collections.singletonList("\"foo\""), new SimpleParser("\"foo\"").parseExpressionList());
    assertEquals(
        Collections.singletonList("foo bar"), new SimpleParser(" foo bar").parseExpressionList());
    assertEquals(Collections.singletonList("foo"), new SimpleParser("\tfoo").parseExpressionList());
    assertEquals(
        Collections.singletonList("\"foo\" bar"),
        new SimpleParser("\n\"foo\" bar").parseExpressionList());
    assertEquals(
        Collections.singletonList("\"foo\n\""),
        new SimpleParser("    \"foo\n\"").parseExpressionList());
    assertEquals(
        Collections.singletonList("foo(bar, test)"),
        new SimpleParser("foo(bar, test)").parseExpressionList());
    assertEquals(
        Collections.singletonList("(foo(bar, test))"),
        new SimpleParser("(foo(bar, test))  ").parseExpressionList());
    assertEquals(
        Arrays.asList("(foo(bar, test))", "bar"),
        new SimpleParser("  (foo(bar, test)),bar").parseExpressionList());
    assertEquals(
        Arrays.asList("(foo(bar, test))", "bar"),
        new SimpleParser("  (foo(bar, test)),bar").parseExpressionList());
    assertEquals(
        Arrays.asList("(foo('bar, test'))", "bar"),
        new SimpleParser("  (foo('bar, test')),bar").parseExpressionList());
    assertEquals(
        Arrays.asList("(foo('bar\", test'))", "bar"),
        new SimpleParser("  (foo('bar\", test')),bar").parseExpressionList());
    assertEquals(
        Arrays.asList("(foo('bar'', test'))", "bar"),
        new SimpleParser("  (foo('bar'', test')),bar").parseExpressionList());
    assertEquals(Collections.singletonList("''"), new SimpleParser("''").parseExpressionList());
    assertEquals(Collections.singletonList("''''"), new SimpleParser("''''").parseExpressionList());
    assertEquals(Collections.singletonList("'\"'"), new SimpleParser("'\"'").parseExpressionList());

    assertNull(new SimpleParser("\"foo").parseExpressionList());
    assertNull(new SimpleParser("foo(").parseExpressionList());
    assertEquals(
        Collections.singletonList("foo(bar, test)"),
        new SimpleParser("foo(bar, test)) bar").parseExpressionList());
    assertNull(new SimpleParser("foo((bar, test) bar").parseExpressionList());
    assertEquals(Collections.singletonList("foo"), new SimpleParser("foo)(").parseExpressionList());
  }

  @Test
  public void testParseExpressionUntil() {
    assertEquals(
        "insert into foo values ('select')",
        new SimpleParser("insert into foo values ('select')")
            .parseExpressionUntilKeyword(ImmutableList.of("select")));
    assertEquals(
        "insert into foo",
        new SimpleParser("insert into foo select * from bar")
            .parseExpressionUntilKeyword(ImmutableList.of("select")));
    assertEquals(
        "insert into foo values ('''select''')",
        new SimpleParser("insert into foo values ('''select''')")
            .parseExpressionUntilKeyword(ImmutableList.of("select")));
    assertEquals(
        "insert into foo (\"''\")",
        new SimpleParser("insert into foo (\"''\") select * from bar")
            .parseExpressionUntilKeyword(ImmutableList.of("select")));
    assertEquals(
        "insert into foo values ('''select''')",
        new SimpleParser("insert into foo values ('''select''') select 1")
            .parseExpressionUntilKeyword(ImmutableList.of("select")));
    assertEquals(
        "select \"insert\" from bar",
        new SimpleParser("select \"insert\" from bar")
            .parseExpressionUntilKeyword(ImmutableList.of("insert")));
    assertEquals(
        "select \"\"\"insert\"\"\" from bar",
        new SimpleParser("select \"\"\"insert\"\"\" from bar")
            .parseExpressionUntilKeyword(ImmutableList.of("insert")));
    assertEquals(
        "insert into foo (\"\"\"\")",
        new SimpleParser("insert into foo (\"\"\"\") select * from bar")
            .parseExpressionUntilKeyword(ImmutableList.of("select")));
  }

  @Test
  public void testParseExpressionUntilOneOfSeveralKeywords() {
    // The expression stops at whichever keyword occurs first, regardless of its position in the
    // list.
    assertEquals(
        "select * from foo where id=1",
        new SimpleParser("select * from foo where id=1 order by name")
            .parseExpressionUntilKeyword(ImmutableList.of("order", "limit", "offset")));
    assertEquals(
        "select * from foo where id=1",
        new SimpleParser("select * from foo where id=1 order by name")
            .parseExpressionUntilKeyword(ImmutableList.of("limit", "offset", "order")));
    assertEquals(
        "select * from foo where id=1 limit 10",
        new SimpleParser("select * from foo where id=1 limit 10 offset 5")
            .parseExpressionUntilKeyword(ImmutableList.of("offset", "for")));

    // No keyword matches, so the whole expression is returned.
    assertEquals(
        "select * from foo where id=1",
        new SimpleParser("select * from foo where id=1")
            .parseExpressionUntilKeyword(ImmutableList.of("limit", "offset")));
    assertEquals(
        "select * from foo where id=1",
        new SimpleParser("select * from foo where id=1")
            .parseExpressionUntilKeyword(ImmutableList.of()));

    // Keywords are only checked at the start parentheses level if that is requested.
    assertEquals(
        "foo(order by)",
        new SimpleParser("foo(order by) order by x")
            .parseExpressionUntilKeyword(ImmutableList.of("limit", "order"), true, true));

    // Whitespace and comments before keywords are handled properly.
    assertEquals(
        "select * from foo where id=1",
        new SimpleParser("select * from foo where id=1   \t\n   order by name")
            .parseExpressionUntilKeyword(ImmutableList.of("order", "limit", "offset")));
    assertEquals(
        "select * from foo where id=1",
        new SimpleParser("select * from foo where id=1 /* comment */ order by name")
            .parseExpressionUntilKeyword(ImmutableList.of("order", "limit", "offset")));
    assertEquals(
        "select * from foo where id=1",
        new SimpleParser("select * from foo where id=1 -- comment\n order by name")
            .parseExpressionUntilKeyword(ImmutableList.of("order", "limit", "offset")));

    // Case-insensitivity in expression keywords.
    assertEquals(
        "select * from foo where id=1",
        new SimpleParser("select * from foo where id=1 ORDER BY name")
            .parseExpressionUntilKeyword(ImmutableList.of("order", "limit", "offset")));

    // Keyword that appears as part of an identifier does not terminate prematurely.
    assertEquals(
        "select * from foo where order_id=1",
        new SimpleParser("select * from foo where order_id=1 order by name")
            .parseExpressionUntilKeyword(ImmutableList.of("order", "limit", "offset")));

    // Expression with trailing whitespace when no keyword matches.
    assertEquals(
        "select * from foo where id=1",
        new SimpleParser("select * from foo where id=1   ")
            .parseExpressionUntilKeyword(ImmutableList.of("limit", "offset")));
  }

  @Test
  public void testParseCommand() {
    assertEquals("SELECT", parseCommand("select * from foo"));
    assertEquals("INSERT", parseCommand("insert into foo values (1, 'One')"));
    assertEquals("SELECT", parseCommand("/* this is a comment */ select * from foo"));
    assertEquals("CREATE", parseCommand("/* ddl statements are also supported */create table foo"));

    assertEquals(
        "UPDATE", parseCommand("with my_cte as (select * from foo) update bar set col1='one'"));
    assertEquals(
        "UPDATE",
        parseCommand(
            "with my_cte as (select * from foo), my_cte2 as (select * from bar) update bar set col1='one'"));
    assertEquals(
        "UPDATE",
        parseCommand(
            "with my_cte as (select * from foo), my_cte2 as (select * from bar) /* this is a comment*/update bar set col1='one'"));
    assertEquals(
        "UPDATE",
        parseCommand(
            "with my_cte as (select * from foo) -- also a comment\n, my_cte2 as (select * from bar) /* this is a comment*/update bar set col1='one'"));
    assertEquals(
        "UPSERT", parseCommand("with my_cte as (select * from foo) upsert bar set col1='one'"));
    assertEquals(
        "SELECT",
        parseCommand(
            "WITH temp (value) as (SELECT avg(id) FROM users) SELECT id FROM users, temp ORDER BY id"));
    assertEquals(
        "SELECT",
        parseCommand(
            "WITH temp (col1,/*comment*/col2, col3) as (SELECT avg(id) FROM users) SELECT id FROM users, temp ORDER BY id"));

    // The parser returns 'WITH' as the command tag if the CTE appears to be invalid.
    assertEquals(
        "WITH", parseCommand("with my_cte as (select * from foo update bar set col1='one'"));
    assertEquals(
        "WITH", parseCommand("with my_cte as (select * from foo), update bar set col1='one'"));
    assertEquals("WITH", parseCommand("with my_cte (select * from foo) update bar set col1='one'"));
    assertEquals(
        "WITH", parseCommand("with my_cte.bar as (select * from foo) update bar set col1='one'"));
    assertEquals("WITH", parseCommand("with (select * from foo update bar set col1='one'"));
    assertEquals("WITH", parseCommand("with 1 as (select * from foo update bar set col1='one'"));
    assertEquals(
        "WITH", parseCommand("with my_cte as select * from foo update bar set col1='one'"));

    assertEquals("WITH", parseCommand("with my_cte as (select * from foo)"));
    assertEquals("", parseCommand("/*only a comment*/"));
    assertEquals("WITH", parseCommand("with my_cte () as (select * from foo)"));
    assertEquals("WITH", parseCommand("with my_cte (,) as (select * from foo)"));
    assertEquals("WITH", parseCommand("with my_cte (bar"));
    assertEquals("WITH", parseCommand("with my_cte (bar-"));
    assertEquals("WITH", parseCommand("with my_cte (bar/"));

    assertEquals("WITH", parseCommand("with my_cte as (select * from foo)"));
    assertEquals("", parseCommand("/*only a comment*/"));

    assertEquals(
        "UPDATE", parseCommand("with my_cte as (select a/b from foo) update bar set col1='one'"));
    assertEquals(
        "UPDATE", parseCommand("with my_cte as (select a*b from foo) update bar set col1='one'"));
    assertEquals(
        "UPDATE", parseCommand("with my_cte as (select a-b from foo) update bar set col1='one'"));
    assertEquals(
        "UPDATE", parseCommand("with my_cte as (select a / b from foo) update bar set col1='one'"));
    assertEquals(
        "UPDATE", parseCommand("with my_cte as (select a * b from foo) update bar set col1='one'"));
    assertEquals(
        "UPDATE", parseCommand("with my_cte as (select a - b from foo) update bar set col1='one'"));

    assertEquals("SELECT", parseCommand("(select * from foo)"));
    assertEquals("SELECT", parseCommand("((select * from foo))"));
    assertEquals("SELECT", parseCommand("(((select * from foo)))"));
    assertEquals("SELECT", parseCommand("( ( ( select 1 ) ) )"));
    assertEquals("SELECT", parseCommand("/* this is a comment */ (select * from foo)"));
    assertEquals("SELECT", parseCommand("(/* this is a comment */ select * from foo)"));
    assertEquals("SELECT", parseCommand("(select 1) union (select 2)"));
    assertEquals("SELECT", parseCommand("(select 1) order by 1"));
    assertEquals(
        "SELECT", parseCommand("with my_cte as (select * from foo) (select * from my_cte)"));
    assertEquals(
        "SELECT", parseCommand("with my_cte as (select * from foo) ((select * from my_cte))"));
    assertEquals(
        "SELECT", parseCommand("(with my_cte as (select * from foo) select * from my_cte)"));
    assertEquals(
        "SELECT", parseCommand("((with my_cte as (select * from foo) ((select * from my_cte))))"));
    assertEquals(
        "SELECT", parseCommand("with recursive my_cte as (select 1) select * from my_cte"));
    assertEquals(
        "SELECT", parseCommand("(with recursive my_cte as (select 1) (select * from my_cte))"));
    assertEquals("WITH", parseCommand("(with my_cte as (select * from foo))"));
    assertEquals("UPDATE", parseCommand("with my_cte as (select 1, 2) update bar set col1='one'"));
    assertEquals("SELECT", parseCommand("with my_cte as (select 1, 2) select * from my_cte"));
    assertEquals(
        "SELECT",
        parseCommand(
            "with my_cte as (select 1, 2), my_cte2 as (select 3, 4) select * from my_cte"));
    assertEquals(
        "UPDATE",
        parseCommand(
            "(with my_cte as (select 1, 2), my_cte2 as (select 3, 4) update bar set col1='one')"));
    assertEquals(
        "UPDATE",
        parseCommand("with my_cte as (select count(*) from foo) update bar set col1='one'"));
    assertEquals(
        "UPDATE", parseCommand("with my_cte as (select (1) from foo) update bar set col1='one'"));
    assertEquals(
        "SELECT", parseCommand("with my_cte as materialized (select 1) select * from my_cte"));
    assertEquals(
        "SELECT", parseCommand("with my_cte as not materialized (select 1) select * from my_cte"));
    assertEquals(
        "SELECT", parseCommand("(with my_cte as materialized (select 1) select * from my_cte)"));
    assertEquals("", parseCommand("()"));
    assertEquals("", parseCommand("((  ))"));
    assertEquals("", parseCommand("(/* only a comment */)"));
  }

  @Test
  public void testIsCommand() {
    assertTrue(SimpleParser.isCommand("select", "select 1"));
    assertTrue(SimpleParser.isCommand("select", "(select 1)"));
    assertTrue(SimpleParser.isCommand("select", "((select 1))"));
    assertTrue(SimpleParser.isCommand("select", "/* comment */ (select 1)"));
    assertFalse(SimpleParser.isCommand("update", "(select 1)"));

    assertTrue(
        SimpleParser.isCommand(
            ImmutableList.of("select", "current_setting"), "select current_setting('foo')"));
    assertTrue(
        SimpleParser.isCommand(
            ImmutableList.of("select", "current_setting"), "(select current_setting('foo'))"));
    assertTrue(
        SimpleParser.isCommand(
            ImmutableList.of("select", "current_setting"), "((select current_setting('foo')))"));
    assertFalse(
        SimpleParser.isCommand(
            ImmutableList.of("select", "current_setting"), "(select other_function('foo'))"));
  }

  @Test
  public void testQuotedString() {
    QuotedString quotedString = new QuotedString(false, '\'', "'test'");
    assertEquals("test", quotedString.getValue());
    assertEquals("test", quotedString.getValue());
    assertThrows(PGException.class, () -> new QuotedString(false, '\'', "'").getValue());
    assertThrows(PGException.class, () -> new QuotedString(false, '\'', "'foo").getValue());
    assertThrows(PGException.class, () -> new QuotedString(true, '\'', "'").getValue());
    assertThrows(PGException.class, () -> new QuotedString(true, '\'', "'foo").getValue());

    assertEquals("test", new SimpleParser("'test'").readQuotedString('\'').getValue());
    assertEquals("test", new SimpleParser("e'test'").readQuotedString('\'').getValue());
    PGException exception =
        assertThrows(
            PGException.class, () -> new SimpleParser("test").readQuotedString('\'').getValue());
    assertEquals("Invalid quote character: t", exception.getMessage());
    exception =
        assertThrows(
            PGException.class,
            () -> new SimpleParser("e\"test\"").readQuotedString('\'').getValue());
    assertEquals("Invalid quote character: \"", exception.getMessage());

    exception =
        assertThrows(PGException.class, () -> new QuotedString(false, '\'', "test").getValue());
    assertEquals("test is not a valid string", exception.getMessage());
    exception =
        assertThrows(PGException.class, () -> new QuotedString(true, '\'', "test").getValue());
    assertEquals("test is not a valid string", exception.getMessage());

    exception = assertThrows(PGException.class, () -> new SimpleParser("'").readQuotedString('\''));
    assertEquals("Missing end quote character", exception.getMessage());
    exception = assertThrows(PGException.class, () -> new SimpleParser(" ").readQuotedString('\''));
    assertEquals("Unexpected end of expression", exception.getMessage());
  }

  @Test
  public void testReadDoubleQuotedString() {
    assertEquals("test", new SimpleParser("\"test\"").readDoubleQuotedString().getValue());
    assertEquals("test", new SimpleParser("e\"test\"").readDoubleQuotedString().getValue());
  }

  @Test
  public void testUnescapeQuotedStringValue() {
    assertEquals("'", unescapeQuotedStringValue("'\\''", '\''));
  }

  @Test
  public void testParserTableOrIndexName() {
    assertEquals(TableOrIndexName.of("foo"), TableOrIndexName.parse("foo"));
    assertEquals(
        TableOrIndexName.of(/* schema= */ "foo", /* name= */ "bar"),
        TableOrIndexName.parse("foo.bar"));

    assertThrows(IllegalArgumentException.class, () -> TableOrIndexName.parse(""));
    assertThrows(IllegalArgumentException.class, () -> TableOrIndexName.parse("foo.bar baz"));
  }

  @Test
  public void testReadArrayLiteral() {
    assertEquals(ImmutableList.of(), SimpleParser.readArrayLiteral("{}"));
    assertEquals(ImmutableList.of("foo"), SimpleParser.readArrayLiteral("{\"foo\"}"));
    assertEquals(
        ImmutableList.of("foo", "bar"), SimpleParser.readArrayLiteral("{\"foo\", \"bar\"}"));
    assertEquals(
        Arrays.asList("foo", "bar", null),
        SimpleParser.readArrayLiteral("{\"foo\", \"bar\", null}"));
    assertEquals(ImmutableList.of("1", "2"), SimpleParser.readArrayLiteral("{1, 2}"));
    assertEquals(ImmutableList.of("1", "2"), SimpleParser.readArrayLiteral("{\"1\", \"2\"}"));
    assertEquals(
        ImmutableList.of("{\"foo\": \"bar\"}"),
        SimpleParser.readArrayLiteral("{\"{\\\"foo\\\": \\\"bar\\\"}\"}"));

    assertThrows(PGException.class, () -> SimpleParser.readArrayLiteral("1, 2"));
    assertThrows(PGException.class, () -> SimpleParser.readArrayLiteral("{1, 2"));
    assertThrows(PGException.class, () -> SimpleParser.readArrayLiteral("1, 2}"));
    assertThrows(PGException.class, () -> SimpleParser.readArrayLiteral("{1, 2} extra token"));

    assertEquals(ImmutableList.of("foo", "bar"), SimpleParser.readArrayLiteral("{foo, bar}"));
    assertEquals(
        ImmutableList.of("foo 1", "bar 2"), SimpleParser.readArrayLiteral("{foo 1, bar 2}"));
    assertEquals(
        ImmutableList.of("{\"k\":\"\"}"),
        SimpleParser.readArrayLiteral("{\"{\\\"k\\\":\\\"\\\"}\"}"));
    assertEquals(ImmutableList.of("--foo"), SimpleParser.readArrayLiteral("{--foo}"));
    assertEquals(ImmutableList.of("a", "--", "b"), SimpleParser.readArrayLiteral("{a, --, b}"));
    assertEquals(ImmutableList.of("/*comment*/"), SimpleParser.readArrayLiteral("{/*comment*/}"));
    assertEquals(ImmutableList.of("C:\\user"), SimpleParser.readArrayLiteral("{\"C:\\\\user\"}"));
    assertEquals(
        ImmutableList.of("a\\n", "b\\u1234"),
        SimpleParser.readArrayLiteral("{\"a\\\\n\", \"b\\\\u1234\"}"));
    assertEquals(ImmutableList.of(",", "}"), SimpleParser.readArrayLiteral("{\\,, \\}}"));
    assertEquals(
        Arrays.asList("foo", "null", null),
        SimpleParser.readArrayLiteral("{\"foo\", \\null, null}"));
    assertEquals(ImmutableList.of("1", "2"), SimpleParser.readArrayLiteral("[1:2]={1, 2}"));

    assertThrows(PGException.class, () -> SimpleParser.readArrayLiteral("{1,}"));
    assertThrows(PGException.class, () -> SimpleParser.readArrayLiteral("{,1}"));
    assertThrows(PGException.class, () -> SimpleParser.readArrayLiteral("{1,,2}"));
    assertThrows(PGException.class, () -> SimpleParser.readArrayLiteral("{\"foo\"bar}"));
    assertThrows(PGException.class, () -> SimpleParser.readArrayLiteral("{foo\"bar}"));
  }

  @Test
  public void testReadQueryParameter() {
    assertEquals("$1", new SimpleParser("$1").readQueryParameter());
    assertEquals("$9999999", new SimpleParser("$9999999").readQueryParameter());
    assertEquals("$1", new SimpleParser("  \n\t /*comment*/$1\n--comment\n").readQueryParameter());

    assertNull(new SimpleParser("foo").readQueryParameter());
    assertNull(new SimpleParser("   ").readQueryParameter());
    assertNull(new SimpleParser("$foo").readQueryParameter());
    assertNull(new SimpleParser("$").readQueryParameter());
    assertNull(new SimpleParser("$ ").readQueryParameter());
    assertNull(new SimpleParser("").readQueryParameter());
  }

  @Test
  public void testAddLimitIfParameterizedOffset() {
    Statement statement;

    statement = Statement.of("select * from foo");
    assertSame(
        statement,
        addLimitIfParameterizedOffset(statement, statement.getSql().toLowerCase(Locale.ENGLISH)));
    statement = Statement.newBuilder("select * from foo where id=$1").bind("p1").to(1L).build();
    assertSame(
        statement,
        addLimitIfParameterizedOffset(statement, statement.getSql().toLowerCase(Locale.ENGLISH)));
    statement = Statement.of("select * from foo limit 1");
    assertSame(
        statement,
        addLimitIfParameterizedOffset(statement, statement.getSql().toLowerCase(Locale.ENGLISH)));
    statement = Statement.of("select * from foo limit 1 offset 1");
    assertSame(
        statement,
        addLimitIfParameterizedOffset(statement, statement.getSql().toLowerCase(Locale.ENGLISH)));
    statement = Statement.of("select * from foo offset 1");
    assertSame(
        statement,
        addLimitIfParameterizedOffset(statement, statement.getSql().toLowerCase(Locale.ENGLISH)));
    statement =
        Statement.newBuilder("select * from (select id from bar limit 1) where id=$1")
            .bind("p1")
            .to(1L)
            .build();
    assertSame(
        statement,
        addLimitIfParameterizedOffset(statement, statement.getSql().toLowerCase(Locale.ENGLISH)));
    statement =
        Statement.newBuilder("select * from (select id from bar offset 1) where id=$1")
            .bind("p1")
            .to(1L)
            .build();
    assertSame(
        statement,
        addLimitIfParameterizedOffset(statement, statement.getSql().toLowerCase(Locale.ENGLISH)));
    statement =
        Statement.newBuilder("select * from (select id from bar limit 1 offset 1) where id=$1")
            .bind("p1")
            .to(1L)
            .build();
    assertSame(
        statement,
        addLimitIfParameterizedOffset(statement, statement.getSql().toLowerCase(Locale.ENGLISH)));
    statement =
        Statement.newBuilder("select * from (select id from bar limit $1 offset $2) where id=$3")
            .bind("p1")
            .to(1L)
            .bind("p2")
            .to(1L)
            .bind("p3")
            .to(1L)
            .build();
    assertSame(
        statement,
        addLimitIfParameterizedOffset(statement, statement.getSql().toLowerCase(Locale.ENGLISH)));
    // The replacement is only done in the outer main query and not in any sub queries.
    statement =
        Statement.newBuilder("select * from (select id from bar offset $1) where id=$2")
            .bind("p1")
            .to(1L)
            .bind("p2")
            .to(1L)
            .build();
    assertSame(
        statement,
        addLimitIfParameterizedOffset(statement, statement.getSql().toLowerCase(Locale.ENGLISH)));
    statement =
        Statement.newBuilder("select * from foo where id=$1 limit $2 offset $3")
            .bind("p1")
            .to(1L)
            .bind("p2")
            .to(1L)
            .bind("p3")
            .to(1L)
            .build();
    assertSame(
        statement,
        addLimitIfParameterizedOffset(statement, statement.getSql().toLowerCase(Locale.ENGLISH)));
    statement =
        Statement.newBuilder("select * from foo where id=$1 offset $2 limit $3")
            .bind("p1")
            .to(1L)
            .bind("p2")
            .to(1L)
            .bind("p3")
            .to(1L)
            .build();
    assertSame(
        statement,
        addLimitIfParameterizedOffset(statement, statement.getSql().toLowerCase(Locale.ENGLISH)));
    statement =
        Statement.newBuilder("select * from foo where id=$1 limit $2")
            .bind("p1")
            .to(1L)
            .bind("p2")
            .to(1L)
            .build();
    assertSame(
        statement,
        addLimitIfParameterizedOffset(statement, statement.getSql().toLowerCase(Locale.ENGLISH)));
    statement =
        Statement.newBuilder("select * from foo where id=$1 offset $2")
            .bind("p1")
            .to(1L)
            .bind("p2")
            .to((Long) null)
            .build();
    assertEquals(
        Statement.newBuilder("select * from foo where id=$1 offset $2 limit 4611686018427387903")
            .bind("p1")
            .to(1L)
            .bind("p2")
            .to((Long) null)
            .build(),
        addLimitIfParameterizedOffset(statement, statement.getSql().toLowerCase(Locale.ENGLISH)));

    statement =
        Statement.newBuilder("select * from foo where id=$1 offset $2")
            .bind("p1")
            .to(1L)
            .bind("p2")
            .to(1L)
            .build();
    assertEquals(
        Statement.newBuilder("select * from foo where id=$1 offset $2 limit 4611686018427387903")
            .bind("p1")
            .to(1L)
            .bind("p2")
            .to(1L)
            .build(),
        addLimitIfParameterizedOffset(statement, statement.getSql().toLowerCase(Locale.ENGLISH)));
    statement =
        Statement.newBuilder("select * from foo where id=$1   offset   $2   ")
            .bind("p1")
            .to(1L)
            .bind("p2")
            .to(1L)
            .build();
    assertEquals(
        Statement.newBuilder(
                "select * from foo where id=$1   offset   $2    limit 4611686018427387903")
            .bind("p1")
            .to(1L)
            .bind("p2")
            .to(1L)
            .build(),
        addLimitIfParameterizedOffset(statement, statement.getSql().toLowerCase(Locale.ENGLISH)));
    statement =
        Statement.newBuilder("select * from foo where id=$1 offset $2 /* some comment */")
            .bind("p1")
            .to(1L)
            .bind("p2")
            .to(1L)
            .build();
    assertEquals(
        Statement.newBuilder(
                "select * from foo where id=$1 offset $2 /* some comment */ limit 4611686018427387903")
            .bind("p1")
            .to(1L)
            .bind("p2")
            .to(1L)
            .build(),
        addLimitIfParameterizedOffset(statement, statement.getSql().toLowerCase(Locale.ENGLISH)));
    statement =
        Statement.newBuilder(
                "select * from foo where id=$1 offset -- Single line comment\n$2 /* some comment */")
            .bind("p1")
            .to(1L)
            .bind("p2")
            .to(1L)
            .build();
    assertEquals(
        Statement.newBuilder(
                "select * from foo where id=$1 offset -- Single line comment\n$2 /* some comment */ limit 4611686018427387903")
            .bind("p1")
            .to(1L)
            .bind("p2")
            .to(1L)
            .build(),
        addLimitIfParameterizedOffset(statement, statement.getSql().toLowerCase(Locale.ENGLISH)));
    // This is an invalid query. That will be caught by the backend parser.
    statement =
        Statement.newBuilder("select * from foo where id=$1 offset $2 offset $3")
            .bind("p1")
            .to(1L)
            .bind("p2")
            .to(1L)
            .bind("p3")
            .to(1L)
            .build();
    assertSame(
        statement,
        addLimitIfParameterizedOffset(statement, statement.getSql().toLowerCase(Locale.ENGLISH)));

    statement = Statement.of("select * from foo where id=$1 offset $2");
    assertEquals(
        Statement.of("select * from foo where id=$1 offset $2 limit 4611686018427387903"),
        addLimitIfParameterizedOffset(statement, statement.getSql().toLowerCase(Locale.ENGLISH)));
  }

  @Test
  public void testReadIntegerLiteral() {
    assertEquals(1L, new SimpleParser("1").readIntegerLiteral().longValue());
    assertEquals(-1L, new SimpleParser("-1").readIntegerLiteral().longValue());
    assertEquals(100L, new SimpleParser("100").readIntegerLiteral().longValue());
    assertEquals(1L, new SimpleParser(" 1").readIntegerLiteral().longValue());
    assertEquals(1L, new SimpleParser("1 ").readIntegerLiteral().longValue());
    assertEquals(1L, new SimpleParser("\n1\t").readIntegerLiteral().longValue());
    assertEquals(1L, new SimpleParser("/* comment */1--foo").readIntegerLiteral().longValue());

    assertNull(new SimpleParser("foo").readIntegerLiteral());
    assertNull(new SimpleParser("").readIntegerLiteral());
    assertNull(new SimpleParser("+-1").readIntegerLiteral());
    assertNull(new SimpleParser("-+1").readIntegerLiteral());
  }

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
        replaceOutsideLiteralsAndComments("select foo, 'foo', foo", s -> s.replace("foo", "x")));
    assertEquals(
        "E'foo\\'foo' bar",
        replaceOutsideLiteralsAndComments("E'foo\\'foo' foo", s -> s.replace("foo", "bar")));
    assertEquals(
        "select $a$foo$$a$, bar",
        replaceOutsideLiteralsAndComments("select $a$foo$$a$, foo", s -> s.replace("foo", "bar")));
    // Identifier containing '$' must not be treated as a dollar-quoted literal.
    assertEquals(
        "select col$a$bar$a$ from bar",
        replaceOutsideLiteralsAndComments(
            "select col$a$foo$a$ from foo", s -> s.replace("foo", "bar")));
    assertEquals(
        "select bar, e",
        replaceOutsideLiteralsAndComments("select foo, e", s -> s.replace("foo", "bar")));
    assertEquals(
        "select bar, $",
        replaceOutsideLiteralsAndComments("select foo, $", s -> s.replace("foo", "bar")));
    assertEquals(
        "select $ + $, bar",
        replaceOutsideLiteralsAndComments("select $ + $, foo", s -> s.replace("foo", "bar")));
    assertEquals(
        "select E'foo''foo', E'\\\\', bar",
        replaceOutsideLiteralsAndComments(
            "select E'foo''foo', E'\\\\', foo", s -> s.replace("foo", "bar")));
    assertEquals(
        "select 123e'foo\\' and bar = 1, col_e'foo\\' and bar = 2",
        replaceOutsideLiteralsAndComments(
            "select 123e'foo\\' and foo = 1, col_e'foo\\' and foo = 2",
            s -> s.replace("foo", "bar")));
  }
}
