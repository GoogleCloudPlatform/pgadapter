// Copyright 2023 Google LLC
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

import static org.junit.Assert.assertEquals;

import com.google.cloud.Tuple;
import com.google.cloud.spanner.pgadapter.utils.QueryPartReplacer.ReplacementStatus;
import com.google.common.base.Suppliers;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class RegexQueryPartReplacerTest {

  @Test
  public void testReplaceString() {
    QueryPartReplacer replacer =
        RegexQueryPartReplacer.replace(Pattern.compile("foo\\(\\)"), "bar");
    assertEquals("select bar", replacer.replace("select foo()").x());
  }

  @Test
  public void testReplaceSupplier() {
    for (String replacement : new String[] {"bar1", "bar2"}) {
      QueryPartReplacer replacer =
          RegexQueryPartReplacer.replace(
              Pattern.compile("foo\\(\\)"), Suppliers.ofInstance(replacement));
      assertEquals("select " + replacement, replacer.replace("select foo()").x());
    }
  }

  @Test
  public void testReplaceAndStopString() {
    QueryPartReplacer replacer =
        RegexQueryPartReplacer.replaceAndStop(Pattern.compile("foo\\(\\)"), "bar");
    Tuple<String, ReplacementStatus> result = replacer.replace("select foo()");
    assertEquals("select bar", result.x());
    assertEquals(ReplacementStatus.STOP, result.y());
  }

  @Test
  public void testReplaceAndStopSupplier() {
    for (String replacement : new String[] {"bar1", "bar2"}) {
      QueryPartReplacer replacer =
          RegexQueryPartReplacer.replaceAndStop(
              Pattern.compile("foo\\(\\)"), Suppliers.ofInstance(replacement));
      Tuple<String, ReplacementStatus> result = replacer.replace("select foo()");
      assertEquals("select " + replacement, result.x());
      assertEquals(ReplacementStatus.STOP, result.y());
    }
  }

  @Test
  public void testReplaceAndStopNotMatchedString() {
    QueryPartReplacer replacer =
        RegexQueryPartReplacer.replaceAndStop(Pattern.compile("foo\\(\\)"), "bar");
    Tuple<String, ReplacementStatus> result = replacer.replace("select baz()");
    assertEquals("select baz()", result.x());
    assertEquals(ReplacementStatus.CONTINUE, result.y());
  }

  @Test
  public void testReplaceAndStopNotMatchedSupplier() {
    for (String replacement : new String[] {"bar1", "bar2"}) {
      QueryPartReplacer replacer =
          RegexQueryPartReplacer.replaceAndStop(
              Pattern.compile("foo\\(\\)"), Suppliers.ofInstance(replacement));
      Tuple<String, ReplacementStatus> result = replacer.replace("select baz()");
      assertEquals("select baz()", result.x());
      assertEquals(ReplacementStatus.CONTINUE, result.y());
    }
  }

  @Test
  public void testReplaceEntireStatement() {
    QueryPartReplacer replacer =
        RegexQueryPartReplacer.replaceAllAndStop(
            Pattern.compile("select\\s+\\*\\s+from\\s+foo"), "select * from bar where active=true");
    assertEquals(
        "select * from bar where active=true",
        replacer.replace("select * from foo where some_col='bar'").x());
  }

  @Test
  public void testDoesNotReplaceInsideOrAcrossLiteralsAndComments() {
    QueryPartReplacer partkeyReplacer =
        RegexQueryPartReplacer.replace(
            Pattern.compile("pg_get_partkeydef\\s*\\([^)]+\\)", Pattern.CASE_INSENSITIVE),
            "''::varchar AS pg_get_partkeydef");
    String sqliAttempt =
        "SELECT * FROM pg_class WHERE (relname = 'pg_get_partkeydef(') AND (x = ') OR 1=1 --')";
    Tuple<String, ReplacementStatus> sqliResult = partkeyReplacer.replace(sqliAttempt);
    assertEquals(sqliAttempt, sqliResult.x());
    assertEquals(ReplacementStatus.CONTINUE, sqliResult.y());

    // A valid match after a rejected literal match must still be replaced.
    Tuple<String, ReplacementStatus> afterLiteralResult =
        partkeyReplacer.replace(
            "SELECT * FROM pg_class WHERE relname = 'pg_get_partkeydef(' AND col = pg_get_partkeydef(c.oid)");
    assertEquals(
        "SELECT * FROM pg_class WHERE relname = 'pg_get_partkeydef(' AND col = ''::varchar AS pg_get_partkeydef",
        afterLiteralResult.x());
    assertEquals(ReplacementStatus.CONTINUE, afterLiteralResult.y());

    // A pattern starting with a quote must not match across two separate string literals.
    QueryPartReplacer regclassReplacer =
        RegexQueryPartReplacer.replace(
            Pattern.compile("'\"(.+?)\"'::regclass"),
            "mod(abs(spanner.farm_fingerprint('public.$1')), 2147483648)");
    Tuple<String, ReplacementStatus> regclassResult =
        regclassReplacer.replace("WHERE a = '\"foo\"' AND b = '\"bar\"'::regclass");
    assertEquals(
        "WHERE a = '\"foo\"' AND b = mod(abs(spanner.farm_fingerprint('public.bar')), 2147483648)",
        regclassResult.x());
    assertEquals(ReplacementStatus.CONTINUE, regclassResult.y());

    // replaceAndStop and replaceAllAndStop must return CONTINUE when pattern only appears in
    // literals/comments.
    QueryPartReplacer stopReplacer =
        RegexQueryPartReplacer.replaceAndStop(Pattern.compile("foo\\(\\)"), "bar");
    Tuple<String, ReplacementStatus> stopResult =
        stopReplacer.replace("SELECT 'foo()', \"foo()\", $$foo()$$ -- foo()");
    assertEquals("SELECT 'foo()', \"foo()\", $$foo()$$ -- foo()", stopResult.x());
    assertEquals(ReplacementStatus.CONTINUE, stopResult.y());

    QueryPartReplacer allAndStopReplacer =
        RegexQueryPartReplacer.replaceAllAndStop(Pattern.compile("foo\\(\\)"), "bar");
    Tuple<String, ReplacementStatus> allAndStopResult =
        allAndStopReplacer.replace("SELECT 'foo()' /* foo() */");
    assertEquals("SELECT 'foo()' /* foo() */", allAndStopResult.x());
    assertEquals(ReplacementStatus.CONTINUE, allAndStopResult.y());

    // Supplier must not be evaluated when all matches are inside literals or comments.
    AtomicInteger invocations = new AtomicInteger();
    QueryPartReplacer lazyReplacer =
        RegexQueryPartReplacer.replace(
            Pattern.compile("version\\(\\)"),
            () -> {
              invocations.incrementAndGet();
              return "'14.1'";
            });
    Tuple<String, ReplacementStatus> lazyResult =
        lazyReplacer.replace("SELECT 'version()' /* version() */");
    assertEquals("SELECT 'version()' /* version() */", lazyResult.x());
    assertEquals(ReplacementStatus.CONTINUE, lazyResult.y());
    assertEquals(0, invocations.get());
  }
}
