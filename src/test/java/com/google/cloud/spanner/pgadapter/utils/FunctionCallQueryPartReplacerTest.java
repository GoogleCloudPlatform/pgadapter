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

import static org.junit.Assert.assertEquals;

import com.google.cloud.Tuple;
import com.google.cloud.spanner.pgadapter.utils.QueryPartReplacer.ReplacementStatus;
import com.google.common.base.Strings;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class FunctionCallQueryPartReplacerTest {

  @Test
  public void testReplace() {
    QueryPartReplacer replacer =
        FunctionCallQueryPartReplacer.replace(
            "pg_get_indexdef", "'CREATE INDEX ON USING btree ( )'::varchar AS pg_get_indexdef");
    Tuple<String, ReplacementStatus> result =
        replacer.replace(
            "SELECT pg_get_indexdef(coalesce(i.indexrelid, 0)), 'pg_get_indexdef(x)' FROM pg_index");
    assertEquals(
        "SELECT 'CREATE INDEX ON USING btree ( )'::varchar AS pg_get_indexdef, "
            + "'pg_get_indexdef(x)' FROM pg_index",
        result.x());
    assertEquals(ReplacementStatus.CONTINUE, result.y());
  }

  @Test
  public void testReplaceCaseInsensitiveWithOptionalAs() {
    QueryPartReplacer replacer =
        FunctionCallQueryPartReplacer.replaceCaseInsensitiveWithOptionalAs(
            "current_setting", "''::varchar AS ", "''::varchar");
    assertEquals(
        "SELECT ''::varchar AS cfg, ''::varchar, CURRENT_SETTING('x' /* unclosed",
        replacer
            .replace(
                "SELECT CURRENT_SETTING('search_path') /* c */ AS cfg, "
                    + "current_setting('timezone'), CURRENT_SETTING('x' /* unclosed")
            .x());
  }

  @Test
  public void testReplaceWhenFollowedByAs() {
    QueryPartReplacer replacer =
        FunctionCallQueryPartReplacer.replaceWhenFollowedByAs("pg_get_constraintdef", "conbin AS ");
    assertEquals(
        "SELECT pg_get_constraintdef(oid), conbin AS def, "
            + "pg_get_constraintdef(conbin AS inner_def) FROM pg_constraint",
        replacer
            .replace(
                "SELECT pg_get_constraintdef(oid), pg_get_constraintdef(oid) AS def, "
                    + "pg_get_constraintdef(pg_get_constraintdef(x) AS inner_def) FROM pg_constraint")
            .x());
  }

  @Test
  public void testReplaceWithSecondArgOptionalAs() {
    QueryPartReplacer replacer =
        FunctionCallQueryPartReplacer.replaceWithSecondArgOptionalAs(
            "pg_catalog.obj_description",
            "'pg_class'",
            "''::varchar AS ",
            "''::varchar AS obj_description");
    assertEquals(
        "SELECT ''::varchar AS comment, "
            + "''::varchar AS obj_description, "
            + "pg_catalog.obj_description(''::varchar AS obj_description, 'pg_proc') "
            + "FROM pg_class c",
        replacer
            .replace(
                "SELECT pg_catalog.obj_description(c.oid, 'pg_class') AS comment, "
                    + "pg_catalog.obj_description(c.oid, 'pg_class'), "
                    + "pg_catalog.obj_description(pg_catalog.obj_description(c.oid, 'pg_class'), 'pg_proc') "
                    + "FROM pg_class c")
            .x());
  }

  @Test
  public void testDeeplyNestedIgnoredCalls() {
    // Deeply nested ignored outer calls do not overflow the stack and still rewrite the innermost
    // matching call.
    int depth = 5000;
    QueryPartReplacer replacer =
        FunctionCallQueryPartReplacer.replaceWhenFollowedByAs("fn", "replaced AS ");
    String nestedSql =
        "SELECT " + Strings.repeat("fn(", depth) + "fn(a) AS alias" + Strings.repeat(")", depth);
    String expected =
        "SELECT " + Strings.repeat("fn(", depth) + "replaced AS alias" + Strings.repeat(")", depth);
    assertEquals(expected, replacer.replace(nestedSql).x());
  }
}
