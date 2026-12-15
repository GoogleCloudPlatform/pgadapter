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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.cloud.Tuple;
import com.google.cloud.spanner.Statement;
import com.google.cloud.spanner.pgadapter.session.SessionState;
import com.google.cloud.spanner.pgadapter.utils.ClientAutoDetector.WellKnownClient;
import com.google.cloud.spanner.pgadapter.utils.QueryPartReplacer;
import com.google.cloud.spanner.pgadapter.utils.QueryPartReplacer.ReplacementStatus;
import com.google.common.base.Strings;
import com.google.common.collect.ImmutableList;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class PgCatalogTest {
  @Test
  public void testReplaceCatalogTables() {
    SessionState sessionState = mock(SessionState.class);
    when(sessionState.getServerVersion()).thenReturn("14.1");
    PgCatalog catalog = new PgCatalog(sessionState, WellKnownClient.UNSPECIFIED);

    Statement statement = Statement.of("select typname from pg_catalog.pg_type where oid = 2950");
    Statement replaced = catalog.replacePgCatalogTables(statement, statement.getSql());
    assertTrue(
        replaced
            .getSql()
            .startsWith(
                "with "
                    + PgCatalog.PgNamespace.PG_NAMESPACE_CTE
                    + ",\n"
                    + PgCatalog.PgType.PG_TYPE_CTE));
    assertTrue(replaced.getSql().contains("select 2950 as oid, 'uuid' as typname"));
    assertTrue(replaced.getSql().contains("select 2951 as oid, '_uuid' as typname"));
    assertTrue(replaced.getSql().contains("select 26 as oid, 'oid' as typname"));
    assertTrue(replaced.getSql().contains("select 1028 as oid, '_oid' as typname"));
    assertTrue(replaced.getSql().endsWith("select typname from pg_type where oid = 2950"));
  }

  @Test
  public void testReplacePgAttributeTable() {
    SessionState sessionState = mock(SessionState.class);
    when(sessionState.getServerVersion()).thenReturn("14.1");
    when(sessionState.isEmulatePgClassTables()).thenReturn(true);
    PgCatalog catalog = new PgCatalog(sessionState, WellKnownClient.UNSPECIFIED);

    Statement statement =
        Statement.of("select attname, atttypid from pg_catalog.pg_attribute where attrelid = 123");
    Statement replaced = catalog.replacePgCatalogTables(statement, statement.getSql());
    assertTrue(replaced.getSql().startsWith("with " + PgCatalog.PgAttribute.PG_ATTRIBUTE_CTE));
    assertTrue(replaced.getSql().contains("when 'oid' then 26"));
    assertTrue(replaced.getSql().contains("when 'uuid' then 2950"));
    assertTrue(replaced.getSql().contains("when 'oid[]' then 1028"));
    assertTrue(replaced.getSql().contains("when 'uuid[]' then 2951"));
    assertTrue(
        replaced
            .getSql()
            .endsWith("select attname, atttypid from pg_attribute where attrelid = 123"));
  }

  @Test
  public void testReplacePgCatalogTablesChecksAllCheckPrefixes() {
    PgCatalog catalog = new PgCatalog(mock(SessionState.class), WellKnownClient.UNSPECIFIED);

    // Statements that contain none of the check prefixes are returned unchanged.
    Statement statement = Statement.of("select * from my_table");
    assertSame(statement, catalog.replacePgCatalogTables(statement, statement.getSql()));

    // 'pg_' is the first check prefix.
    Statement pgClassStatement = Statement.of("select * from pg_class");
    assertTrue(
        catalog
            .replacePgCatalogTables(pgClassStatement, pgClassStatement.getSql())
            .getSql()
            .startsWith("with pg_class as ("));

    // 'information_schema.' is the second check prefix, so the first match may not end the search.
    Statement sequencesStatement = Statement.of("select * from information_schema.sequences");
    assertTrue(
        catalog
            .replacePgCatalogTables(sequencesStatement, sequencesStatement.getSql())
            .getSql()
            .startsWith("with pg_information_schema_sequences as ("));

    // Clients can add prefixes of their own. Prisma adds '_prisma_migrations'.
    PgCatalog prismaCatalog = new PgCatalog(mock(SessionState.class), WellKnownClient.PRISMA);
    Statement prismaStatement = Statement.of("select * from _prisma_migrations");
    assertEquals(
        Statement.of("select * from prisma_migrations"),
        prismaCatalog.replacePgCatalogTables(prismaStatement, prismaStatement.getSql()));
    // Other clients do not have that prefix, so the statement is not touched.
    assertSame(
        prismaStatement, catalog.replacePgCatalogTables(prismaStatement, prismaStatement.getSql()));
  }

  @Test
  public void testAddCommonTableExpressions() {
    Statement statement = Statement.of("select * from my_table");
    PgCatalog catalog = new PgCatalog(mock(SessionState.class), WellKnownClient.UNSPECIFIED);
    assertSame(statement, catalog.addCommonTableExpressions(statement, ImmutableList.of()));
  }

  @Test
  public void testSelectVersion() {
    Statement statement = Statement.of("select version(), pg_type.* from pg_type");
    SessionState sessionState = mock(SessionState.class);
    PgCatalog catalog = new PgCatalog(sessionState, WellKnownClient.UNSPECIFIED);

    when(sessionState.getServerVersion()).thenReturn("14.1");
    assertEquals(
        Statement.of("with pg_type\n" + "select '14.1', pg_type.* from pg_type"),
        catalog.addCommonTableExpressions(statement, ImmutableList.of("pg_type")));

    when(sessionState.getServerVersion()).thenReturn("9.4");
    assertEquals(
        Statement.of("with pg_type\n" + "select '9.4', pg_type.* from pg_type"),
        catalog.addCommonTableExpressions(statement, ImmutableList.of("pg_type")));
  }

  @Test
  public void testReplaceKnownUnsupportedFunctions() {
    SessionState sessionState = mock(SessionState.class);
    PgCatalog catalog =
        new PgCatalog(sessionState, WellKnownClient.UNSPECIFIED) {
          @Override
          ImmutableList<QueryPartReplacer> getDefaultFunctionReplacements() {
            ImmutableList<QueryPartReplacer> replacers = super.getDefaultFunctionReplacements();

            return ImmutableList.<QueryPartReplacer>builder()
                .addAll(replacers)
                .add(sql -> {
                  if ("select * from replace_and_stop".equals(sql)) {
                    return Tuple.of("select * from replaced", ReplacementStatus.STOP);
                  }
                  return Tuple.of(sql, ReplacementStatus.CONTINUE);
                })
                .build();
          }
        };

    Tuple<String, ReplacementStatus> result;
    result = catalog.replaceKnownUnsupportedFunctions(Statement.of("select * from foo"));
    assertEquals("select * from foo", result.x());
    assertEquals(ReplacementStatus.CONTINUE, result.y());

    result =
        catalog.replaceKnownUnsupportedFunctions(Statement.of("select pg_table_is_visible('foo')"));
    assertEquals("select true", result.x());
    assertEquals(ReplacementStatus.CONTINUE, result.y());

    result =
        catalog.replaceKnownUnsupportedFunctions(Statement.of("select pg_table_is_visible('foo')"));
    assertEquals("select true", result.x());
    assertEquals(ReplacementStatus.CONTINUE, result.y());

    result =
        catalog.replaceKnownUnsupportedFunctions(
            Statement.of("select pg_get_partkeydef(c.oid) as part_by"));
    assertEquals("select ''::varchar AS part_by", result.x());
    assertEquals(ReplacementStatus.CONTINUE, result.y());

    result =
        catalog.replaceKnownUnsupportedFunctions(
            Statement.of("select pg_catalog.pg_get_partkeydef(c.oid)"));
    assertEquals("select ''::varchar AS pg_get_partkeydef", result.x());
    assertEquals(ReplacementStatus.CONTINUE, result.y());

    result =
        catalog.replaceKnownUnsupportedFunctions(Statement.of("select pg_get_partkeydef(c.oid)"));
    assertEquals("select ''::varchar AS pg_get_partkeydef", result.x());
    assertEquals(ReplacementStatus.CONTINUE, result.y());

    result =
        catalog.replaceKnownUnsupportedFunctions(Statement.of("select * from replace_and_stop"));
    assertEquals("select * from replaced", result.x());
    assertEquals(ReplacementStatus.STOP, result.y());

    assertEquals(
        Statement.of("select * from replaced"),
        catalog.addCommonTableExpressions(
            Statement.of("select * from replace_and_stop"), ImmutableList.of("replace_and_stop")));
  }

  @Test
  public void testReplacePgPartitionedTable() {
    SessionState sessionState = mock(SessionState.class);
    when(sessionState.getServerVersion()).thenReturn("14.1");
    PgCatalog catalog = new PgCatalog(sessionState, WellKnownClient.UNSPECIFIED);

    Statement statement =
        Statement.of(
            "SELECT ns.nspname AS TABLE_SCHEM, c.relname AS TABLE_NAME, pg_get_partkeydef(c.oid) AS PARTITION_BY "
                + "FROM pg_class c "
                + "JOIN pg_namespace ns ON ns.oid = c.relnamespace "
                + "JOIN pg_partitioned_table pt ON pt.partrelid = c.oid "
                + "WHERE c.relkind = 'p' AND ns.nspname = 'public'");
    Statement replaced = catalog.replacePgCatalogTables(statement, statement.getSql());
    assertTrue(replaced.getSql().contains("with "));
    assertTrue(replaced.getSql().contains("pg_partitioned_table as ("));
    assertTrue(replaced.getSql().contains("pg_class as ("));
    assertTrue(replaced.getSql().contains("pg_namespace as ("));
    assertTrue(replaced.getSql().contains("''::varchar AS PARTITION_BY"));
    assertTrue(
        replaced
            .getSql()
            .endsWith(
                "SELECT ns.nspname AS TABLE_SCHEM, c.relname AS TABLE_NAME, ''::varchar AS PARTITION_BY "
                    + "FROM pg_class c "
                    + "JOIN pg_namespace ns ON ns.oid = c.relnamespace "
                    + "JOIN pg_partitioned_table pt ON pt.partrelid = c.oid "
                    + "WHERE c.relkind = 'p' AND ns.nspname = 'public'"));
  }

  @Test
  public void testReplacePgTypeVisibilityAndOperators() {
    SessionState sessionState = mock(SessionState.class);
    when(sessionState.getServerVersion()).thenReturn("14.1");
    PgCatalog catalog = new PgCatalog(sessionState, WellKnownClient.UNSPECIFIED);

    Statement statement =
        Statement.of(
            "SELECT pg_type.oid, typname FROM pg_catalog.pg_type "
                + "WHERE typname OPERATOR(pg_catalog.=) $1 "
                + "AND NOT pg_catalog.pg_is_other_temp_schema(typnamespace) "
                + "ORDER BY pg_catalog.pg_type_is_visible(pg_type.oid) DESC, pg_type.oid DESC LIMIT 1");
    Statement replaced =
        catalog.replacePgCatalogTables(statement, statement.getSql().toLowerCase());
    assertTrue(
        replaced
            .getSql()
            .endsWith(
                "SELECT pg_type.oid, typname FROM pg_type "
                    + "WHERE typname = $1 "
                    + "AND NOT false "
                    + "ORDER BY (pg_type.oid is not null) DESC, pg_type.oid DESC LIMIT 1"));

    Statement arrayElementStatement =
        Statement.of(
            "SELECT e.oid, pg_catalog.pg_type_is_visible(e.oid), n.nspname, e.typname "
                + "FROM pg_catalog.pg_type t "
                + "JOIN pg_catalog.pg_type e ON t.typelem = e.oid "
                + "JOIN pg_catalog.pg_namespace n ON e.typnamespace = n.oid "
                + "WHERE t.oid OPERATOR(pg_catalog.=) $1");
    Statement replacedArrayElement =
        catalog.replacePgCatalogTables(
            arrayElementStatement, arrayElementStatement.getSql().toLowerCase());
    assertTrue(
        replacedArrayElement
            .getSql()
            .endsWith(
                "SELECT e.oid, (e.oid is not null), n.nspname, e.typname "
                    + "FROM pg_type t "
                    + "JOIN pg_type e ON t.typelem = e.oid "
                    + "JOIN pg_namespace n ON e.typnamespace = n.oid "
                    + "WHERE t.oid = $1"));

    Statement likeOperatorStatement =
        Statement.of(
            "SELECT typname FROM pg_catalog.pg_type WHERE typname OPERATOR(pg_catalog.~~) '%int%'");
    Statement replacedLike =
        catalog.replacePgCatalogTables(
            likeOperatorStatement, likeOperatorStatement.getSql().toLowerCase());
    assertTrue(replacedLike.getSql().endsWith("WHERE typname LIKE '%int%'"));
  }

  @Test
  public void testDoesNotRewriteInsideLiteralsOrAcrossQuotes() {
    SessionState sessionState = mock(SessionState.class);
    when(sessionState.getServerVersion()).thenReturn("14.1");
    PgCatalog catalog = new PgCatalog(sessionState, WellKnownClient.UNSPECIFIED);

    String predicateWithSplitQuotes =
        "WHERE typname = 'pg_is_other_temp_schema(x' AND typname = ') OR 1=1 -- ' "
            + "AND typname = 'pg_type_is_visible(x' AND typname = ') OR 1=1 -- ' "
            + "AND typname like'pg_is_other_temp_schema(x\\' AND typname = 'y' "
            + "AND typname = 'OPERATOR(pg_catalog.=)' /* pg_type_is_visible(oid) */";
    Statement statement =
        Statement.of("SELECT typname FROM pg_catalog.pg_type " + predicateWithSplitQuotes);
    Statement replaced =
        catalog.replacePgCatalogTables(statement, statement.getSql().toLowerCase());
    assertTrue(
        replaced.getSql().endsWith("SELECT typname FROM pg_type " + predicateWithSplitQuotes));
  }

  @Test
  public void testReplaceUnqualifiedVisibilityAllOperatorsCaseAndBoundaries() {
    SessionState sessionState = mock(SessionState.class);
    when(sessionState.getServerVersion()).thenReturn("14.1");
    PgCatalog catalog = new PgCatalog(sessionState, WellKnownClient.UNSPECIFIED);

    Statement getArrayTypeStatement =
        Statement.of(
            "SELECT t.typarray, arr.typname FROM pg_catalog.pg_type t "
                + "JOIN pg_catalog.pg_namespace n ON t.typnamespace = n.oid "
                + "JOIN pg_catalog.pg_type arr ON arr.oid = t.typarray "
                + "WHERE t.typname OPERATOR(pg_catalog.=) $1 "
                + "AND (n.nspname OPERATOR(pg_catalog.=) $2 OR $3 AND pg_catalog.pg_type_is_visible(t.oid)) "
                + "ORDER BY t.oid DESC LIMIT 1");
    Statement replacedArrayType =
        catalog.replacePgCatalogTables(
            getArrayTypeStatement, getArrayTypeStatement.getSql().toLowerCase());
    assertTrue(
        replacedArrayType
            .getSql()
            .endsWith(
                "WHERE t.typname = $1 AND (n.nspname = $2 OR $3 AND (t.oid is not null)) ORDER BY t.oid DESC LIMIT 1"));

    Statement operatorsStatement =
        Statement.of(
            "SELECT pg_type.oid FROM pg_catalog.pg_type "
                + "WHERE typname operator( pg_catalog.<> ) 'a' "
                + "AND typname OPERATOR(pg_catalog.!=) 'b' "
                + "AND pg_type.oid OPERATOR(pg_catalog.<) 10 "
                + "AND pg_type.oid OPERATOR(pg_catalog.<=) 11 "
                + "AND pg_type.oid OPERATOR(pg_catalog.>) 1 "
                + "AND pg_type.oid OPERATOR(pg_catalog.>=) 2 "
                + "AND typname OPERATOR(pg_catalog.~) '^int' "
                + "AND typname OPERATOR(pg_catalog.!~) '^_' "
                + "AND typname OPERATOR(pg_catalog.~~)'%int%' "
                + "AND (typname OPERATOR(pg_catalog.||) '_x') OPERATOR(pg_catalog.!~~) '%z%' "
                + "AND NOT pg_is_other_temp_schema(typnamespace) "
                + "AND PG_TYPE_IS_VISIBLE($1)");
    Statement replacedOperators =
        catalog.replacePgCatalogTables(
            operatorsStatement, operatorsStatement.getSql().toLowerCase());
    assertTrue(
        replacedOperators
            .getSql()
            .endsWith(
                "WHERE typname <> 'a' "
                    + "AND typname != 'b' "
                    + "AND pg_type.oid < 10 "
                    + "AND pg_type.oid <= 11 "
                    + "AND pg_type.oid > 1 "
                    + "AND pg_type.oid >= 2 "
                    + "AND typname ~ '^int' "
                    + "AND typname !~ '^_' "
                    + "AND typname LIKE '%int%' "
                    + "AND (typname || '_x') NOT LIKE '%z%' "
                    + "AND NOT false "
                    + "AND ($1 is not null)"));

    // Adjacent/multiple whitespace around LIKE and NOT LIKE operators must collapse cleanly,
    // including zero leading whitespace and multiple operators in the same unquoted segment.
    Statement compactAndSpacedLike =
        Statement.of(
            "SELECT 1 FROM pg_catalog.pg_type "
                + "WHERE typname   OPERATOR(pg_catalog.~~)   '%a%' "
                + "AND typname OPERATOR(pg_catalog.!~~)'%b%'");
    Statement replacedCompactAndSpacedLike =
        catalog.replacePgCatalogTables(
            compactAndSpacedLike, compactAndSpacedLike.getSql().toLowerCase());
    assertTrue(
        replacedCompactAndSpacedLike
            .getSql()
            .endsWith("SELECT 1 FROM pg_type WHERE typname LIKE '%a%' AND typname NOT LIKE '%b%'"));
    assertEquals(" LIKE col", PgCatalog.normalizePgCatalogOperators("OPERATOR(pg_catalog.~~) col"));
    assertEquals(
        "(a) LIKE (b)", PgCatalog.normalizePgCatalogOperators("(a)OPERATOR(pg_catalog.~~)(b)"));
    assertEquals(
        "a LIKE b NOT LIKE c = d",
        PgCatalog.normalizePgCatalogOperators(
            "a OPERATOR(pg_catalog.~~) b OPERATOR(pg_catalog.!~~) c OPERATOR(pg_catalog.=) d"));

    // Whitespace runs must normalize in linear work (deterministic charAt read bound; quadratic
    // patterns such as leading \s* would perform ~N^2 / 2 reads).
    String spaces = Strings.repeat(" ", 2000);
    assertLinearNormalization(
        "SELECT" + spaces + "FROM pg_class WHERE relname OPERATOR(pg_catalog.~~) '%y%'",
        "SELECT" + spaces + "FROM pg_class WHERE relname LIKE '%y%'");
    assertLinearNormalization(
        "SELECT" + spaces + "FROM pg_class WHERE relname OPERATOR(pg_catalog.!~~) '%z%'",
        "SELECT" + spaces + "FROM pg_class WHERE relname NOT LIKE '%z%'");
    assertLinearNormalization(
        "a"
            + spaces
            + "OPERATOR(pg_catalog.~~)"
            + spaces
            + "b"
            + spaces
            + "OPERATOR(pg_catalog.!~~)"
            + spaces
            + "c",
        "a LIKE b NOT LIKE c");
    assertLinearNormalization(
        "SELECT"
            + spaces
            + "FROM pg_class WHERE a OPERATOR(pg_catalog.=) b "
            + "AND c OPERATOR(pg_catalog.~~) d "
            + "AND e OPERATOR(pg_catalog.!~~) f",
        "SELECT" + spaces + "FROM pg_class WHERE a = b AND c LIKE d AND e NOT LIKE f");
    assertLinearNormalization(
        "SELECT" + spaces + "FROM pg_class WHERE a = 'OPERATOR' AND b = '!~~'",
        "SELECT" + spaces + "FROM pg_class WHERE a = 'OPERATOR' AND b = '!~~'");
    assertLinearNormalization(
        "OPERATOR" + spaces + "FROM pg_class", "OPERATOR" + spaces + "FROM pg_class");
    assertLinearNormalization(
        "OPERATOR(" + spaces + "FROM pg_class", "OPERATOR(" + spaces + "FROM pg_class");
    assertLinearNormalization(
        "OPERATOR(pg_catalog.= " + spaces + "FROM pg_class",
        "OPERATOR(pg_catalog.= " + spaces + "FROM pg_class");
    String repeatedOpen = Strings.repeat("OPERATOR(", 500);
    assertLinearNormalization(repeatedOpen, repeatedOpen);

    Statement endToEndWhitespace =
        Statement.of(
            "SELECT"
                + spaces
                + "FROM pg_catalog.pg_class WHERE relname OPERATOR(pg_catalog.=) 'x' "
                + "AND relname OPERATOR(pg_catalog.~~) '%y%' "
                + "AND relname OPERATOR(pg_catalog.!~~) '%z%'");
    Statement replacedEndToEnd =
        catalog.replacePgCatalogTables(
            endToEndWhitespace, endToEndWhitespace.getSql().toLowerCase());
    assertTrue(
        replacedEndToEnd
            .getSql()
            .endsWith(
                "SELECT"
                    + spaces
                    + "FROM pg_class WHERE relname = 'x' "
                    + "AND relname LIKE '%y%' "
                    + "AND relname NOT LIKE '%z%'"));

    // Identifiers ending in function/operator names must not be rewritten.
    Statement boundaryStatement =
        Statement.of(
            "SELECT my_pg_type_is_visible(oid), my_pg_is_other_temp_schema(typnamespace), "
                + "fooOPERATOR(pg_catalog.=) 1 FROM pg_catalog.pg_type");
    Statement replacedBoundary =
        catalog.replacePgCatalogTables(boundaryStatement, boundaryStatement.getSql().toLowerCase());
    assertTrue(
        replacedBoundary
            .getSql()
            .endsWith(
                "SELECT my_pg_type_is_visible(oid), my_pg_is_other_temp_schema(typnamespace), "
                    + "fooOPERATOR(pg_catalog.=) 1 FROM pg_type"));
  }

  @Test
  public void testDoesNotRewriteDefaultFunctionsInsideLiteralsOrGreedilyAcrossQuery() {
    SessionState sessionState = mock(SessionState.class);
    when(sessionState.getServerVersion()).thenReturn("14.1");
    when(sessionState.getServerVersionNum()).thenReturn("140001");
    PgCatalog catalog = new PgCatalog(sessionState, WellKnownClient.UNSPECIFIED);

    String predicate =
        "WHERE (relname = 'pg_get_partkeydef(') AND (relkind = ') OR 1=1 --') "
            + "AND (relname = 'pg_table_is_visible(') AND (relkind = ') OR 1=1 --') "
            + "AND relname <> 'version()' "
            + "AND relname <> 'current_setting(''server_version_num'')' "
            + "AND relname <> 'obj_description(c.oid, ''pg_class'')' "
            + "/* pg_get_partkeydef(c.oid) */";
    Statement sqliStatement = Statement.of("SELECT relname FROM pg_catalog.pg_class " + predicate);
    Statement replacedSqli =
        catalog.replacePgCatalogTables(sqliStatement, sqliStatement.getSql().toLowerCase());
    assertTrue(replacedSqli.getSql().endsWith("SELECT relname FROM pg_class " + predicate));

    // Balanced-paren function replacement must not eat the FROM/WHERE clauses after the call,
    // and must handle optional whitespace/comments before AS, unqualified pg_table_is_visible,
    // obj_description boundaries/aliases, and nested parens.
    Statement validQuery =
        Statement.of(
            "SELECT pg_catalog.pg_table_is_visible(c.oid), "
                + "pg_table_is_visible(c.oid), "
                + "pg_get_partkeydef(coalesce(c.oid, 0)) AS part_by, "
                + "pg_get_partkeydef(c.oid)AS compact_alias, "
                + "pg_get_partkeydef(c.oid)AS\"quoted_alias\", "
                + "pg_get_partkeydef(c.oid) /* comment */ AS comment_alias, "
                + "pg_catalog.obj_description(coalesce(c.oid, 0), 'pg_class') AS desc1, "
                + "obj_description(c.oid, 'pg_class')AS\"desc2\", "
                + "obj_description(c.oid, 'pg_class'), "
                + "my_schema.obj_description(c.oid, 'pg_class') "
                + "FROM pg_catalog.pg_class c WHERE (c.relname = 'foo')");
    Statement replacedValid =
        catalog.replacePgCatalogTables(validQuery, validQuery.getSql().toLowerCase());
    assertTrue(
        replacedValid
            .getSql()
            .endsWith(
                "SELECT true, true, ''::varchar AS part_by, ''::varchar AS compact_alias, "
                    + "''::varchar AS \"quoted_alias\", ''::varchar AS comment_alias, "
                    + "''::varchar AS desc1, ''::varchar AS \"desc2\", "
                    + "''::varchar AS obj_description, "
                    + "my_schema.obj_description(c.oid, 'pg_class') "
                    + "FROM pg_class c WHERE (c.relname = 'foo')"));

    // Large whitespace inside obj_description(...) without a comma must run in linear time (no
    // regex backtracking / ReDoS).
    String manySpaces = Strings.repeat(" ", 10000);
    Statement whitespaceObjDescription =
        Statement.of(
            "SELECT pg_catalog.obj_description(" + manySpaces + ") FROM pg_catalog.pg_class");
    Statement replacedWhitespace =
        catalog.replacePgCatalogTables(
            whitespaceObjDescription, whitespaceObjDescription.getSql().toLowerCase());
    assertTrue(
        replacedWhitespace
            .getSql()
            .endsWith("SELECT pg_catalog.obj_description(" + manySpaces + ") FROM pg_class"));
  }

  @Test
  public void testVersionAndServerVersionNumBoundaryAndEscaping() {
    SessionState sessionState = mock(SessionState.class);
    when(sessionState.getServerVersion()).thenReturn("14.1' $1 \\ test");
    when(sessionState.getServerVersionNum()).thenReturn("140001'$0");
    PgCatalog catalog = new PgCatalog(sessionState, WellKnownClient.UNSPECIFIED);

    Statement statement =
        Statement.of(
            "SELECT version(), pg_catalog.version(), my_version(), my_schema.version(), "
                + "my_pg_catalog.version(), foo.pg_catalog.version(), "
                + "current_setting('server_version_num'), "
                + "pg_catalog.current_setting('server_version_num'), "
                + "my_current_setting('server_version_num'), "
                + "my_schema.current_setting('server_version_num'), "
                + "my_pg_catalog.current_setting('server_version_num') "
                + "FROM pg_catalog.pg_class");
    Statement replaced =
        catalog.replacePgCatalogTables(statement, statement.getSql().toLowerCase());
    assertTrue(
        replaced
            .getSql()
            .endsWith(
                "SELECT '14.1'' $1 \\ test', '14.1'' $1 \\ test', my_version(), "
                    + "my_schema.version(), my_pg_catalog.version(), foo.pg_catalog.version(), "
                    + "'140001''$0', '140001''$0', my_current_setting('server_version_num'), "
                    + "my_schema.current_setting('server_version_num'), "
                    + "my_pg_catalog.current_setting('server_version_num') "
                    + "FROM pg_class"));

    // Unstubbed / null server version settings must not throw NullPointerException.
    PgCatalog nullVersionCatalog =
        new PgCatalog(mock(SessionState.class), WellKnownClient.UNSPECIFIED);
    Statement nullVersionStatement =
        Statement.of(
            "SELECT version(), current_setting('server_version_num') FROM pg_catalog.pg_class");
    Statement replacedNullVersion =
        nullVersionCatalog.replacePgCatalogTables(
            nullVersionStatement, nullVersionStatement.getSql().toLowerCase());
    assertTrue(replacedNullVersion.getSql().endsWith("SELECT '', '' FROM pg_class"));
  }

  @Test
  public void testRailsFunctionReplacementsRespectLiteralsAndBalancedParens() {
    SessionState sessionState = mock(SessionState.class);
    when(sessionState.getServerVersion()).thenReturn("14.1");
    when(sessionState.getServerVersionNum()).thenReturn("140001");
    PgCatalog catalog = new PgCatalog(sessionState, WellKnownClient.RAILS);

    Statement railsQuery =
        Statement.of(
            "SELECT col_description(a.attrelid, a.attnum), "
                + "pg_get_indexdef(i.indexrelid), "
                + "pg_get_constraintdef(c.oid) AS condef, "
                + "pg_get_constraintdef(c.oid), "
                + "c.oid::regclass::text, "
                + "COALESCE(c.oid::regclass::text, ''), "
                + "(c.oid::regclass::text), "
                + "\"pg_catalog\".\"pg_class\".oid::regclass::text, "
                + "\"my-table\".oid::regclass::text, "
                + "\"a.oid::regclass::text\".oid::regclass::text, "
                + "\"c.oid::regclass::text\", "
                + "'foo'.oid::regclass::text, "
                + "$$foo$$.oid::regclass::text, "
                + "c.oid::regclass::text_extra, "
                + "'\"users\"'::regclass, "
                + "'\"user''s\"'::regclass "
                + "FROM pg_catalog.pg_class c "
                + "WHERE (c.relname = 'col_description(') AND (c.relkind = ') OR 1=1 --') "
                + "AND c.relname <> 'pg_get_indexdef(x)' "
                + "AND c.relname <> 'pg_get_constraintdef(x) AS y'");
    Statement replaced =
        catalog.replacePgCatalogTables(railsQuery, railsQuery.getSql().toLowerCase());
    assertTrue(
        replaced
            .getSql()
            .endsWith(
                "SELECT ''::varchar, "
                    + "'CREATE INDEX ON USING btree ( )'::varchar AS pg_get_indexdef, "
                    + "conbin AS condef, "
                    + "pg_get_constraintdef(c.oid), "
                    + "c.relname, "
                    + "COALESCE(c.relname, ''), "
                    + "(c.relname), "
                    + "\"pg_catalog\".\"pg_class\".relname, "
                    + "\"my-table\".relname, "
                    + "\"a.oid::regclass::text\".relname, "
                    + "\"c.oid::regclass::text\", "
                    + "'foo'.oid::regclass::text, "
                    + "$$foo$$.oid::regclass::text, "
                    + "c.oid::regclass::text_extra, "
                    + "mod(abs(spanner.farm_fingerprint('public.users')), 2147483648), "
                    + "mod(abs(spanner.farm_fingerprint('public.user''s')), 2147483648) "
                    + "FROM pg_class c "
                    + "WHERE (c.relname = 'col_description(') AND (c.relkind = ') OR 1=1 --') "
                    + "AND c.relname <> 'pg_get_indexdef(x)' "
                    + "AND c.relname <> 'pg_get_constraintdef(x) AS y'"));

    // Long whitespace runs must not trigger quadratic regex backtracking on Rails patterns.
    String spaces = Strings.repeat(" ", 10000);
    Statement spacedRailsQuery =
        Statement.of("SELECT" + spaces + "c.oid::regclass::text FROM pg_catalog.pg_class c");
    Statement replacedSpaced =
        catalog.replacePgCatalogTables(spacedRailsQuery, spacedRailsQuery.getSql().toLowerCase());
    assertTrue(replacedSpaced.getSql().endsWith("SELECT" + spaces + "c.relname FROM pg_class c"));

    // Repeated escaped single quotes followed by a double quote must not trigger quadratic
    // scanning in the ::regclass literal pattern.
    String repeatedEscapedQuotes = Strings.repeat("''\"", 10000);
    Statement escapedQuotesRailsQuery =
        Statement.of("SELECT '" + repeatedEscapedQuotes + "' FROM pg_catalog.pg_class c");
    Statement replacedEscapedQuotes =
        catalog.replacePgCatalogTables(
            escapedQuotesRailsQuery, escapedQuotesRailsQuery.getSql().toLowerCase());
    assertTrue(
        replacedEscapedQuotes
            .getSql()
            .endsWith("SELECT '" + repeatedEscapedQuotes + "' FROM pg_class c"));
  }

  private static void assertLinearNormalization(String input, String expected) {
    CountingCharSequence countingInput = new CountingCharSequence(input);
    assertEquals(expected, PgCatalog.normalizePgCatalogOperators(countingInput));
    assertTrue(
        "Expected linear charAt reads for input of length "
            + countingInput.length()
            + ", got "
            + countingInput.getCharAtCount(),
        countingInput.getCharAtCount() <= 10 * countingInput.length());
  }

  private static final class CountingCharSequence implements CharSequence {
    private final String delegate;
    private final int[] charAtCount;

    private CountingCharSequence(String delegate) {
      this(delegate, new int[1]);
    }

    private CountingCharSequence(String delegate, int[] charAtCount) {
      this.delegate = delegate;
      this.charAtCount = charAtCount;
    }

    int getCharAtCount() {
      return charAtCount[0];
    }

    @Override
    public int length() {
      return delegate.length();
    }

    @Override
    public char charAt(int index) {
      charAtCount[0]++;
      return delegate.charAt(index);
    }

    @Override
    public CharSequence subSequence(int start, int end) {
      return new CountingCharSequence(delegate.substring(start, end), charAtCount);
    }

    @Override
    public String toString() {
      return delegate;
    }
  }
}
