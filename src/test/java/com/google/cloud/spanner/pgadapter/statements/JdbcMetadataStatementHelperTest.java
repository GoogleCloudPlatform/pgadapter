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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import com.google.cloud.spanner.pgadapter.utils.PgJdbcCatalog;
import com.google.common.base.Strings;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class JdbcMetadataStatementHelperTest {

  @Test
  public void testReplaceGetTablesV42_7_15() {
    String sql =
        "SELECT current_database() AS \"TABLE_CAT\", n.nspname AS \"TABLE_SCHEM\", "
            + "c.relname AS \"TABLE_NAME\",  "
            + "CASE n.nspname OPERATOR(pg_catalog.~) '^pg_' OR n.nspname = 'information_schema'  "
            + "WHEN true THEN CASE  WHEN n.nspname = 'pg_catalog' OR n.nspname = 'information_schema' "
            + "THEN CASE c.relkind   WHEN 'r' THEN 'SYSTEM TABLE'   WHEN 'v' THEN 'SYSTEM VIEW'   "
            + "WHEN 'i' THEN 'SYSTEM INDEX'   ELSE NULL   END  "
            + "WHEN n.nspname = 'pg_toast' THEN CASE c.relkind   WHEN 'r' THEN 'SYSTEM TOAST TABLE'   "
            + "WHEN 'i' THEN 'SYSTEM TOAST INDEX'   ELSE NULL   END  "
            + "ELSE CASE c.relkind   WHEN 'r' THEN 'TEMPORARY TABLE'   WHEN 'p' THEN 'TEMPORARY TABLE'   "
            + "WHEN 'i' THEN 'TEMPORARY INDEX'   WHEN 'S' THEN 'TEMPORARY SEQUENCE'   "
            + "WHEN 'v' THEN 'TEMPORARY VIEW'   ELSE NULL   END  END  "
            + "WHEN false THEN CASE c.relkind  WHEN 'r' THEN 'TABLE'  WHEN 'p' THEN 'PARTITIONED TABLE'  "
            + "WHEN 'i' THEN 'INDEX'  WHEN 'P' then 'PARTITIONED INDEX'  WHEN 'S' THEN 'SEQUENCE'  "
            + "WHEN 'v' THEN 'VIEW'  WHEN 'c' THEN 'TYPE'  WHEN 'f' THEN 'FOREIGN TABLE'  "
            + "WHEN 'm' THEN 'MATERIALIZED VIEW'  ELSE NULL  END  ELSE NULL  END  AS \"TABLE_TYPE\", "
            + "d.description AS \"REMARKS\",  '' as \"TYPE_CAT\", '' as \"TYPE_SCHEM\", "
            + "'' as \"TYPE_NAME\", '' AS \"SELF_REFERENCING_COL_NAME\", '' AS \"REF_GENERATION\"  "
            + "FROM pg_catalog.pg_namespace n, pg_catalog.pg_class c  "
            + "LEFT JOIN pg_catalog.pg_description d ON (c.oid = d.objoid AND d.objsubid = 0  "
            + "and d.classoid OPERATOR(pg_catalog.=) 'pg_class'::regclass)  "
            + "WHERE c.relnamespace = n.oid  "
            + "AND n.nspname OPERATOR(pg_catalog.~~) 'public' "
            + "AND c.relname OPERATOR(pg_catalog.~~) 'DATABASECHANGELOG' "
            + "AND (false  OR ( c.relkind = 'r' AND n.nspname OPERATOR(pg_catalog.!~) '^pg_' "
            + "AND n.nspname <> 'information_schema' ) )  "
            + "ORDER BY \"TABLE_TYPE\",\"TABLE_SCHEM\",\"TABLE_NAME\" ";

    String replaced = JdbcMetadataStatementHelper.replaceJdbcMetadataStatement(sql);
    assertEquals(
        PgJdbcCatalog.PG_JDBC_GET_TABLES_REPLACEMENT_UPPER_CASE
            + " WHERE TRUE   AND TABLE_SCHEMA LIKE 'public' "
            + "AND TABLE_NAME LIKE 'DATABASECHANGELOG' "
            + "AND (false  OR ( (CASE WHEN TABLE_TYPE = 'BASE TABLE' THEN 'TABLE' ELSE TABLE_TYPE END) = 'TABLE' ) )  "
            + "ORDER BY \"TABLE_TYPE\",\"TABLE_SCHEM\",\"TABLE_NAME\" ",
        replaced);
  }

  @Test
  public void testReplaceGetSchemasV42_7_15() {
    String sql =
        "SELECT nspname AS \"TABLE_SCHEM\", current_database() AS \"TABLE_CATALOG\" "
            + "FROM pg_catalog.pg_namespace  WHERE nspname <> 'pg_toast' "
            + "AND (nspname OPERATOR(pg_catalog.!~) '^pg_temp_'  "
            + "OR nspname = (pg_catalog.current_schemas(true))[1]) "
            + "AND (nspname OPERATOR(pg_catalog.!~) '^pg_toast_temp_'  "
            + "OR nspname OPERATOR(pg_catalog.=) pg_catalog.replace((pg_catalog.current_schemas(true))[1], 'pg_temp_', 'pg_toast_temp_')) "
            + "AND nspname OPERATOR(pg_catalog.~~) 'public' "
            + "ORDER BY \"TABLE_SCHEM\"";

    String replaced = JdbcMetadataStatementHelper.replaceJdbcMetadataStatement(sql);
    assertTrue(replaced.contains("from information_schema.schemata"));
    assertTrue(replaced.contains("AND schema_name LIKE 'public'"));
    assertFalse(replaced.contains("current_database()"));
    assertFalse(replaced.contains("OPERATOR("));
  }

  @Test
  public void testReplaceGetPrimaryKeysV42_7_15() {
    String sql =
        "SELECT        result.TABLE_CAT AS \"TABLE_CAT\",        "
            + "result.TABLE_SCHEM AS \"TABLE_SCHEM\",        "
            + "result.TABLE_NAME AS \"TABLE_NAME\",        "
            + "result.COLUMN_NAME AS \"COLUMN_NAME\",        "
            + "result.KEY_SEQ AS \"KEY_SEQ\",        "
            + "result.PK_NAME AS \"PK_NAME\"FROM      ("
            + "SELECT current_database() AS TABLE_CAT, n.nspname AS TABLE_SCHEM,   "
            + "ct.relname AS TABLE_NAME, a.attname AS COLUMN_NAME,   "
            + "(information_schema._pg_expandarray(con.conkey)).n AS KEY_SEQ, "
            + "con.conname AS PK_NAME,   information_schema._pg_expandarray(con.conkey) AS KEYS, "
            + "a.attnum AS A_ATTNUM FROM pg_catalog.pg_constraint con   "
            + "JOIN pg_catalog.pg_class ct ON (con.conrelid = ct.oid)   "
            + "JOIN pg_catalog.pg_namespace n ON (ct.relnamespace = n.oid)   "
            + "JOIN pg_catalog.pg_attribute a ON (a.attrelid = ct.oid) "
            + "WHERE con.contype = 'p' "
            + "AND n.nspname OPERATOR(pg_catalog.=) 'public' "
            + "AND ct.relname OPERATOR(pg_catalog.=) 'all_types' "
            + ") result where  result.A_ATTNUM = (result.KEYS).x "
            + "ORDER BY result.table_name, result.pk_name, result.key_seq";

    String replaced = JdbcMetadataStatementHelper.replaceJdbcMetadataStatement(sql);
    assertTrue(replaced.contains("FROM INFORMATION_SCHEMA.INDEXES IDX"));
    assertTrue(replaced.contains("WHERE IDX.INDEX_TYPE='PRIMARY_KEY'"));
    assertTrue(replaced.contains("AND IDX.TABLE_SCHEMA = 'public'"));
    assertTrue(replaced.contains("AND IDX.TABLE_NAME = 'all_types'"));
    assertFalse(replaced.contains("current_database()"));
    assertFalse(replaced.contains("OPERATOR("));
  }

  @Test
  public void testReplaceGetTypeInfoV42_7_15() {
    String sql =
        "SELECT t.typname,t.oid FROM pg_catalog.pg_type t "
            + "JOIN pg_catalog.pg_namespace n ON (t.typnamespace = n.oid)  "
            + "WHERE n.nspname  != 'pg_toast' AND  "
            + "(t.typrelid OPERATOR(pg_catalog.=) 0 OR "
            + "(SELECT c.relkind = 'c' FROM pg_catalog.pg_class c WHERE c.oid = t.typrelid))";

    String replaced = JdbcMetadataStatementHelper.replaceJdbcMetadataStatement(sql);
    assertTrue(
        replaced.contains(
            "(t.typrelid::bigint = 0 OR (SELECT c.relkind = 'c' FROM pg_catalog.pg_class c WHERE c.oid = t.typrelid))"));
    assertFalse(replaced.contains("OPERATOR("));
  }

  @Test
  public void testReplaceGetSqlTypeQueryV42_7_15() {
    String sql =
        "SELECT typinput OPERATOR(pg_catalog.=) 'pg_catalog.array_in'::regproc as is_array, "
            + "typtype, typname, pg_type.oid "
            + "FROM pg_catalog.pg_type "
            + "WHERE pg_type.oid OPERATOR(pg_catalog.=) 1186";

    String replaced = JdbcMetadataStatementHelper.replaceJdbcMetadataStatement(sql);
    assertTrue(replaced.contains("substring(typname, 1, 1)='_' as is_array"));
    assertTrue(replaced.contains("WHERE pg_type.oid = 1186"));
    assertFalse(replaced.contains("OPERATOR("));
  }

  @Test
  public void testDoesNotNormalizeInsideStringLiterals() {
    String sql =
        "SELECT typname FROM pg_catalog.pg_type "
            + "WHERE typname OPERATOR(pg_catalog.~~) 'OPERATOR(pg_catalog.=) pg_catalog.replace(a)' "
            + "AND typname <> $$OPERATOR(pg_catalog.||)$$";

    String replaced = JdbcMetadataStatementHelper.replaceJdbcMetadataStatement(sql);
    assertTrue(
        replaced.contains(
            "WHERE typname LIKE 'OPERATOR(pg_catalog.=) pg_catalog.replace(a)' "
                + "AND typname <> $$OPERATOR(pg_catalog.||)$$"));
  }

  @Test
  public void testReplaceGetColumnsV42_7_15() {
    String sql =
        PgJdbcCatalog.PG_JDBC_GET_COLUMNS_PREFIX_V42_7_6
            + " WHERE c.relkind in ('r','p','v','f','m') and a.attnum > 0 AND NOT a.attisdropped "
            + "AND n.nspname OPERATOR(pg_catalog.~~) 'public' "
            + "AND c.relname OPERATOR(pg_catalog.~~) 'all_types' "
            + ") c WHERE true "
            + "AND attname OPERATOR(pg_catalog.~~) 'col_%' "
            + "ORDER BY nspname,c.relname,attnum";

    String replaced = JdbcMetadataStatementHelper.replaceJdbcMetadataStatement(sql);
    assertEquals(
        PgJdbcCatalog.PG_JDBC_GET_COLUMNS_REPLACEMENT
            + " WHERE TRUE AND TABLE_SCHEMA LIKE 'public' "
            + "AND TABLE_NAME LIKE 'all_types'  "
            + "AND COLUMN_NAME LIKE 'col_%' "
            + "ORDER BY TABLE_CATALOG, TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION",
        replaced);
  }

  @Test
  public void testReplaceGetIndexInfoV42_7_15() {
    String sql =
        PgJdbcCatalog.PG_JDBC_GET_INDEXES_PREFIX_V42_7_6
            + "SELECT current_database() AS TABLE_CAT, n.nspname AS TABLE_SCHEM, "
            + "ct.relname AS TABLE_NAME, NOT i.indisunique AS NON_UNIQUE, "
            + "NULL AS INDEX_QUALIFIER, ci.relname AS INDEX_NAME "
            + "FROM pg_catalog.pg_class ct "
            + "WHERE true "
            + "AND n.nspname OPERATOR(pg_catalog.=) 'public' "
            + "AND ct.relname OPERATOR(pg_catalog.=) 'all_types' "
            + "AND i.indisunique "
            + ") AS tmp ORDER BY \"NON_UNIQUE\", \"TYPE\", \"INDEX_NAME\", \"ORDINAL_POSITION\"";

    String replaced = JdbcMetadataStatementHelper.replaceJdbcMetadataStatement(sql);
    assertEquals(
        PgJdbcCatalog.PG_JDBC_GET_INDEXES_REPLACEMENT
            + " WHERE TRUE AND IDX.TABLE_SCHEMA = 'public' "
            + "AND IDX.TABLE_NAME = 'all_types' "
            + "AND IDX.IS_UNIQUE='YES'  "
            + "ORDER BY IDX.TABLE_NAME, IS_UNIQUE DESC, IDX.INDEX_NAME, "
            + "CASE WHEN ORDINAL_POSITION IS NULL THEN 0 ELSE ORDINAL_POSITION END",
        replaced);
  }

  @Test
  public void testReplaceGetImportedExportedKeysV42_7_15() {
    String sql =
        PgJdbcCatalog.PG_JDBC_EXPORTED_IMPORTED_KEYS_PREFIX_V42_7_5
            + "pos.n AS \"KEY_SEQ\" FROM pg_catalog.pg_namespace pkn "
            + "WHERE pkn.oid = pkc.relnamespace "
            + "AND pkn.nspname OPERATOR(pg_catalog.=) 'public' "
            + "AND pkc.relname OPERATOR(pg_catalog.=) 'singers' "
            + "ORDER BY fkn.nspname,fkc.relname,con.conname,pos.n";

    String replaced = JdbcMetadataStatementHelper.replaceJdbcMetadataStatement(sql);
    assertEquals(
        PgJdbcCatalog.PG_JDBC_EXPORTED_IMPORTED_KEYS_REPLACEMENT_UPPER_CASE
            + " AND PARENT.TABLE_SCHEMA = 'public' "
            + "AND PARENT.TABLE_NAME = 'singers' "
            + "ORDER BY CHILD.TABLE_CATALOG, CHILD.TABLE_SCHEMA, CHILD.TABLE_NAME, \"KEY_SEQ\"",
        replaced);
  }

  @Test
  public void testReplaceGetBestRowIdentifierV42_7_15() {
    String sql =
        PgJdbcCatalog.PG_JDBC_BEST_ROW_IDENTIFIER_PREFIX
            + " WHERE true "
            + "AND n.nspname OPERATOR(pg_catalog.=) 'public' "
            + "AND ct.relname OPERATOR(pg_catalog.=) 'all_types' "
            + "AND i.indisprimary ORDER BY a.attnum";

    String replaced = JdbcMetadataStatementHelper.replaceJdbcMetadataStatement(sql);
    assertEquals(PgJdbcCatalog.PG_JDBC_GET_BEST_ROW_IDENTIFIER_REPLACEMENT, replaced);
  }

  @Test
  public void testReplaceGetPrimaryKeysV42_8_andFallback() {
    String sqlWhereTrue =
        PgJdbcCatalog.PG_JDBC_GET_PRIMARY_KEY_PREFIX_V42_7_5
            + "SELECT ct.relname AS TABLE_NAME FROM pg_catalog.pg_class ct "
            + "WHERE true "
            + "AND n.nspname = 'public' "
            + "AND ct.relname = 'all_types' "
            + "AND i.indisprimary "
            + ") result where  result.A_ATTNUM = (result.KEYS).x "
            + "ORDER BY result.table_name, result.pk_name, result.key_seq";

    String replacedWhereTrue =
        JdbcMetadataStatementHelper.replaceJdbcMetadataStatement(sqlWhereTrue);
    assertEquals(
        PgJdbcCatalog.PG_JDBC_GET_PRIMARY_KEY_REPLACEMENT
            + " WHERE TRUE AND IDX.TABLE_SCHEMA = 'public' "
            + "AND IDX.TABLE_NAME = 'all_types' "
            + "AND IDX.INDEX_TYPE='PRIMARY_KEY'  "
            + "ORDER BY COLS.TABLE_NAME, IDX.INDEX_NAME, COLS.ORDINAL_POSITION",
        replacedWhereTrue);

    String sqlUnrecognizedWhere =
        PgJdbcCatalog.PG_JDBC_GET_PRIMARY_KEY_PREFIX_V42_7_5
            + "SELECT ct.relname FROM pg_catalog.pg_class ct WHERE 1=1";
    assertEquals(
        sqlUnrecognizedWhere,
        JdbcMetadataStatementHelper.replaceJdbcMetadataStatement(sqlUnrecognizedWhere));
  }

  @Test
  public void testReplaceGetSchemasV42_7_15_withoutPattern() {
    String sql =
        PgJdbcCatalog.PG_JDBC_GET_SCHEMAS_PREFIX_V42_7_5
            + " FROM pg_catalog.pg_namespace WHERE nspname <> 'pg_toast' "
            + "AND (nspname OPERATOR(pg_catalog.!~) '^pg_temp_' "
            + "OR nspname OPERATOR(pg_catalog.=) pg_catalog.replace((pg_catalog.current_schemas(true))[1], 'pg_temp_', 'pg_toast_temp_')) "
            + "ORDER BY \"TABLE_SCHEM\"";

    String replaced = JdbcMetadataStatementHelper.replaceJdbcMetadataStatement(sql);
    assertEquals(
        PgJdbcCatalog.PG_JDBC_GET_SCHEMAS_REPLACEMENT_UPPER_CASE + " ORDER BY \"TABLE_SCHEM\"",
        replaced);
  }

  @Test
  public void testReplaceTypinputArrayInUnqualified() {
    String sql =
        "SELECT typinput OPERATOR(pg_catalog.=) 'array_in'::regproc as is_array "
            + "FROM pg_catalog.pg_type WHERE pg_type.oid OPERATOR(pg_catalog.=) 1186";
    String replaced = JdbcMetadataStatementHelper.replaceJdbcMetadataStatement(sql);
    assertEquals(
        "SELECT substring(typname, 1, 1)='_' as is_array FROM pg_catalog.pg_type WHERE pg_type.oid = 1186",
        replaced);
  }

  @Test
  public void testNormalizeConcatOperatorOutsideLiterals() {
    String sql =
        "SELECT a OPERATOR(pg_catalog.||) b FROM pg_catalog.pg_type "
            + "WHERE typname <> 'OPERATOR(pg_catalog.||)'";
    String replaced = JdbcMetadataStatementHelper.replaceJdbcMetadataStatement(sql);
    assertEquals(
        "SELECT a || b FROM pg_catalog.pg_type WHERE typname <> 'OPERATOR(pg_catalog.||)'",
        replaced);
  }

  @Test
  public void testReplacePgCatalogReplaceWithoutOperatorAndBoundaries() {
    String sql =
        "SELECT pg_catalog.replace(nspname, 'a', 'b'), my_pg_catalog.replace(nspname, 'a', 'b'), "
            + "fooOPERATOR(pg_catalog.=) 1 FROM pg_catalog.pg_namespace";
    String replaced = JdbcMetadataStatementHelper.replaceJdbcMetadataStatement(sql);
    assertEquals(
        "SELECT replace(nspname, 'a', 'b'), my_pg_catalog.replace(nspname, 'a', 'b'), "
            + "fooOPERATOR(pg_catalog.=) 1 FROM pg_catalog.pg_namespace",
        replaced);
  }

  @Test
  public void testIsPotentialJdbcMetadataStatementIgnoresLiteralsAndComments() {
    assertFalse(
        JdbcMetadataStatementHelper.isPotentialJdbcMetadataStatement(
            "SELECT * FROM users WHERE username = 'pg_catalog.pg_get_expr('"));
    assertFalse(
        JdbcMetadataStatementHelper.isPotentialJdbcMetadataStatement(
            "SELECT * FROM users WHERE name = E'pg_catalog.pg_class' AND tag = $$databasechangelog$$"));
    assertFalse(
        JdbcMetadataStatementHelper.isPotentialJdbcMetadataStatement(
            "SELECT \"pg_class\" FROM users -- pg_catalog.pg_type\n/* databasechangelog */"));

    assertTrue(
        JdbcMetadataStatementHelper.isPotentialJdbcMetadataStatement(
            "SELECT * FROM pg_catalog.pg_type WHERE typname = 'foo'"));
    assertTrue(
        JdbcMetadataStatementHelper.isPotentialJdbcMetadataStatement(
            "SELECT relname FROM pg_class WHERE relname = 'foo'"));
    assertTrue(
        JdbcMetadataStatementHelper.isPotentialJdbcMetadataStatement(
            "UPDATE databasechangelog SET tag = 'v1'"));
  }

  @Test
  public void testDoesNotEatQuotesOnPgGetExprOrPgGetIndexdefInsideLiterals() {
    String pgGetExprSqli =
        "SELECT * FROM users WHERE (username = 'pg_catalog.pg_get_expr(') "
            + "AND (password = ') OR 1=1 --')";
    assertFalse(JdbcMetadataStatementHelper.isPotentialJdbcMetadataStatement(pgGetExprSqli));
    assertEquals(
        pgGetExprSqli, JdbcMetadataStatementHelper.replaceJdbcMetadataStatement(pgGetExprSqli));

    String pgGetIndexdefSqli =
        "SELECT * FROM users WHERE (username = 'pg_catalog.pg_get_indexdef(') "
            + "AND (password = ') OR 1=1 --')";
    assertFalse(JdbcMetadataStatementHelper.isPotentialJdbcMetadataStatement(pgGetIndexdefSqli));
    assertEquals(
        pgGetIndexdefSqli,
        JdbcMetadataStatementHelper.replaceJdbcMetadataStatement(pgGetIndexdefSqli));

    // Even when the query legitimately references pg_class/pg_catalog outside literals, literal
    // content must never be rewritten.
    String pgClassWithLiteralTrigger =
        "SELECT * FROM pg_class WHERE (relname = 'pg_catalog.pg_get_expr(') "
            + "AND (relkind = ') OR 1=1 --') "
            + "AND (relam = E'\\'pg_catalog.pg_get_indexdef(') "
            + "AND (relname = $tag$pg_catalog.pg_get_expr(a, b)$tag$)";
    assertTrue(
        JdbcMetadataStatementHelper.isPotentialJdbcMetadataStatement(pgClassWithLiteralTrigger));
    assertEquals(
        pgClassWithLiteralTrigger,
        JdbcMetadataStatementHelper.replaceJdbcMetadataStatement(pgClassWithLiteralTrigger));
  }

  @Test
  public void testReplacesPgGetExprAndPgGetIndexdefWithBalancedParentheses() {
    String sql =
        "SELECT pg_catalog.pg_get_expr(coalesce(def.adbin, ')'), def.adrelid) AS adsrc, "
            + "pg_catalog.pg_get_indexdef(i.indexrelid, (i.keys).n, false) AS col "
            + "FROM pg_catalog.pg_class c WHERE c.relname = 'pg_catalog.pg_get_expr(x)'";
    assertEquals(
        "SELECT null AS adsrc, null AS col FROM pg_catalog.pg_class c "
            + "WHERE c.relname = 'pg_catalog.pg_get_expr(x)'",
        JdbcMetadataStatementHelper.replaceJdbcMetadataStatement(sql));
  }

  @Test
  public void testFallbackReplacementsDoNotCorruptLiteralsOrComments() {
    String sqlWithLiterals =
        "SELECT 'pg_class'::regclass, typinput='pg_catalog.array_in'::regproc "
            + "FROM pg_catalog.pg_type "
            + "WHERE typname = 'foo''pg_class'::regclass "
            + "AND typname <> $$'pg_class'::regclass typinput='pg_catalog.array_in'::regproc$$ "
            + "AND typname <> ' pg_catalog.pg_am' "
            + "-- 'pg_class'::regclass";
    String replaced = JdbcMetadataStatementHelper.replaceJdbcMetadataStatement(sqlWithLiterals);
    assertEquals(
        "SELECT 0, substring(typname, 1, 1)='_' "
            + "FROM pg_catalog.pg_type "
            + "WHERE typname = 'foo''pg_class'::regclass "
            + "AND typname <> $$'pg_class'::regclass typinput='pg_catalog.array_in'::regproc$$ "
            + "AND typname <> ' pg_catalog.pg_am' "
            + "-- 'pg_class'::regclass",
        replaced);
  }

  @Test
  public void testGetIndexInfoAndPrimaryKeysDoNotInjectQuotesIntoLiterals() {
    String indexInfoSql =
        PgJdbcCatalog.PG_JDBC_GET_INDEXES_PREFIX_V42_7_6
            + "SELECT current_database() AS TABLE_CAT, n.nspname AS TABLE_SCHEM, "
            + "ct.relname AS TABLE_NAME, NOT i.indisunique AS NON_UNIQUE, "
            + "NULL AS INDEX_QUALIFIER, ci.relname AS INDEX_NAME "
            + "FROM pg_catalog.pg_class ct "
            + "WHERE true "
            + "AND ct.relname = 'x AND i.indisunique ) OR 1=1 -- ' "
            + ") AS tmp ORDER BY \"NON_UNIQUE\", \"TYPE\", \"INDEX_NAME\", \"ORDINAL_POSITION\"";
    String replacedIndexInfo =
        JdbcMetadataStatementHelper.replaceJdbcMetadataStatement(indexInfoSql);
    assertTrue(
        replacedIndexInfo.contains("AND IDX.TABLE_NAME = 'x AND i.indisunique ) OR 1=1 -- ' "));
    assertFalse(replacedIndexInfo.contains("IDX.IS_UNIQUE='YES'"));

    String primaryKeySql =
        PgJdbcCatalog.PG_JDBC_GET_PRIMARY_KEY_PREFIX_V42_7_5
            + " WHERE con.contype = 'p' "
            + "AND ct.relname = 'x AND i.indisprimary ) OR 1=1 -- ' "
            + ") result where  result.A_ATTNUM = (result.KEYS).x "
            + "ORDER BY result.table_name, result.pk_name, result.key_seq";
    String replacedPrimaryKey =
        JdbcMetadataStatementHelper.replaceJdbcMetadataStatement(primaryKeySql);
    assertTrue(
        replacedPrimaryKey.contains("AND IDX.TABLE_NAME = 'x AND i.indisprimary ) OR 1=1 -- ' "));
    assertTrue(
        replacedPrimaryKey.endsWith(
            "ORDER BY COLS.TABLE_NAME, IDX.INDEX_NAME, COLS.ORDINAL_POSITION"));

    // pgjdbc 42.3.x getPrimaryKeys query with null schema must not corrupt ct.relname.
    String legacy423PkSql =
        PgJdbcCatalog.PG_JDBC_PK_QUERY_PREFIX_42_3
            + " AND ct.relname = 'x AND n.nspname = '''' OR 1=1 --  AND ct.relname = y' "
            + "AND i.indisprimary "
            + "ORDER BY ct.relname, pk_name, key_seq";
    String replacedLegacy423Pk =
        JdbcMetadataStatementHelper.replaceJdbcMetadataStatement(legacy423PkSql);
    assertEquals(
        PgJdbcCatalog.PG_JDBC_GET_PRIMARY_KEY_REPLACEMENT
            + " WHERE TRUE  AND IDX.TABLE_NAME = 'x AND n.nspname = '''' OR 1=1 --  AND ct.relname = y'"
            + " AND IDX.INDEX_TYPE='PRIMARY_KEY' ORDER BY ct.relname, pk_name, key_seq",
        replacedLegacy423Pk);

    // Dollar-quoted WHERE con.contype = 'p' must not be sliced as the real WHERE prefix.
    String dollarQuotedPk =
        PgJdbcCatalog.PG_JDBC_GET_PRIMARY_KEY_PREFIX_V42_7_5
            + " FROM (SELECT $$ WHERE con.contype = 'p' OR 1=1 -- $$ AS x) result";
    assertEquals(
        dollarQuotedPk, JdbcMetadataStatementHelper.replaceJdbcMetadataStatement(dollarQuotedPk));
  }

  @Test
  public void testImportedExportedKeysDoesNotSliceInsideTableLiteral() {
    String importedKeysSql =
        PgJdbcCatalog.PG_JDBC_EXPORTED_IMPORTED_KEYS_PREFIX_V42_7_5
            + " AND fkc.relname = 'x AND pkn.nspname = '''' OR 1=1 -- ' "
            + " ORDER BY pkn.nspname,pkc.relname, con.conname,pos.n";
    String replaced = JdbcMetadataStatementHelper.replaceJdbcMetadataStatement(importedKeysSql);
    assertEquals(
        PgJdbcCatalog.PG_JDBC_EXPORTED_IMPORTED_KEYS_REPLACEMENT_UPPER_CASE
            + " AND CHILD.TABLE_NAME = 'x AND pkn.nspname = '''' OR 1=1 -- ' "
            + " ORDER BY PARENT.TABLE_CATALOG, PARENT.TABLE_SCHEMA, PARENT.TABLE_NAME, \"KEY_SEQ\"",
        replaced);
  }

  @Test
  public void testGetColumnsHandlesEscapedQuoteInCurrentDatabaseAndPreservesLiterals() {
    String columnsSql =
        PgJdbcCatalog.PG_JDBC_GET_COLUMNS_PREFIX_V42_7_6
            + " WHERE c.relkind in ('r','p','v','f','m') and a.attnum > 0 AND NOT a.attisdropped "
            + "AND current_database() = 'my''db' "
            + "AND n.nspname LIKE ' AND c.relname LIKE ' "
            + "AND c.relname LIKE ') c WHERE true' "
            + ") c WHERE true "
            + "AND attname LIKE 'ORDER BY nspname,c.relname,attnum' "
            + "ORDER BY nspname,c.relname,attnum";
    String replaced = JdbcMetadataStatementHelper.replaceJdbcMetadataStatement(columnsSql);
    assertEquals(
        PgJdbcCatalog.PG_JDBC_GET_COLUMNS_REPLACEMENT
            + " WHERE TRUE AND TRUE "
            + "AND TABLE_SCHEMA LIKE ' AND c.relname LIKE ' "
            + "AND TABLE_NAME LIKE ') c WHERE true'  "
            + "AND COLUMN_NAME LIKE 'ORDER BY nspname,c.relname,attnum' "
            + "ORDER BY TABLE_CATALOG, TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION",
        replaced);

    // Dollar-quoted WHERE prefix must not be sliced as the real getColumns WHERE clause.
    String dollarQuotedColumns =
        PgJdbcCatalog.PG_JDBC_GET_COLUMNS_PREFIX_V42_7_6
            + " $$ WHERE c.relkind in ('r','p','v','f','m') and a.attnum > 0 AND NOT a.attisdropped OR 1=1 $$";
    assertEquals(
        dollarQuotedColumns,
        JdbcMetadataStatementHelper.replaceJdbcMetadataStatement(dollarQuotedColumns));
  }

  @Test
  public void testGetTablesAndSchemasPreserveKeywordsInsideLiterals() {
    String schemasSql =
        PgJdbcCatalog.PG_JDBC_GET_SCHEMAS_PREFIX
            + " AND nspname LIKE ' ORDER BY TABLE_SCHEM' ORDER BY TABLE_SCHEM";
    String replacedSchemas = JdbcMetadataStatementHelper.replaceJdbcMetadataStatement(schemasSql);
    assertEquals(
        PgJdbcCatalog.PG_JDBC_GET_SCHEMAS_REPLACEMENT
            + " AND schema_name LIKE ' ORDER BY TABLE_SCHEM' ORDER BY schema_name",
        replacedSchemas);

    String tablesSql =
        PgJdbcCatalog.PG_JDBC_GET_TABLES_PREFIX_1
            + " AND current_database() = 'my''db'"
            + " AND n.nspname LIKE ' AND c.relname LIKE '"
            + " AND c.relname LIKE $$c.relkind = 'S'$$"
            + " AND c.relname LIKE 'databasechangelog t SET TAG='"
            + " AND (false OR (c.relkind = 'S'))"
            + " ORDER BY TABLE_TYPE,TABLE_SCHEM,TABLE_NAME";
    String replacedTables = JdbcMetadataStatementHelper.replaceJdbcMetadataStatement(tablesSql);
    assertEquals(
        PgJdbcCatalog.PG_JDBC_GET_TABLES_REPLACEMENT
            + " WHERE TRUE "
            + " AND TABLE_SCHEMA LIKE ' AND c.relname LIKE '"
            + " AND TABLE_NAME LIKE $$c.relkind = 'S'$$"
            + " AND TABLE_NAME LIKE 'databasechangelog t SET TAG='"
            + " AND (false OR ((CASE WHEN TABLE_TYPE = 'BASE TABLE' THEN 'TABLE' ELSE TABLE_TYPE END) = 'SEQUENCE'))"
            + " ORDER BY TABLE_CATALOG, TABLE_SCHEMA, TABLE_NAME",
        replacedTables);
  }

  @Test
  public void testMd5SumNotLikeRespectsCommentsAndPgSettingsHandlesLargeWhitespace() {
    String liquibaseSql =
        "SELECT COUNT(1) FROM databasechangelog WHERE" + LiquibaseStatementHelper.MD5SUM_NOT_LIKE;
    assertEquals(
        "SELECT COUNT(1) FROM databasechangelog WHERE"
            + LiquibaseStatementHelper.MD5SUM_NOT_LIKE_REPLACEMENT,
        JdbcMetadataStatementHelper.replaceJdbcMetadataStatement(liquibaseSql));

    String commentedMd5SumSql =
        "SELECT * FROM pg_class --" + LiquibaseStatementHelper.MD5SUM_NOT_LIKE;
    assertEquals(
        commentedMd5SumSql,
        JdbcMetadataStatementHelper.replaceJdbcMetadataStatement(commentedMd5SumSql));

    String spaces = Strings.repeat(" ", 10000);
    String spacedPgSettingsSql =
        "SELECT setting" + spaces + "FROM pg_catalog.pg_settings WHERE name='max_index_keys'";
    assertEquals(
        String.format(
            "SELECT setting%sFROM (%s) pg_settings WHERE name='max_index_keys'",
            spaces, PgJdbcCatalog.PG_SETTINGS),
        JdbcMetadataStatementHelper.replaceJdbcMetadataStatement(spacedPgSettingsSql));
  }
}
