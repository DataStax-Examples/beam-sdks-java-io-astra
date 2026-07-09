package org.apache.beam.sdk.io.astra.db;

/*-
 * #%L
 * Beam SDK for Astra
 * --
 * Copyright (C) 2023 DataStax
 * --
 * Licensed under the Apache License, Version 2.0
 * You may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 * #L%
 */

import org.apache.beam.sdk.io.astra.db.AstraDbIO.Read;
import org.apache.beam.sdk.options.ValueProvider;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

import java.lang.reflect.Method;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Unit tests for the query-building logic in {@link ReadFn}.
 *
 * <p>These tests exercise {@code buildInitialQuery} via reflection so that no live Astra
 * connection is required. The cases below reproduce the exact scenario that previously caused
 * silent data loss: a wrapping Murmur3 token range triggered a {@code SyntaxError} because
 * {@code buildInitialQuery} appended an unconditional {@code WHERE } suffix, which later combined
 * with the token predicate to produce invalid CQL such as:
 *
 * <pre>SELECT * FROM ks.tbl WHERE AND (token(id) >= ?)</pre>
 */
@RunWith(JUnit4.class)
public class ReadFnBuildInitialQueryTest {

    // -----------------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------------

    /**
     * Reflectively invoke the private static {@code buildInitialQuery} method on {@link ReadFn}.
     */
    private static String buildInitialQuery(Read<?> spec, boolean hasRingRange) throws Exception {
        Method m = ReadFn.class.getDeclaredMethod("buildInitialQuery", Read.class, Boolean.class);
        m.setAccessible(true);
        return (String) m.invoke(null, spec, hasRingRange);
    }

    /** Builds a minimal Read with no user query (table-scan mode). */
    private static Read<String> tableScanRead(String keyspace, String table) {
        return AstraDbIO.<String>read()
                .withKeyspace(keyspace)
                .withTable(table);
    }

    /** Builds a minimal Read with a user-supplied query. */
    private static Read<String> queryRead(String query) {
        return AstraDbIO.<String>read()
                .withKeyspace("ks")
                .withTable("tbl")
                .withQuery(query);
    }

    // -----------------------------------------------------------------------
    // Table-scan cases (no user query)
    // -----------------------------------------------------------------------

    /**
     * Full table scan with no ring range: must produce a plain SELECT with no WHERE clause.
     * Previously this appended "WHERE " unconditionally, leaving a dangling keyword when the
     * caller did not add any predicate.
     */
    @Test
    public void tableScan_noRingRange_producesNoWhere() throws Exception {
        String sql = buildInitialQuery(tableScanRead("ks", "tbl"), false);
        assertFalse("Expected no WHERE for a plain table scan", sql.toUpperCase().contains("WHERE"));
        assertTrue(sql, sql.trim().equalsIgnoreCase("SELECT * FROM ks.tbl"));
    }

    /**
     * Full table scan with a ring range: must produce SELECT … WHERE so the caller can append
     * the token predicates directly.
     */
    @Test
    public void tableScan_withRingRange_producesWhereReady() throws Exception {
        String sql = buildInitialQuery(tableScanRead("ks", "tbl"), true);
        assertTrue("Expected WHERE suffix for ring-range query", sql.toUpperCase().contains("WHERE"));
        // Must end with "WHERE " so the caller can safely append the token clause.
        assertTrue("Query must end with 'WHERE '", sql.endsWith("WHERE "));
    }

    /**
     * The wrapping-range scenario that caused the original bug.
     * buildInitialQuery(spec, true) was called by getLowestSplitQuery / getHighestSplitQuery,
     * each of which then appended its own predicate. If the result already ends cleanly with
     * "WHERE " the concatenation is valid CQL; if it ends with "WHERE AND" it is not.
     */
    @Test
    public void tableScan_withRingRange_doesNotProduceDanglingAnd() throws Exception {
        String sql = buildInitialQuery(tableScanRead("ks", "tbl"), true);
        assertFalse("Dangling AND detected — would produce invalid CQL",
                sql.toUpperCase().contains("WHERE AND"));
    }

    // -----------------------------------------------------------------------
    // User-query cases
    // -----------------------------------------------------------------------

    /**
     * User query already containing WHERE, with a ring range: must append AND (not a second WHERE).
     */
    @Test
    public void userQuery_containsWhere_withRingRange_appendsAnd() throws Exception {
        String userQuery = "SELECT * FROM ks.tbl WHERE type = 'ca'";
        String sql = buildInitialQuery(queryRead(userQuery), true);
        assertTrue("Expected ' AND ' appended to existing WHERE query", sql.endsWith(" AND "));
        // Must not introduce a duplicate WHERE
        long whereCount = countOccurrences(sql.toUpperCase(), "WHERE");
        assertTrue("Expected exactly one WHERE in query, found: " + sql, whereCount == 1);
    }

    /**
     * User query with no WHERE, with a ring range: must append WHERE.
     */
    @Test
    public void userQuery_noWhere_withRingRange_appendsWhere() throws Exception {
        // A query without WHERE (unusual but valid as a base)
        String userQuery = "SELECT * FROM ks.tbl";
        String sql = buildInitialQuery(queryRead(userQuery), true);
        assertTrue("Expected ' WHERE ' appended", sql.endsWith(" WHERE "));
    }

    /**
     * User query with no ring range: must be returned verbatim with no modification.
     */
    @Test
    public void userQuery_noRingRange_returnedVerbatim() throws Exception {
        String userQuery = "SELECT * FROM ks.tbl WHERE type = 'ca'";
        String sql = buildInitialQuery(queryRead(userQuery), false);
        assertTrue("User query must be returned verbatim when no ring range is set",
                sql.equals(userQuery));
    }

    // -----------------------------------------------------------------------
    // Private helpers
    // -----------------------------------------------------------------------

    private static long countOccurrences(String text, String token) {
        int count = 0;
        int idx = 0;
        while ((idx = text.indexOf(token, idx)) != -1) {
            count++;
            idx += token.length();
        }
        return count;
    }
}
