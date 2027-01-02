/*******************************************************************************
 * Copyright 2015 Defense Health Agency (DHA)
 *
 * If your use of this software does not include any GPLv2 components:
 * 	Licensed under the Apache License, Version 2.0 (the "License");
 * 	you may not use this file except in compliance with the License.
 * 	You may obtain a copy of the License at
 *
 * 	  http://www.apache.org/licenses/LICENSE-2.0
 *
 * 	Unless required by applicable law or agreed to in writing, software
 * 	distributed under the License is distributed on an "AS IS" BASIS,
 * 	WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * 	See the License for the specific language governing permissions and
 * 	limitations under the License.
 * ----------------------------------------------------------------------------
 * If your use of this software includes any GPLv2 components:
 * 	This program is free software; you can redistribute it and/or
 * 	modify it under the terms of the GNU General Public License
 * 	as published by the Free Software Foundation; either version 2
 * 	of the License, or (at your option) any later version.
 *
 * 	This program is distributed in the hope that it will be useful,
 * 	but WITHOUT ANY WARRANTY; without even the implied warranty of
 * 	MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * 	GNU General Public License for more details.
 *******************************************************************************/
package prerna.engine.impl;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import prerna.engine.impl.rdbms.RDBMSNativeEngine;
import prerna.util.sql.AbstractSqlQueryUtil;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.*;
import static prerna.engine.impl.InsightAdministrator.*;

public class InsightAdministratorUnitTests {

    // the SQL the mocked dialect returns for the insight insert
    private static final String INSERT_INSIGHT_SQL = "insertInsight";

    private InsightAdministrator administrator;

    @Mock
    private AbstractSqlQueryUtil queryUtil;

    @Mock
    private RDBMSNativeEngine nativeEngine;

    @Mock
    private PreparedStatement ps;

    @Mock
    private Connection conn;

    @Mock
    private java.sql.Array sqlArray;

    @BeforeEach
    public void setUp() throws SQLException {
        MockitoAnnotations.openMocks(this);
        when(nativeEngine.getQueryUtil()).thenReturn(queryUtil);
        when(queryUtil.allowArrayDatatype()).thenReturn(true);
        when(queryUtil.allowClobJavaObject()).thenReturn(true);

        when(queryUtil.createInsertPreparedStatementString(TABLE_NAME, new String[] {
                QUESTION_ID_COL, QUESTION_NAME_COL, QUESTION_LAYOUT_COL,
                HIDDEN_INSIGHT_COL, CACHEABLE_COL, CACHE_MINUTES_COL,
                CACHE_CRON_COL, CACHED_ON_COL, CACHE_ENCRYPT_COL, QUESTION_PKQL_COL,
                SCHEMA_NAME_COL
        })).thenReturn(INSERT_INSIGHT_SQL);
        when(nativeEngine.getPreparedStatement(INSERT_INSIGHT_SQL)).thenReturn(ps);

        when(ps.getConnection()).thenReturn(conn);
        when(conn.getAutoCommit()).thenReturn(false);

        when(conn.createArrayOf(eq("VARCHAR"), any(String[].class))).thenReturn(sqlArray);
        administrator = new InsightAdministrator(nativeEngine);
    }

    @Test
    void addInsight() throws SQLException {
        String insightId = "testId";
        String insightName = "InsightName";
        String layout = "layout";
        Collection<String> pixelRecipe = new ArrayList<>();
        pixelRecipe.add("pixelRecipe-1");
        pixelRecipe.add("pixelRecipe-2");
        boolean global = true;
        boolean cacheable = true;
        int cacheMinutes = 5;
        String cacheCron = "cacheCron";
        ZonedDateTime cachedOn = ZonedDateTime.of(2020, 5, 5, 5, 5, 5, 0, ZoneId.of("UTC"));
        boolean cacheEncrypt = false;
        String schemaName = "schemaName";

        String val = administrator.addInsight(insightId, insightName, layout, pixelRecipe, global, cacheable, cacheMinutes,
                cacheCron, cachedOn, cacheEncrypt, schemaName);

        verify(ps, times(1)).setString(1, "testId");
        verify(ps, times(1)).setString(2, "InsightName");
        verify(ps, times(1)).setString(3, "layout");
        verify(ps, times(1)).setBoolean(4, false);
        verify(ps, times(1)).setBoolean(5, true);
        verify(ps, times(1)).setInt(6, 5);
        verify(ps, times(1)).setString(7, "cacheCron");

        verify(ps, times(1)).setTimestamp(8, java.sql.Timestamp.valueOf(cachedOn.toLocalDateTime()));
        verify(ps, times(1)).setBoolean(9, false);
        verify(ps, times(1)).setArray(10, sqlArray);

        verify(ps, times(1)).setString(11, "schemaName");
        verify(ps, times(1)).execute();
        verify(conn, times(1)).commit();

        assertEquals("testId", val);
    }


    @Test
    void batchInsight() throws SQLException {
        String insightId = "testId";
        String insightName = "InsightName";
        String layout = "layout";
        List<String> pixelRecipe = new ArrayList<>();
        pixelRecipe.add("pixelRecipe-1");
        pixelRecipe.add("pixelRecipe-2");
        boolean global = true;
        boolean cacheable = true;
        int cacheMinutes = 5;
        String cacheCron = "cacheCron";
        LocalDateTime cachedOn = LocalDateTime.of(2020, 5, 5, 5, 5, 5, 0);
        boolean cacheEncrypt = false;
        String schemaName = "schemaName";

        String val = administrator.batchInsight(ps, insightId, insightName, layout, pixelRecipe, global, cacheable, cacheMinutes,
                cacheCron, cachedOn, cacheEncrypt, schemaName);

        verify(ps, times(1)).setString(1, "testId");
        verify(ps, times(1)).setString(2, "InsightName");
        verify(ps, times(1)).setString(3, "layout");
        verify(ps, times(1)).setBoolean(4, false);
        verify(ps, times(1)).setBoolean(5, true);
        verify(ps, times(1)).setInt(6, 5);
        verify(ps, times(1)).setString(7, "cacheCron");

        verify(ps, times(1)).setTimestamp(8, java.sql.Timestamp.valueOf(cachedOn));
        verify(ps, times(1)).setBoolean(9, false);
        verify(ps, times(1)).setArray(10, sqlArray);

        verify(ps, times(1)).setString(11, "schemaName");
        verify(ps, times(1)).addBatch();

        assertEquals("testId", val);
    }

    @Test
    void batchInsightThatCannotBeAddedKeepsTheFailureAsTheCause() throws SQLException {
        SQLException failure = new SQLException("FOO BAR");
        doThrow(failure).when(ps).addBatch();

        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> administrator.batchInsight(ps, "testId", "InsightName", "layout", List.of("pixelRecipe-1"),
                        true, true, 5, null, null, false, null));

        assertEquals("Error occurred adding insight definition", e.getMessage());
        assertSame(failure, e.getCause());
    }

    @Test
    void updateInsightTags() throws SQLException {
        String insightId = "testId";
        List<String> tags = new ArrayList<>();
        tags.add("tag1");
        tags.add("tag2");

        when(queryUtil.createInsertPreparedStatementString("INSIGHTMETA",
                new String[]{"INSIGHTID", "METAKEY", "METAVALUE", "METAORDER"}))
                .thenReturn("updateQuery");

        when(nativeEngine.getPreparedStatement("updateQuery")).thenReturn(ps);

        administrator.updateInsightTags(insightId, tags);

        verify(nativeEngine, times(1)).insertData("DELETE FROM INSIGHTMETA WHERE METAKEY='tag' AND INSIGHTID='"
                + insightId + "'");
        verify(nativeEngine).commit();

        verify(ps, times(2)).setString(1, "testId");
        verify(ps, times(2)).setString(2, "tag");
        verify(ps, times(1)).setString(3, "tag1");
        verify(ps, times(1)).setString(3, "tag2");
        verify(ps, times(1)).setInt(4, 0);
        verify(ps, times(1)).setInt(4, 1);
        verify(ps, times(2)).addBatch();
        verify(ps, times(1)).executeBatch();
    }

    @Test
    void updateInsightTagsArray() throws SQLException {
        String insightId = "testId";
        String[] tags = new String[]{"tag1", "tag2"};

        when(queryUtil.createInsertPreparedStatementString("INSIGHTMETA",
                new String[]{"INSIGHTID", "METAKEY", "METAVALUE", "METAORDER"}))
                .thenReturn("updateQuery");

        when(nativeEngine.getPreparedStatement("updateQuery")).thenReturn(ps);

        administrator.updateInsightTags(insightId, tags);

        verify(nativeEngine, times(1)).insertData("DELETE FROM INSIGHTMETA WHERE METAKEY='tag' AND INSIGHTID='"
                + insightId + "'");
        verify(nativeEngine).commit();

        verify(ps, times(2)).setString(1, "testId");
        verify(ps, times(2)).setString(2, "tag");
        verify(ps, times(1)).setString(3, "tag1");
        verify(ps, times(1)).setString(3, "tag2");
        verify(ps, times(1)).setInt(4, 0);
        verify(ps, times(1)).setInt(4, 1);
        verify(ps, times(2)).addBatch();
        verify(ps, times(1)).executeBatch();
    }

    @Test
    void updateInsightDescription() throws SQLException {
        String insightId = "testId";
        String description = "testDescription";

        when(nativeEngine.getPreparedStatement("UPDATE INSIGHTMETA SET METAVALUE=? WHERE METAKEY=? AND INSIGHTID=?")).thenReturn(
                ps
        );


        when(ps.getUpdateCount()).thenReturn(0);

        PreparedStatement ps2 = mock(PreparedStatement.class);
        when(nativeEngine.getPreparedStatement("INSERT INTO INSIGHTMETA(INSIGHTID, METAKEY, METAVALUE, METAORDER) VALUES(?,?,?,?)"))
                .thenReturn(ps2);
        Connection conn2 = mock(Connection.class);
        when(ps2.getConnection()).thenReturn(conn2);

        administrator.updateInsightDescription(insightId, description);
        verify(ps, times(1)).setString(1, "testDescription");
        verify(ps, times(1)).setString(2, "description");
        verify(ps, times(1)).setString(3, "testId");
        verify(ps, times(1)).execute();
        verify(conn, times(1)).commit();

        verify(ps2, times(1)).setString(1, "testId");
        verify(ps2, times(1)).setString(2, "description");
        verify(ps2, times(1)).setString(3, "testDescription");
        verify(ps2, times(1)).setInt(4, 0);
        verify(ps2, times(1)).execute();

        verify(conn2, times(1)).commit();

    }

    @Test
    void updateInsightDescriptionReturnsBothPooledConnections() throws SQLException {
        when(nativeEngine.isConnectionPooling()).thenReturn(true);
        when(nativeEngine.getPreparedStatement("UPDATE INSIGHTMETA SET METAVALUE=? WHERE METAKEY=? AND INSIGHTID=?"))
                .thenReturn(ps);
        when(ps.getUpdateCount()).thenReturn(0);
        PreparedStatement insert = mock(PreparedStatement.class);
        Connection insertConn = mock(Connection.class);
        when(insert.getConnection()).thenReturn(insertConn);
        when(nativeEngine.getPreparedStatement("INSERT INTO INSIGHTMETA(INSIGHTID, METAKEY, METAVALUE, METAORDER) VALUES(?,?,?,?)"))
                .thenReturn(insert);

        administrator.updateInsightDescription("testId", "testDescription");

        verify(conn, times(1)).close();
        verify(insertConn, times(1)).close();
    }

    @Test
    void updateInsight() throws SQLException {
        String insightId = "testId";
        String insightName = "InsightName";
        String layout = "layout";
        Collection<String> pixelRecipe = new ArrayList<>();
        pixelRecipe.add("pixelRecipe-1");
        pixelRecipe.add("pixelRecipe-2");
        boolean global = true;
        boolean cacheable = true;
        int cacheMinutes = 5;
        String cacheCron = "cacheCron";
        ZonedDateTime cachedOn = ZonedDateTime.of(2020, 5, 5, 5, 5, 5, 0, ZoneId.of("UTC"));
        boolean cacheEncrypt = false;
        String schemaName = "schemaName";


        String query = "UPDATE QUESTION_ID SET QUESTION_NAME=?, QUESTION_LAYOUT=?, HIDDEN_INSIGHT=?, CACHEABLE=?, " +
                "CACHE_MINUTES=?, CACHE_CRON=?, CACHED_ON=?, CACHE_ENCRYPT=?, QUESTION_PKQL=?, SCHEMA_NAME=? WHERE ID=?";
        when(nativeEngine.getPreparedStatement(query)).thenReturn(ps);

        administrator.updateInsight(insightId, insightName, layout, pixelRecipe, global, cacheable, cacheMinutes,
                cacheCron, cachedOn, cacheEncrypt, schemaName);



        verify(ps, times(1)).setString(1, "InsightName");
        verify(ps, times(1)).setString(2, "layout");
        verify(ps, times(1)).setBoolean(3, false);
        verify(ps, times(1)).setBoolean(4, true);
        verify(ps, times(1)).setInt(5, 5);
        verify(ps, times(1)).setString(6, "cacheCron");

        verify(ps, times(1)).setTimestamp(7, java.sql.Timestamp.valueOf(cachedOn.toLocalDateTime()));
        verify(ps, times(1)).setBoolean(8, false);
        verify(ps, times(1)).setArray(9, sqlArray);

        verify(ps, times(1)).setString(10, "schemaName");
        verify(ps, times(1)).setString(11, "testId");
        verify(ps, times(1)).execute();
        verify(conn, times(1)).commit();
        verify(ps, times(1)).close();

    }

    @Test
    void updateInsightName() throws SQLException {
        String insightId = "testId";
        String insightName = "InsightName";


        String query = "UPDATE QUESTION_ID SET QUESTION_NAME=? WHERE ID=?";
        when(nativeEngine.getPreparedStatement(query)).thenReturn(ps);

        administrator.updateInsightName(insightId, insightName);

        verify(ps, times(1)).setString(1, "InsightName");
        verify(ps, times(1)).setString(2, "testId");
        verify(ps, times(1)).execute();
        verify(conn, times(1)).commit();
        verify(ps, times(1)).close();

    }

    @Test
    void testUpdateInsightCache() throws SQLException {
        String insightId = "testId";
        boolean cacheable = true;
        int cacheMinutes = 5;
        String cacheCron = "cacheCron";
        LocalDateTime cachedOn = LocalDateTime.of(2020, 5, 5, 5, 5, 5, 0);
        boolean cacheEncrypt = false;


        String query = "UPDATE QUESTION_ID SET CACHEABLE=?, CACHE_MINUTES=?, CACHE_CRON=?, CACHED_ON=?, CACHE_ENCRYPT=? " +
                "WHERE ID=?";
        when(nativeEngine.getPreparedStatement(query)).thenReturn(ps);

        administrator.updateInsightCache(insightId, cacheable, cacheMinutes,
                cacheCron, cachedOn, cacheEncrypt);

        verify(ps, times(1)).setBoolean(1, true);
        verify(ps, times(1)).setInt(2, 5);
        verify(ps, times(1)).setString(3, "cacheCron");
        verify(ps, times(1)).setTimestamp(4, java.sql.Timestamp.valueOf(cachedOn));
        verify(ps, times(1)).setBoolean(5, false);
        verify(ps, times(1)).setString(6, "testId");
        verify(ps, times(1)).execute();
        verify(conn, times(1)).commit();
        verify(ps, times(1)).close();
    }

    @Test
    void testUpdateInsightCachedOn() throws SQLException {
        String insightId = "testId";
        ZonedDateTime cachedOn = ZonedDateTime.of(2020, 5, 5, 5, 5, 5, 0, ZoneId.of("UTC"));

        String query = "UPDATE QUESTION_ID SET CACHED_ON=? WHERE ID=?";
        when(nativeEngine.getPreparedStatement(query)).thenReturn(ps);

        administrator.updateInsightCachedOn(insightId, cachedOn);

        verify(ps, times(1)).setTimestamp(1, java.sql.Timestamp.valueOf(cachedOn.toLocalDateTime()));
        verify(ps, times(1)).setString(2, "testId");
        verify(ps, times(1)).execute();
        verify(conn, times(1)).commit();
        verify(ps, times(1)).close();
    }

    @Test
    void testDropInsight() throws SQLException {
        String insightId = "testId";
        String insightId2 = "testId2";

        when(nativeEngine.getPreparedStatement("DELETE FROM QUESTION_ID WHERE ID=?"))
                .thenReturn(ps);

        PreparedStatement ps2 = mock(PreparedStatement.class);
        when(nativeEngine.getPreparedStatement("DELETE FROM INSIGHTMETA WHERE INSIGHTID=?"))
                .thenReturn(ps2);
        Connection conn2 = mock(Connection.class);
        when(ps2.getConnection()).thenReturn(conn2);

        administrator.dropInsight(insightId, insightId2);

        verify(ps, times(1)).setString(1, "testId");
        verify(ps, times(1)).setString(1, "testId2");

        verify(ps, times(2)).addBatch();
        verify(ps, times(1)).executeBatch();
        verify(conn, times(1)).commit();
        verify(ps, times(1)).close();

        verify(ps2, times(1)).setString(1, "testId");
        verify(ps2, times(1)).setString(1, "testId2");

        verify(ps2, times(2)).addBatch();
        verify(ps2, times(1)).executeBatch();
        verify(conn2, times(1)).commit();
        verify(ps2, times(1)).close();

    }

    @Test
    void testDropInsightReturnsBothPooledConnections() throws SQLException {
        when(nativeEngine.isConnectionPooling()).thenReturn(true);
        when(nativeEngine.getPreparedStatement("DELETE FROM QUESTION_ID WHERE ID=?")).thenReturn(ps);
        PreparedStatement metadata = mock(PreparedStatement.class);
        Connection metadataConn = mock(Connection.class);
        when(metadata.getConnection()).thenReturn(metadataConn);
        when(nativeEngine.getPreparedStatement("DELETE FROM INSIGHTMETA WHERE INSIGHTID=?")).thenReturn(metadata);

        administrator.dropInsight("testId");

        verify(conn, times(1)).close();
        verify(metadataConn, times(1)).close();
    }

    @Test
    void testDropInsightCollection() throws Exception {
        String insightId = "testId";
        String insightId2 = "testId2";
        List<String> collection = new ArrayList<>();
        collection.add(insightId);
        collection.add(insightId2);

        when(nativeEngine.getPreparedStatement("DELETE FROM QUESTION_ID WHERE ID=?"))
                .thenReturn(ps);
        PreparedStatement metadata = mock(PreparedStatement.class);
        when(metadata.getConnection()).thenReturn(conn);
        when(nativeEngine.getPreparedStatement("DELETE FROM INSIGHTMETA WHERE INSIGHTID=?"))
                .thenReturn(metadata);

        administrator.dropInsight(collection);

        for (PreparedStatement statement : List.of(ps, metadata)) {
            verify(statement, times(1)).setString(1, "testId");
            verify(statement, times(1)).setString(1, "testId2");
            verify(statement, times(2)).addBatch();
            verify(statement, times(1)).executeBatch();
            verify(statement, times(1)).close();
        }
        verify(conn, times(2)).commit();
    }

    @Test
    void testGetAddInsightPreparedStatement() {
        assertSame(ps, administrator.getAddInsightPreparedStatement());
    }

    @Test
    void testGetAddInsightPreparedStatementException() throws SQLException {
        SQLException failure = new SQLException("FOO BAR");
        when(nativeEngine.getPreparedStatement(INSERT_INSIGHT_SQL)).thenThrow(failure);
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> administrator.getAddInsightPreparedStatement());
        assertEquals("Error occurred generating the prepared statement to insert the insight", e.getMessage());
        assertSame(failure, e.getCause());
    }

    @Test
    void testGetClobRecipSyntax() {
        String[] a = {"test1", "test2"};

        String ret = InsightAdministrator.getClobRecipeSyntax(a);
        assertEquals("[\"test1\",\"test2\"]", ret);
    }

}
