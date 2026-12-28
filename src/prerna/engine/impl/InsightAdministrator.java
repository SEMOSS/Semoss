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

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.LocalDateTime;
import java.time.ZonedDateTime;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.UUID;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.google.gson.Gson;

import prerna.engine.api.IRDBMSEngine;
import prerna.util.ConnectionUtils;
import prerna.util.Utility;
import prerna.util.sql.AbstractSqlQueryUtil;

public class InsightAdministrator {

	private static final Logger classLogger = LogManager.getLogger(InsightAdministrator.class);

	public static final String TABLE_NAME = "QUESTION_ID";
	public static final String QUESTION_ID_COL = "ID";
	public static final String QUESTION_NAME_COL = "QUESTION_NAME";
	public static final String QUESTION_LAYOUT_COL = "QUESTION_LAYOUT";
	public static final String QUESTION_PKQL_COL = "QUESTION_PKQL";
	public static final String HIDDEN_INSIGHT_COL = "HIDDEN_INSIGHT";
	public static final String CACHEABLE_COL = "CACHEABLE";
	public static final String CACHE_MINUTES_COL = "CACHE_MINUTES";
	public static final String CACHE_CRON_COL = "CACHE_CRON";
	public static final String CACHED_ON_COL = "CACHED_ON";
	public static final String CACHE_ENCRYPT_COL = "CACHE_ENCRYPT";

	// for jdbc
	public static final String SCHEMA_NAME_COL = "SCHEMA_NAME";

	// the columns of an insight row, in the order batchInsight binds them
	private static final String[] ADD_INSIGHT_COLUMNS = { QUESTION_ID_COL, QUESTION_NAME_COL, QUESTION_LAYOUT_COL,
			HIDDEN_INSIGHT_COL, CACHEABLE_COL, CACHE_MINUTES_COL, CACHE_CRON_COL, CACHED_ON_COL, CACHE_ENCRYPT_COL,
			QUESTION_PKQL_COL, SCHEMA_NAME_COL };
	// the insight metadata columns, in the order batchInsightMetadata binds them
	private static final String[] ADD_INSIGHT_META_COLUMNS = { "INSIGHTID", "METAKEY", "METAVALUE", "METAORDER" };

	private static Gson gson = new Gson();

	private IRDBMSEngine insightEngine;
	private AbstractSqlQueryUtil queryUtil;
	private boolean allowArrayDatatype;
	private boolean allowClobJavaObject;

	public InsightAdministrator(IRDBMSEngine insightEngine) {
		this.insightEngine = insightEngine;
		this.queryUtil = this.insightEngine.getQueryUtil();
		this.allowArrayDatatype = this.queryUtil.allowArrayDatatype();
		this.allowClobJavaObject = this.queryUtil.allowClobJavaObject();
	}

	// TODO: CONVERT TO PREPARED STATEMENTS!!!

	public String addInsight(String insightName, String layout, Collection<String> pixelRecipeToSave, boolean global,
			boolean cacheable, int cacheMinutes, String cacheCron, ZonedDateTime cachedOn, boolean cacheEncrypt,
			String schemaName) {
		return addInsight(insightName, layout, pixelRecipeToSave.toArray(new String[] {}), global, cacheable,
				cacheMinutes, cacheCron, cachedOn, cacheEncrypt, schemaName);
	}

	public String addInsight(final String insightId, String insightName, String layout,
			Collection<String> pixelRecipeToSave, boolean global, boolean cacheable, int cacheMinutes, String cacheCron,
			ZonedDateTime cachedOn, boolean cacheEncrypt, String schemaName) {
		return addInsight(insightId, insightName, layout, pixelRecipeToSave.toArray(new String[] {}), global, cacheable,
				cacheMinutes, cacheCron, cachedOn, cacheEncrypt, schemaName);
	}

	/**
	 * Adds an insight to the project's insights database under a new id. A save
	 * that fails is logged, and the id is returned all the same.
	 *
	 * @param insightName       the insight's name
	 * @param layout            the layout it is shown with
	 * @param pixelRecipeToSave its pixel steps
	 * @param global            whether it is public
	 * @param cacheable         whether its results may be cached
	 * @param cacheMinutes      how many minutes a cached copy is kept, or -1 for no
	 *                          expiry
	 * @param cacheCron         the cron expression for when a cached copy expires,
	 *                          or null for none
	 * @param cachedOn          when it was last cached, or null when it is not
	 *                          cached
	 * @param cacheEncrypt      whether a cached copy is encrypted
	 * @param schemaName        its schema name, or null for none
	 * @return the new insight's id
	 */
	public String addInsight(String insightName, String layout, String[] pixelRecipeToSave, boolean global,
			boolean cacheable, int cacheMinutes, String cacheCron, ZonedDateTime cachedOn, boolean cacheEncrypt,
			String schemaName) {
		String newId = UUID.randomUUID().toString();
		return addInsight(newId, insightName, layout, pixelRecipeToSave, global, cacheable, cacheMinutes, cacheCron,
				cachedOn, cacheEncrypt, schemaName);
	}

	/**
	 * Adds an insight to the project's insights database, which a project reload
	 * lists the project's insights from. The caller also adds it to the security
	 * database, which lists it to users, with
	 * {@code SecurityInsightUtils.addInsight}. A save that fails is logged, and the
	 * id is returned all the same.
	 *
	 * @param insightId         the insight's id
	 * @param insightName       its name
	 * @param layout            the layout it is shown with
	 * @param pixelRecipeToSave its pixel steps
	 * @param global            whether it is public
	 * @param cacheable         whether its results may be cached
	 * @param cacheMinutes      how many minutes a cached copy is kept, or -1 for no
	 *                          expiry
	 * @param cacheCron         the cron expression for when a cached copy expires,
	 *                          or null for none
	 * @param cachedOn          when it was last cached, or null when it is not
	 *                          cached
	 * @param cacheEncrypt      whether a cached copy is encrypted
	 * @param schemaName        its schema name, or null for none
	 * @return the insight's id
	 */
	public String addInsight(String insightId, String insightName, String layout, String[] pixelRecipeToSave,
			boolean global, boolean cacheable, int cacheMinutes, String cacheCron, ZonedDateTime cachedOn,
			boolean cacheEncrypt, String schemaName) {
		classLogger.info("Adding insight '{}' named '{}' with layout '{}' and recipe {}",
				Utility.cleanLogString(insightId), Utility.cleanLogString(insightName), Utility.cleanLogString(layout),
				Utility.cleanLogString(Arrays.toString(pixelRecipeToSave)));
		PreparedStatement ps = null;
		try {
			ps = getAddInsightPreparedStatement();
			int parameterIndex = 1;
			ps.setString(parameterIndex++, insightId);
			ps.setString(parameterIndex++, insightName);
			ps.setString(parameterIndex++, layout);
			ps.setBoolean(parameterIndex++, !global);
			ps.setBoolean(parameterIndex++, cacheable);
			ps.setInt(parameterIndex++, cacheMinutes);
			if (cacheCron == null) {
				ps.setNull(parameterIndex++, java.sql.Types.VARCHAR);
			} else {
				ps.setString(parameterIndex++, cacheCron);
			}
			if (cachedOn == null) {
				ps.setNull(parameterIndex++, java.sql.Types.TIMESTAMP);
			} else {
				ps.setTimestamp(parameterIndex++, Utility.getSqlTimestampUTC(cachedOn));
			}
			ps.setBoolean(parameterIndex++, cacheEncrypt);
			if (this.allowArrayDatatype) {
				java.sql.Array array = ps.getConnection().createArrayOf("VARCHAR", pixelRecipeToSave);
				ps.setArray(parameterIndex++, array);
			} else if (this.allowClobJavaObject) {
				java.sql.Clob clob = ps.getConnection().createClob();
				clob.setString(1, getClobRecipeSyntax(pixelRecipeToSave));
				ps.setClob(parameterIndex++, clob);
			} else {
				ps.setString(parameterIndex++, getClobRecipeSyntax(pixelRecipeToSave));
			}
			if (schemaName == null) {
				ps.setNull(parameterIndex++, java.sql.Types.VARCHAR);
			} else {
				ps.setString(parameterIndex++, schemaName);
			}
			ps.execute();
			if (!ps.getConnection().getAutoCommit()) {
				ps.getConnection().commit();
			}
		} catch (Exception e) {
			classLogger.error("Failed to add insight '{}' named '{}'", Utility.cleanLogString(insightId),
					Utility.cleanLogString(insightName), e);
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(insightEngine, ps);
		}

		// return the new rdbms id
		return insightId;
	}

	public String batchInsight(PreparedStatement ps, String insightId, String insightName, String layout,
			List<String> pixelRecipeToSave, boolean global, boolean cacheable, int cacheMinutes, String cacheCron,
			LocalDateTime cachedOn, boolean cacheEncrypt, String schemaName) {
		return batchInsight(ps, insightId, insightName, layout, pixelRecipeToSave.toArray(new String[] {}), global,
				cacheable, cacheMinutes, cacheCron, cachedOn, cacheEncrypt, schemaName);
	}

	/**
	 * 
	 * @param insightId
	 * @param insightName
	 * @param layout
	 * @param pixelRecipeToSave
	 * @param global
	 * @param cacheable
	 * @param cacheMinutes
	 * @param cacheEncrypt
	 * @return
	 */
	public String batchInsight(PreparedStatement ps, String insightId, String insightName, String layout,
			String[] pixelRecipeToSave, boolean global, boolean cacheable, int cacheMinutes, String cacheCron,
			LocalDateTime cachedOn, boolean cacheEncrypt, String schemaName) {
		classLogger.info("Adding insight '{}' named '{}' with layout '{}' and recipe {}",
				Utility.cleanLogString(insightId), Utility.cleanLogString(insightName), Utility.cleanLogString(layout),
				Utility.cleanLogString(Arrays.toString(pixelRecipeToSave)));

		try {
			int parameterIndex = 1;
			ps.setString(parameterIndex++, insightId);
			ps.setString(parameterIndex++, insightName);
			ps.setString(parameterIndex++, layout);
			ps.setBoolean(parameterIndex++, !global);
			ps.setBoolean(parameterIndex++, cacheable);
			ps.setInt(parameterIndex++, cacheMinutes);
			if (cacheCron == null) {
				ps.setNull(parameterIndex++, java.sql.Types.VARCHAR);
			} else {
				ps.setString(parameterIndex++, cacheCron);
			}
			if (cachedOn == null) {
				ps.setNull(parameterIndex++, java.sql.Types.TIMESTAMP);
			} else {
				ps.setTimestamp(parameterIndex++, Utility.getSqlTimestampUTC(cachedOn));
			}
			ps.setBoolean(parameterIndex++, cacheEncrypt);
			if (this.allowArrayDatatype) {
				java.sql.Array array = ps.getConnection().createArrayOf("VARCHAR", pixelRecipeToSave);
				ps.setArray(parameterIndex++, array);
			} else if (this.allowClobJavaObject) {
				java.sql.Clob clob = ps.getConnection().createClob();
				clob.setString(1, getClobRecipeSyntax(pixelRecipeToSave));
				ps.setClob(parameterIndex++, clob);
			} else {
				ps.setString(parameterIndex++, getClobRecipeSyntax(pixelRecipeToSave));
			}
			if (schemaName == null) {
				ps.setNull(parameterIndex++, java.sql.Types.VARCHAR);
			} else {
				ps.setString(parameterIndex++, schemaName);
			}
			ps.addBatch();
		} catch (Exception e) {
			classLogger.error("Failed to add insight '{}' named '{}' to the insert batch",
					Utility.cleanLogString(insightId), Utility.cleanLogString(insightName), e);
			throw new IllegalArgumentException("Error occurred adding insight definition", e);
		}

		// return the new rdbms id
		return insightId;
	}

	/**
	 * Update the insight tags for the insight Will delete existing values and then
	 * perform a bulk insert
	 * 
	 * @param insightId
	 * @param tags
	 */
	public void updateInsightTags(String insightId, List<String> tags) {
		// first do a delete
		String query = "DELETE FROM INSIGHTMETA WHERE METAKEY='tag' AND INSIGHTID='" + insightId + "'";
		try {
			this.insightEngine.insertData(query);
			this.insightEngine.commit();
		} catch (Exception e) {
			classLogger.error("Failed to delete the tags of insight '{}'", Utility.cleanLogString(insightId), e);
		}

		if (tags != null && !tags.isEmpty()) {
			// now we do the new insert with the order of the tags
			query = this.queryUtil.createInsertPreparedStatementString("INSIGHTMETA",
					new String[] { "INSIGHTID", "METAKEY", "METAVALUE", "METAORDER" });
			PreparedStatement ps = null;
			try {
				ps = this.insightEngine.getPreparedStatement(query);
				for (int i = 0; i < tags.size(); i++) {
					String tag = tags.get(i);
					ps.setString(1, insightId);
					ps.setString(2, "tag");
					ps.setString(3, tag);
					ps.setInt(4, i);
					ps.addBatch();
					;
				}

				ps.executeBatch();
			} catch (Exception e) {
				classLogger.error("Failed to save the tags of insight '{}'", Utility.cleanLogString(insightId), e);
			} finally {
				ConnectionUtils.closeAllConnectionsIfPooling(insightEngine, ps);
			}
		}
	}

	/**
	 * Update the insight tags for the insight Will delete existing values and then
	 * perform a bulk insert
	 * 
	 * @param insightId
	 * @param tags
	 */
	public void updateInsightTags(String insightId, String[] tags) {
		// first do a delete
		String query = "DELETE FROM INSIGHTMETA WHERE METAKEY='tag' AND INSIGHTID='" + insightId + "'";
		try {
			this.insightEngine.insertData(query);
			this.insightEngine.commit();
		} catch (Exception e) {
			classLogger.error("Failed to delete the tags of insight '{}'", Utility.cleanLogString(insightId), e);
		}

		if (tags != null && tags.length > 0) {
			// now we do the new insert with the order of the tags
			query = this.queryUtil.createInsertPreparedStatementString("INSIGHTMETA",
					new String[] { "INSIGHTID", "METAKEY", "METAVALUE", "METAORDER" });
			PreparedStatement ps = null;
			try {
				ps = this.insightEngine.getPreparedStatement(query);
				for (int i = 0; i < tags.length; i++) {
					String tag = tags[i];
					ps.setString(1, insightId);
					ps.setString(2, "tag");
					ps.setString(3, tag);
					ps.setInt(4, i);
					ps.addBatch();
					;
				}

				ps.executeBatch();
			} catch (Exception e) {
				classLogger.error("Failed to save the tags of insight '{}'", Utility.cleanLogString(insightId), e);
			} finally {
				ConnectionUtils.closeAllConnectionsIfPooling(insightEngine, ps);
			}
		}
	}

	/**
	 * Update the insight description Will perform an insert if the description
	 * doesn't currently exist
	 * 
	 * @param insideId
	 * @param description
	 */
	public void updateInsightDescription(String insightId, String description) {
		// try to do an update
		// if nothing is updated
		// do an insert
		PreparedStatement insertStatement = null;
		PreparedStatement ps = null;
		try {
			ps = this.insightEngine
					.getPreparedStatement("UPDATE INSIGHTMETA SET METAVALUE=? WHERE METAKEY=? AND INSIGHTID=?");
			ps.setString(1, description);
			ps.setString(2, "description");
			ps.setString(3, insightId);
			ps.execute();
			if (!ps.getConnection().getAutoCommit()) {
				ps.getConnection().commit();
			}
			if (ps.getUpdateCount() == 0) {
				// need to perform an insert
				insertStatement = insightEngine.getPreparedStatement(
						"INSERT INTO INSIGHTMETA(INSIGHTID, METAKEY, METAVALUE, METAORDER) VALUES(?,?,?,?)");
				int parameterIndex = 1;
				insertStatement.setString(parameterIndex++, insightId);
				insertStatement.setString(parameterIndex++, "description");
				insertStatement.setString(parameterIndex++, description);
				insertStatement.setInt(parameterIndex++, 0);
				insertStatement.execute();
				if (!insertStatement.getConnection().getAutoCommit()) {
					insertStatement.getConnection().commit();
				}
			}
		} catch (SQLException e) {
			classLogger.error("Failed to save the description of insight '{}'", Utility.cleanLogString(insightId), e);
		} finally {
			// With connection pooling each statement has its own connection to return
			ConnectionUtils.closeAllConnectionsIfPooling(insightEngine, insertStatement);
			ConnectionUtils.closeAllConnectionsIfPooling(insightEngine, ps);
		}
	}

	public void updateInsight(String existingRdbmsId, String insightName, String layout, String[] pixelRecipeToSave,
			boolean global, boolean cacheable, int cacheMinutes, String cacheCron, ZonedDateTime cachedOn,
			boolean cacheEncrypt, String schemaName) {
		classLogger.info("Updating insight '{}' to name '{}', layout '{}' and recipe {}",
				Utility.cleanLogString(existingRdbmsId), Utility.cleanLogString(insightName),
				Utility.cleanLogString(layout), Utility.cleanLogString(Arrays.toString(pixelRecipeToSave)));

		String query = "UPDATE " + TABLE_NAME + " SET " + QUESTION_NAME_COL + "=?, " + QUESTION_LAYOUT_COL + "=?, "
				+ HIDDEN_INSIGHT_COL + "=?, " + CACHEABLE_COL + "=?, " + CACHE_MINUTES_COL + "=?, " + CACHE_CRON_COL
				+ "=?, " + CACHED_ON_COL + "=?, " + CACHE_ENCRYPT_COL + "=?, " + QUESTION_PKQL_COL + "=?, "
				+ SCHEMA_NAME_COL + "=? WHERE " + QUESTION_ID_COL + "=?";

		PreparedStatement ps = null;
		try {
			ps = insightEngine.getPreparedStatement(query);

			int parameterIndex = 1;
			ps.setString(parameterIndex++, insightName);
			ps.setString(parameterIndex++, layout);
			ps.setBoolean(parameterIndex++, !global);
			ps.setBoolean(parameterIndex++, cacheable);
			ps.setInt(parameterIndex++, cacheMinutes);
			if (cacheCron == null || cacheCron.isEmpty()) {
				ps.setNull(parameterIndex++, java.sql.Types.VARCHAR);
			} else {
				ps.setString(parameterIndex++, cacheCron);
			}
			if (cachedOn == null) {
				ps.setNull(parameterIndex++, java.sql.Types.TIMESTAMP);
			} else {
				ps.setTimestamp(parameterIndex++, Utility.getSqlTimestampUTC(cachedOn));
			}
			ps.setBoolean(parameterIndex++, cacheEncrypt);
			if (this.allowArrayDatatype) {
				java.sql.Array array = ps.getConnection().createArrayOf("VARCHAR", pixelRecipeToSave);
				ps.setArray(parameterIndex++, array);
			} else if (this.allowClobJavaObject) {
				java.sql.Clob clob = ps.getConnection().createClob();
				clob.setString(1, getClobRecipeSyntax(pixelRecipeToSave));
				ps.setClob(parameterIndex++, clob);
			} else {
				ps.setString(parameterIndex++, getClobRecipeSyntax(pixelRecipeToSave));
			}
			if (schemaName == null) {
				ps.setNull(parameterIndex++, java.sql.Types.VARCHAR);
			} else {
				ps.setString(parameterIndex++, schemaName);
			}
			ps.setString(parameterIndex++, existingRdbmsId);
			ps.execute();
			if (!ps.getConnection().getAutoCommit()) {
				ps.getConnection().commit();
			}
		} catch (Exception e) {
			classLogger.error("Failed to update insight '{}'", Utility.cleanLogString(existingRdbmsId), e);
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(insightEngine, ps);
		}
	}

	public void updateInsight(String existingRdbmsId, String insightName, String layout,
			Collection<String> pixelRecipeToSave, boolean global, boolean cacheable, int cacheMinutes, String cacheCron,
			ZonedDateTime cachedOn, boolean cacheEncrypt, String schemaName) {
		updateInsight(existingRdbmsId, insightName, layout, pixelRecipeToSave.toArray(new String[] {}), global,
				cacheable, cacheMinutes, cacheCron, cachedOn, cacheEncrypt, schemaName);
	}

	public void updateInsightName(String existingRdbmsId, String insightName) {
		classLogger.info("Renaming insight '{}' to '{}'", Utility.cleanLogString(existingRdbmsId),
				Utility.cleanLogString(insightName));

		String query = "UPDATE " + TABLE_NAME + " SET " + QUESTION_NAME_COL + "=? WHERE " + QUESTION_ID_COL + "=?";

		PreparedStatement ps = null;
		try {
			ps = insightEngine.getPreparedStatement(query);

			int parameterIndex = 1;
			ps.setString(parameterIndex++, insightName);
			ps.setString(parameterIndex++, existingRdbmsId);
			ps.execute();
			if (!ps.getConnection().getAutoCommit()) {
				ps.getConnection().commit();
			}
		} catch (Exception e) {
			classLogger.error("Failed to rename insight '{}'", Utility.cleanLogString(existingRdbmsId), e);
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(insightEngine, ps);
		}
	}

	public void updateInsightSchemaName(String existingRdbmsId, String schemaName) {
		classLogger.info("Setting the schema name of insight '{}' to '{}'", Utility.cleanLogString(existingRdbmsId),
				Utility.cleanLogString(schemaName));

		String query = "UPDATE " + TABLE_NAME + " SET " + SCHEMA_NAME_COL + "=? WHERE " + QUESTION_ID_COL + "=?";

		PreparedStatement ps = null;
		try {
			ps = insightEngine.getPreparedStatement(query);

			int parameterIndex = 1;
			ps.setString(parameterIndex++, schemaName);
			ps.setString(parameterIndex++, existingRdbmsId);
			ps.execute();
			if (!ps.getConnection().getAutoCommit()) {
				ps.getConnection().commit();
			}
		} catch (Exception e) {
			classLogger.error("Failed to set the schema name of insight '{}'", Utility.cleanLogString(existingRdbmsId),
					e);
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(insightEngine, ps);
		}
	}

	public void updateInsightCache(String existingRdbmsId, boolean cacheable, int cacheMinutes, String cacheCron,
			LocalDateTime cachedOn, boolean cacheEncrypt) {
		classLogger.info("Updating the cache of insight '{}': cacheable {}, minutes {}, encrypt {}",
				Utility.cleanLogString(existingRdbmsId), cacheable, cacheMinutes, cacheEncrypt);

		String query = "UPDATE " + TABLE_NAME + " SET " + CACHEABLE_COL + "=?, " + CACHE_MINUTES_COL + "=?, "
				+ CACHE_CRON_COL + "=?, " + CACHED_ON_COL + "=?, " + CACHE_ENCRYPT_COL + "=? WHERE " + QUESTION_ID_COL
				+ "=?";

		PreparedStatement ps = null;
		try {
			ps = insightEngine.getPreparedStatement(query);

			int parameterIndex = 1;
			ps.setBoolean(parameterIndex++, cacheable);
			ps.setInt(parameterIndex++, cacheMinutes);
			if (cacheCron == null) {
				ps.setNull(parameterIndex++, java.sql.Types.VARCHAR);
			} else {
				ps.setString(parameterIndex++, cacheCron);
			}
			if (cachedOn == null) {
				ps.setNull(parameterIndex++, java.sql.Types.TIMESTAMP);
			} else {
				ps.setTimestamp(parameterIndex++, Utility.getSqlTimestampUTC(cachedOn));
			}
			ps.setBoolean(parameterIndex++, cacheEncrypt);
			ps.setString(parameterIndex++, existingRdbmsId);
			ps.execute();
			if (!ps.getConnection().getAutoCommit()) {
				ps.getConnection().commit();
			}
		} catch (Exception e) {
			classLogger.error("Failed to update the cache of insight '{}'", Utility.cleanLogString(existingRdbmsId), e);
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(insightEngine, ps);
		}
	}

	public void updateInsightCachedOn(String existingRdbmsId, ZonedDateTime cachedOn) {
		classLogger.info("Setting the cache date of insight '{}' to {}", Utility.cleanLogString(existingRdbmsId),
				cachedOn);

		String query = "UPDATE " + TABLE_NAME + " SET " + CACHED_ON_COL + "=? WHERE " + QUESTION_ID_COL + "=?";

		PreparedStatement ps = null;
		try {
			ps = insightEngine.getPreparedStatement(query);

			int parameterIndex = 1;
			if (cachedOn == null) {
				ps.setNull(parameterIndex++, java.sql.Types.TIMESTAMP);
			} else {
				ps.setTimestamp(parameterIndex++, Utility.getSqlTimestampUTC(cachedOn));
			}
			ps.setString(parameterIndex++, existingRdbmsId);
			ps.execute();
			if (!ps.getConnection().getAutoCommit()) {
				ps.getConnection().commit();
			}
		} catch (Exception e) {
			classLogger.error("Failed to set the cache date of insight '{}'", Utility.cleanLogString(existingRdbmsId),
					e);
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(insightEngine, ps);
		}
	}

	public void updateInsightGlobal(String existingRdbmsId, boolean isGlobal) {
		classLogger.info("Setting insight '{}' global to {}", Utility.cleanLogString(existingRdbmsId), isGlobal);

		String query = "UPDATE " + TABLE_NAME + " SET " + HIDDEN_INSIGHT_COL + "=? WHERE " + QUESTION_ID_COL + "=?";

		PreparedStatement ps = null;
		try {
			ps = insightEngine.getPreparedStatement(query);

			int parameterIndex = 1;
			ps.setBoolean(parameterIndex++, !isGlobal);
			ps.setString(parameterIndex++, existingRdbmsId);
			ps.execute();
			if (!ps.getConnection().getAutoCommit()) {
				ps.getConnection().commit();
			}
		} catch (Exception e) {
			classLogger.error("Failed to set whether insight '{}' is global", Utility.cleanLogString(existingRdbmsId),
					e);
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(insightEngine, ps);
		}
	}

	public void batchInsightMetadata(PreparedStatement insertPs, String insightId, String metaKey, String metaValue,
			int order) {
		try {
			insertPs.setString(1, insightId);
			insertPs.setString(2, metaKey);
			insertPs.setString(3, metaValue);
			insertPs.setInt(4, order);
			insertPs.addBatch();
		} catch (Exception e) {
			classLogger.error("Failed to add metadata '{}' of insight '{}' to the insert batch",
					Utility.cleanLogString(metaKey), Utility.cleanLogString(insightId), e);
		}
	}

	/**
	 * Drop specific insights from the insight
	 * 
	 * @param insightIDs
	 */
	public void dropInsight(String... insightIDs) {
		String deleteQuery = "DELETE FROM QUESTION_ID WHERE ID=?";
		classLogger.info("Deleting insights {}", Utility.cleanLogString(Arrays.toString(insightIDs)));
		PreparedStatement ps = null;
		try {
			ps = insightEngine.getPreparedStatement(deleteQuery);
			for (String id : insightIDs) {
				ps.setString(1, id);
				ps.addBatch();
			}
			ps.executeBatch();
			if (!ps.getConnection().getAutoCommit()) {
				ps.getConnection().commit();
			}
		} catch (Exception e) {
			classLogger.error("Failed to delete insights {}", Utility.cleanLogString(Arrays.toString(insightIDs)), e);
		} finally {
			// With connection pooling each statement has its own connection to return
			ConnectionUtils.closeAllConnectionsIfPooling(insightEngine, ps);
		}

		deleteQuery = "DELETE FROM INSIGHTMETA WHERE INSIGHTID=?";
		classLogger.info("Deleting the metadata of insights {}", Utility.cleanLogString(Arrays.toString(insightIDs)));
		PreparedStatement stmt = null;
		try {
			stmt = insightEngine.getPreparedStatement(deleteQuery);
			for (String id : insightIDs) {
				stmt.setString(1, id);
				stmt.addBatch();
			}
			stmt.executeBatch();
			if (!stmt.getConnection().getAutoCommit()) {
				stmt.getConnection().commit();
			}
		} catch (Exception e) {
			classLogger.error("Failed to delete the metadata of insights {}",
					Utility.cleanLogString(Arrays.toString(insightIDs)), e);
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(insightEngine, stmt);
		}
	}

	/**
	 * Drop specific insights from the insight
	 * 
	 * @param insightIDs
	 * @throws Exception
	 */
	public void dropInsight(Collection<String> insightIDs) throws Exception {
		String deleteQuery = "DELETE FROM QUESTION_ID WHERE ID=?";
		classLogger.info("Deleting insights {}", Utility.cleanLogString(String.valueOf(insightIDs)));
		PreparedStatement ps = null;
		try {
			ps = insightEngine.getPreparedStatement(deleteQuery);
			for (String id : insightIDs) {
				ps.setString(1, id);
				ps.addBatch();
			}
			ps.executeBatch();
			if (!ps.getConnection().getAutoCommit()) {
				ps.getConnection().commit();
			}
		} catch (Exception e) {
			classLogger.error("Failed to delete insights {}", Utility.cleanLogString(String.valueOf(insightIDs)), e);
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(insightEngine, ps);
		}
	}

	/**
	 * Prepares the INSERT statement for one insight row on a connection of the
	 * insights database. The caller owns the statement and closes it, with its
	 * connection when pooled, as {@link #addInsight} does through
	 * {@code ConnectionUtils.closeAllConnectionsIfPooling}.
	 *
	 * @return the prepared statement, its placeholders in the order
	 *         {@link #batchInsight} binds them
	 * @throws IllegalArgumentException if the statement cannot be prepared, with
	 *                                  the failure as its cause
	 */
	public PreparedStatement getAddInsightPreparedStatement() {
		try {
			return insightEngine.getPreparedStatement(getAddInsightSql());
		} catch (Exception e) {
			classLogger.error("Failed to prepare the insight insert statement", e);
			throw new IllegalArgumentException("Error occurred generating the prepared statement to insert the insight",
					e);
		}
	}

	/**
	 * The INSERT statement for one insight row, with a placeholder for each column
	 * in the order {@link #batchInsight} binds them, for a caller that prepares it
	 * on its own connection.
	 *
	 * @return the statement's SQL, in this insights database's dialect
	 */
	public String getAddInsightSql() {
		return queryUtil.createInsertPreparedStatementString(TABLE_NAME, ADD_INSIGHT_COLUMNS);
	}

	/**
	 * The INSERT statement for one insight metadata row, with a placeholder for
	 * each column in the order {@link #batchInsightMetadata} binds them, for a
	 * caller that prepares it on its own connection.
	 *
	 * @return the statement's SQL, in this insights database's dialect
	 */
	public String getAddInsightMetaSql() {
		return queryUtil.createInsertPreparedStatementString("INSIGHTMETA", ADD_INSIGHT_META_COLUMNS);
	}

	/**
	 * 
	 * @param pixelRecipeToSave
	 * @return
	 */
	public static String getClobRecipeSyntax(String[] pixelRecipeToSave) {
		return gson.toJson(pixelRecipeToSave);
	}

	/**
	 * 
	 * @param pixelRecipeToSave
	 * @return
	 */
	public static String getClobRecipeSyntax(Collection<String> pixelRecipeToSave) {
		return getClobRecipeSyntax(pixelRecipeToSave.toArray(new String[pixelRecipeToSave.size()]));
	}

}
