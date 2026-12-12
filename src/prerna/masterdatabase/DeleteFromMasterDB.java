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
package prerna.masterdatabase;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.engine.api.IRDBMSEngine;
import prerna.util.ConnectionUtils;
import prerna.util.LocalMasterConceptIdHash;
import prerna.util.QueryExecutionUtility;
import prerna.util.SystemEngineRegistry;
import prerna.util.Utility;

public class DeleteFromMasterDB {

	private static final Logger classLogger = LogManager.getLogger(DeleteFromMasterDB.class);

	/** How many ids one statement removing unreferenced rows is given. */
	private static final int ID_BATCH_SIZE = 500;

	/**
	 *
	 * @param engineId
	 * @return
	 */
	public boolean deleteEngineRDBMS(String engineId) {
		classLogger.info("Removing engine {} from Local Master", Utility.cleanLogString(engineId));
		IRDBMSEngine localMasterEngine = SystemEngineRegistry.getLocalMasterDb();
		Connection conn = null;
		try {
			conn = localMasterEngine.getConnection();

			// the CONCEPT and RELATION rows are shared by name across engines, so they are
			// not simply the engine's to delete; but the ones only this engine held are left
			// behind, with a new set added by the next sync, unless they are found here
			// while the engine's rows still say which they are
			Set<String> conceptIds = new LinkedHashSet<>();
			Set<String> relationIds = new LinkedHashSet<>();
			try {
				readEngineIds(conn, engineId, conceptIds, relationIds);
			} catch (SQLException e) {
				classLogger.error("Error reading the concept and relation ids of engine {}",
						Utility.cleanLogString(engineId), e);
			}

			String metaDeleteSql = "DELETE FROM conceptmetadata WHERE physicalnameid in (SELECT physicalnameid FROM engineconcept WHERE engine = ?)";
			String relationDeleteSql = "DELETE FROM enginerelation WHERE engine = ?";
			String conceptDeleteSql = "DELETE FROM engineconcept WHERE engine = ?";
			String engineDeleteSql = "DELETE FROM engine WHERE id = ?";
			String metamodelPositionDeleteSql = "DELETE FROM METAMODELPOSITION WHERE ENGINEID = ?";
			for (String sql : new String[] { metaDeleteSql, relationDeleteSql, conceptDeleteSql, engineDeleteSql,
					metamodelPositionDeleteSql }) {
				try (PreparedStatement statement = conn.prepareStatement(sql)) {
					statement.setString(1, engineId);
					int rowsDeleted = statement.executeUpdate();
					classLogger.info("Deleted {} rows for engine {} and query {}", rowsDeleted,
							Utility.cleanLogString(engineId), sql);
				} catch (SQLException e) {
					classLogger.error("Error running delete for engine {} and query {}",
							Utility.cleanLogString(engineId), sql, e);
				}
			}

			// now the rows nothing refers to any longer
			LocalMasterSyncLock.LOCK.lock();
			try {
				removeUnreferencedRows(conn, engineId, conceptIds, relationIds);
			} catch (SQLException e) {
				classLogger.error("Error removing the concept and relation rows left by engine {}",
						Utility.cleanLogString(engineId), e);
			} finally {
				LocalMasterSyncLock.LOCK.unlock();
			}

			String kvDeleteSql = "DELETE FROM kvstore WHERE k like ?";
			try (PreparedStatement statement = conn.prepareStatement(kvDeleteSql)) {
				statement.setString(1, "%" + engineId + "%PHYSICAL");
				int rowsDeleted = statement.executeUpdate();
				classLogger.info("Deleted {} rows for engine {} and query {}", rowsDeleted,
						Utility.cleanLogString(engineId), kvDeleteSql);
			} catch (SQLException e) {
				classLogger.error("Error running delete for engine {} and query {}", Utility.cleanLogString(engineId),
						kvDeleteSql, e);
			}

			// this is so if we load db again
			// the values are refreshed
			LocalMasterConceptIdHash.getInstance().clear();
		} catch (Exception ex) {
			classLogger.info("Error removing engine {} from Local Master", Utility.cleanLogString(engineId));
			return false;
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(localMasterEngine, conn);
		}
		return true;
	}

	/**
	 * Reads the CONCEPT ids and RELATION ids the engine's rows refer to.
	 *
	 * @param conn        the local master connection
	 * @param engineId    the engine
	 * @param conceptIds  gets the ids of the concepts, and of the properties' parents
	 * @param relationIds gets the ids of the relations
	 */
	static void readEngineIds(Connection conn, String engineId, Set<String> conceptIds, Set<String> relationIds)
			throws SQLException {
		String conceptSql = "SELECT localconceptid FROM engineconcept WHERE engine = ? AND localconceptid IS NOT NULL"
				+ " UNION SELECT parentlocalconceptid FROM engineconcept WHERE engine = ? AND parentlocalconceptid IS NOT NULL";
		try (PreparedStatement statement = conn.prepareStatement(conceptSql)) {
			statement.setString(1, engineId);
			statement.setString(2, engineId);
			try (ResultSet rs = statement.executeQuery()) {
				while (rs.next()) {
					conceptIds.add(rs.getString(1));
				}
			}
		}

		String relationSql = "SELECT DISTINCT relationid FROM enginerelation WHERE engine = ? AND relationid IS NOT NULL";
		try (PreparedStatement statement = conn.prepareStatement(relationSql)) {
			statement.setString(1, engineId);
			try (ResultSet rs = statement.executeQuery()) {
				while (rs.next()) {
					relationIds.add(rs.getString(1));
				}
			}
		}
	}

	/**
	 * Removes the RELATION rows, and then the CONCEPT rows, from the ones given
	 * that no other row refers to. Each sync of an engine gives its names new ids,
	 * so those it leaves behind would otherwise stay for good, and the CONCEPT table
	 * would grow by a row for every name on each sync.
	 *
	 * @param conn        the local master connection
	 * @param engineId    the engine, for the log
	 * @param conceptIds  the concepts the engine referred to
	 * @param relationIds the relations the engine referred to
	 */
	static void removeUnreferencedRows(Connection conn, String engineId, Set<String> conceptIds,
			Set<String> relationIds) throws SQLException {
		// the concepts a removed relation joined are also candidates
		Set<String> candidateConceptIds = new LinkedHashSet<>(conceptIds);

		int relationsDeleted = 0;
		for (List<String> batch : batches(relationIds)) {
			String notReferenced = " WHERE id IN (" + QueryExecutionUtility.placeholders(batch.size()) + ")"
					+ " AND NOT EXISTS (SELECT 1 FROM enginerelation WHERE enginerelation.relationid = relation.id)";
			try (PreparedStatement statement = conn
					.prepareStatement("SELECT sourceid, targetid FROM relation" + notReferenced)) {
				QueryExecutionUtility.bindAll(statement, 1, batch);
				try (ResultSet rs = statement.executeQuery()) {
					while (rs.next()) {
						candidateConceptIds.add(rs.getString(1));
						candidateConceptIds.add(rs.getString(2));
					}
				}
			}
			try (PreparedStatement statement = conn.prepareStatement("DELETE FROM relation" + notReferenced)) {
				QueryExecutionUtility.bindAll(statement, 1, batch);
				relationsDeleted += statement.executeUpdate();
			}
		}
		candidateConceptIds.remove(null);

		int conceptsDeleted = 0;
		for (List<String> batch : batches(candidateConceptIds)) {
			String sql = "DELETE FROM concept WHERE localconceptid IN ("
					+ QueryExecutionUtility.placeholders(batch.size()) + ")"
					+ " AND NOT EXISTS (SELECT 1 FROM engineconcept WHERE engineconcept.localconceptid = concept.localconceptid)"
					+ " AND NOT EXISTS (SELECT 1 FROM engineconcept WHERE engineconcept.parentlocalconceptid = concept.localconceptid)"
					+ " AND NOT EXISTS (SELECT 1 FROM relation WHERE relation.sourceid = concept.localconceptid)"
					+ " AND NOT EXISTS (SELECT 1 FROM relation WHERE relation.targetid = concept.localconceptid)"
					+ " AND NOT EXISTS (SELECT 1 FROM enginerelation WHERE enginerelation.sourceconceptid = concept.localconceptid)"
					+ " AND NOT EXISTS (SELECT 1 FROM enginerelation WHERE enginerelation.targetconceptid = concept.localconceptid)";
			try (PreparedStatement statement = conn.prepareStatement(sql)) {
				QueryExecutionUtility.bindAll(statement, 1, batch);
				conceptsDeleted += statement.executeUpdate();
			}
		}

		classLogger.info("Removed {} concept rows and {} relation rows that only engine {} referred to",
				conceptsDeleted, relationsDeleted, Utility.cleanLogString(engineId));
	}

	private static List<List<String>> batches(Set<String> ids) {
		List<String> all = new ArrayList<>(ids);
		List<List<String>> batches = new ArrayList<>();
		for (int i = 0; i < all.size(); i += ID_BATCH_SIZE) {
			batches.add(all.subList(i, Math.min(i + ID_BATCH_SIZE, all.size())));
		}
		return batches;
	}

}
