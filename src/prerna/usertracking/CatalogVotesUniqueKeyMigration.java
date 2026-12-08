package prerna.usertracking;

import java.sql.Connection;
import java.sql.Timestamp;
import java.sql.Types;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.util.QueryExecutionUtility;
import prerna.util.QueryExecutionUtility.JdbcStage;

/**
 * The start up stages that ready a user tracking database for the
 * USER_CATALOG_VOTES_USER_ENGINE_UNIQUE key {@link UserTrackingOwlCreator}
 * declares, added on 2026-12-08 with that key. A database started on an earlier
 * release can hold USER_CATALOG_VOTES rows the key refuses, and a unique index
 * is not created over them. Both stages run after the plain indexes and before
 * the unique key:
 * <ul>
 * <li>{@link #removeKeylessRows()} deletes the rows with no USERID, TYPE or
 * ENGINEID. Such a row is the vote of no login, or on no engine, and no read of
 * a login's votes matches it. SQL Server, and Oracle for a key of several
 * columns, refuse a second row with the same null key, so two such rows would
 * keep the key from being created.</li>
 * <li>{@link #removeDuplicates()}: of the rows of one login and engine, the one
 * modified last is kept, as the login's latest vote. Every row of the login and
 * engine is deleted and that row is inserted back, since the rows have no other
 * column that tells them apart.</li>
 * </ul>
 * Each deletion and removal is logged.
 *
 * @deprecated Added 2026-12-08. Release from before this unique key commit may
 *             hold duplicate rows.
 */
@Deprecated
final class CatalogVotesUniqueKeyMigration {

	private static final Logger classLogger = LogManager.getLogger(CatalogVotesUniqueKeyMigration.class);

	/**
	 * A login and engine with more than one USER_CATALOG_VOTES row.
	 *
	 * @param userId   USERID
	 * @param type     TYPE
	 * @param engineId ENGINEID
	 */
	private record DuplicateVote(String userId, String type, String engineId) {
	}

	/**
	 * One stored USER_CATALOG_VOTES row's vote, read to keep one row of a login and
	 * engine that has several.
	 *
	 * @param vote         VOTE, or null when the row has none
	 * @param lastModified LAST_MODIFIED
	 */
	private record StoredVote(Integer vote, Timestamp lastModified) {
	}

	private CatalogVotesUniqueKeyMigration() {
	}

	/**
	 * The stage that deletes the USER_CATALOG_VOTES rows with no USERID, TYPE or
	 * ENGINEID, as the class describes.
	 *
	 * @return the stage, to run before the unique key is created
	 */
	@Deprecated
	static JdbcStage removeKeylessRows() {
		return new JdbcStage("keyless catalog votes",
				"Deleting the USER_CATALOG_VOTES rows with no USERID, TYPE or ENGINEID", conn -> {
					int removed = QueryExecutionUtility.executeUpdate(conn,
							"DELETE FROM USER_CATALOG_VOTES WHERE USERID IS NULL OR TYPE IS NULL OR ENGINEID IS NULL",
							QueryExecutionUtility.NO_PARAMETERS);
					if (removed > 0) {
						classLogger.info("Deleted {} USER_CATALOG_VOTES rows with no USERID, TYPE or ENGINEID",
								removed);
					}
				});
	}

	/**
	 * The stage that removes the duplicate USER_CATALOG_VOTES rows, as the class
	 * describes.
	 *
	 * @return the stage, to run before the unique key is created
	 */
	@Deprecated
	static JdbcStage removeDuplicates() {
		return new JdbcStage("duplicate catalog votes",
				"Keeping the last modified USER_CATALOG_VOTES row of each login and engine",
				conn -> removeDuplicateVotes(conn));
	}

	/**
	 * Keeps the last modified USER_CATALOG_VOTES row of each login and engine that
	 * has several, on the caller's connection.
	 *
	 * @param conn connection whose transaction the caller owns
	 * @throws Exception when a statement fails
	 */
	private static void removeDuplicateVotes(Connection conn) throws Exception {
		List<DuplicateVote> duplicateVotes = QueryExecutionUtility.queryList(conn,
				"SELECT USERID, TYPE, ENGINEID FROM USER_CATALOG_VOTES WHERE USERID IS NOT NULL AND TYPE IS NOT NULL AND ENGINEID IS NOT NULL GROUP BY USERID, TYPE, ENGINEID HAVING COUNT(*) > 1",
				QueryExecutionUtility.NO_PARAMETERS,
				rs -> new DuplicateVote(rs.getString(1), rs.getString(2), rs.getString(3)));
		for (DuplicateVote duplicate : duplicateVotes) {
			List<StoredVote> rows = QueryExecutionUtility.queryList(conn,
					"SELECT VOTE, LAST_MODIFIED FROM USER_CATALOG_VOTES WHERE USERID = ? AND TYPE = ? AND ENGINEID = ?",
					ps -> {
						ps.setString(1, duplicate.userId());
						ps.setString(2, duplicate.type());
						ps.setString(3, duplicate.engineId());
					}, rs -> {
						int vote = rs.getInt(1);
						return new StoredVote(rs.wasNull() ? null : vote, rs.getTimestamp(2));
					});
			// another writer removed the rows since they were counted
			if (rows.isEmpty()) {
				continue;
			}
			// a row with no LAST_MODIFIED counts as the oldest
			StoredVote kept = Collections.max(rows,
					Comparator.comparing(row -> row.lastModified(), Comparator.nullsFirst(Comparator.naturalOrder())));
			QueryExecutionUtility.executeUpdate(conn,
					"DELETE FROM USER_CATALOG_VOTES WHERE USERID = ? AND TYPE = ? AND ENGINEID = ?", ps -> {
						ps.setString(1, duplicate.userId());
						ps.setString(2, duplicate.type());
						ps.setString(3, duplicate.engineId());
					});
			QueryExecutionUtility.executeUpdate(conn,
					"INSERT INTO USER_CATALOG_VOTES (USERID, TYPE, ENGINEID, VOTE, LAST_MODIFIED) VALUES (?, ?, ?, ?, ?)",
					ps -> {
						ps.setString(1, duplicate.userId());
						ps.setString(2, duplicate.type());
						ps.setString(3, duplicate.engineId());
						if (kept.vote() == null) {
							ps.setNull(4, Types.INTEGER);
						} else {
							ps.setInt(4, kept.vote());
						}
						ps.setTimestamp(5, kept.lastModified());
					});
			classLogger.info("Kept the last modified of the {} USER_CATALOG_VOTES rows of {} {} on engine {}",
					rows.size(), duplicate.type(), duplicate.userId(), duplicate.engineId());
		}
	}
}
