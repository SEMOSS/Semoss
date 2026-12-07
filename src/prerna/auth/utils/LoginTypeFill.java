package prerna.auth.utils;

import java.util.List;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.engine.api.IRDBMSEngine;
import prerna.util.QueryExecutionUtility;

/**
 * Fills the login type on rows that store a user id without one. A user is an
 * id and a login type, and rows written before a table stored the type keep
 * only the id. Each id with exactly one login in SMSS_USER takes that login's
 * type. An id with logins of several types, or with none, keeps no type, and
 * its rows go on matching the id under any login type.
 */
public final class LoginTypeFill {

	private static final Logger classLogger = LogManager.getLogger(LoginTypeFill.class);

	/**
	 * What a fill did.
	 *
	 * @param filled  the rows given a login type
	 * @param untyped the rows that still have none, since their ids have logins of
	 *                several types or none
	 */
	public record Result(int filled, int untyped) {
	}

	private LoginTypeFill() {

	}

	/**
	 * Gives each row of a table whose login type is empty the type of its id's sole
	 * login. Only rows with no type change, so the fill can run on every startup,
	 * and on several servers at once. A failure is logged and the rows keep no
	 * type.
	 *
	 * @param engine     the database that holds the table
	 * @param table      the table, such as ROOM
	 * @param idColumn   the user id column, such as USER_ID
	 * @param typeColumn the login type column, such as USER_TYPE
	 * @return the rows filled and the rows still without a type; both are 0 when
	 *         the fill failed
	 */
	public static Result fillFromSoleLogin(IRDBMSEngine engine, String table, String idColumn, String typeColumn) {
		String untypedRows = " FROM " + table + " WHERE " + typeColumn + " IS NULL AND " + idColumn + " IS NOT NULL";
		try {
			List<String> ids = QueryExecutionUtility.queryList(engine, "SELECT DISTINCT " + idColumn + untypedRows,
					ps -> {
					}, rs -> rs.getString(1));
			if (ids.isEmpty()) {
				return new Result(0, 0);
			}

			int filled = 0;
			Map<String, String> soleTypes = SecurityUserUtils.getSoleLoginTypes(ids);
			if (!soleTypes.isEmpty()) {
				int[] counts = QueryExecutionUtility.executeBatch(engine, "UPDATE " + table + " SET " + typeColumn
						+ " = ? WHERE " + idColumn + " = ? AND " + typeColumn + " IS NULL", soleTypes.entrySet(),
						(ps, login) -> {
							ps.setString(1, login.getValue());
							ps.setString(2, login.getKey());
						});
				for (int count : counts) {
					filled += Math.max(count, 0);
				}
			}

			Integer untyped = QueryExecutionUtility.queryOne(engine, "SELECT COUNT(*)" + untypedRows, ps -> {
			}, rs -> rs.getInt(1));
			Result result = new Result(filled, untyped == null ? 0 : untyped);
			if (result.filled() > 0 || result.untyped() > 0) {
				classLogger.info("Gave {} {} rows their login type; {} rows keep none, since their ids have logins "
						+ "of several types or none", result.filled(), table, result.untyped());
			}
			return result;
		} catch (Exception e) {
			classLogger.warn("Unable to fill the login type on {} rows", table, e);
			return new Result(0, 0);
		}
	}
}
