package prerna.auth.utils;

import org.javatuples.Pair;

import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.query.querystruct.filters.AndQueryFilter;
import prerna.query.querystruct.filters.IQueryFilter;
import prerna.query.querystruct.filters.OrQueryFilter;
import prerna.query.querystruct.filters.SimpleQueryFilter;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.nounmeta.NounMetadata;

/**
 * Query filters that keep a user's rows in a table that stores a user as an id
 * column and a login type column. A row that stores no login type matches its
 * id under any type, since its type is not known.
 */
public final class LoginFilters {

	private LoginFilters() {

	}

	/**
	 * Keeps the rows of one login: its id, with its login type or no type.
	 *
	 * @param idColumn   the user id column, such as {@code ROOM__USER_ID}
	 * @param typeColumn the login type column, such as {@code ROOM__USER_TYPE}
	 * @param login      the login's id and login type; a null type matches the id
	 *                   under any type
	 * @return the filter
	 */
	public static IQueryFilter belongsToLogin(String idColumn, String typeColumn, Pair<String, String> login) {
		SimpleQueryFilter id = SimpleQueryFilter.makeColToValFilter(idColumn, "==", login.getValue0());
		if (login.getValue1() == null) {
			return id;
		}
		OrQueryFilter type = new OrQueryFilter();
		type.addFilter(SimpleQueryFilter.makeColToValFilter(typeColumn, "==", login.getValue1()));
		type.addFilter(SimpleQueryFilter.makeColToValFilter(typeColumn, "==", null, PixelDataType.NULL_VALUE));
		AndQueryFilter owner = new AndQueryFilter();
		owner.addFilter(id);
		owner.addFilter(type);
		return owner;
	}

	/**
	 * Keeps the rows of any of a user's logins, each matched as
	 * {@link #belongsToLogin(String, String, Pair)} matches it.
	 *
	 * @param idColumn   the user id column, such as {@code ROOM__USER_ID}
	 * @param typeColumn the login type column, such as {@code ROOM__USER_TYPE}
	 * @param user       the user; their logins come from the session
	 * @return the filter, which matches no rows when the user has no logins
	 */
	public static IQueryFilter belongsToAnyLogin(String idColumn, String typeColumn, User user) {
		OrQueryFilter anyLogin = new OrQueryFilter();
		if (user != null) {
			for (AuthProvider login : user.getLogins()) {
				anyLogin.addFilter(belongsToLogin(idColumn, typeColumn,
						Pair.with(user.getAccessToken(login).getId(), login.getLabel())));
			}
		}
		if (anyLogin.isEmpty()) {
			// no logins must never become an unrestricted query
			return new SimpleQueryFilter(new NounMetadata(1, PixelDataType.CONST_INT), "==",
					new NounMetadata(0, PixelDataType.CONST_INT));
		}
		return anyLogin;
	}

	/**
	 * Says whether a row's stored user is one of a user's logins: the ids match,
	 * and the row's login type matches that login's or the row has none.
	 *
	 * @param user    the user; their logins come from the session
	 * @param rowId   the user id stored on the row
	 * @param rowType the login type stored on the row; null when the row has none
	 * @return true when the row belongs to one of the user's logins
	 */
	public static boolean isAnyLoginOf(User user, String rowId, String rowType) {
		if (user == null || rowId == null) {
			return false;
		}
		for (AuthProvider login : user.getLogins()) {
			if (rowId.equals(user.getAccessToken(login).getId())
					&& (rowType == null || rowType.equals(login.getLabel()))) {
				return true;
			}
		}
		return false;
	}
}
