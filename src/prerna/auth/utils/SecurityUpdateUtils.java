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
package prerna.auth.utils;

import java.sql.Connection;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.javatuples.Pair;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.PasswordRequirements;
import prerna.auth.User;
import prerna.auth.access.ModelUsageLimit;
import prerna.auth.access.ModelUsageLimitKey;
import prerna.date.SemossDate;
import prerna.engine.api.IRDBMSEngine;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.usertracking.AuditEventType;
import prerna.usertracking.AuditSeverity;
import prerna.usertracking.AuditTargetType;
import prerna.usertracking.UserAuditTrailUtils;
import prerna.util.Constants;
import prerna.util.QueryExecutionUtility;
import prerna.util.SystemEngineRegistry;
import prerna.util.Utility;
import prerna.util.ValueUtils;
import prerna.util.sql.AbstractSqlQueryUtil;

public class SecurityUpdateUtils extends AbstractSecurityUtils {

	private static final Logger classLogger = LogManager.getLogger(SecurityUpdateUtils.class);

	/**
	 * Moves a person's permissions to a new id and login type: new id, new type,
	 * old id, then the old type's condition
	 */
	private static final String[] MOVE_PERMISSIONS = new String[] {
			"UPDATE ENGINEPERMISSION SET USERID=?, TYPE=? WHERE USERID=? AND TYPE",
			"UPDATE PROJECTPERMISSION SET USERID=?, TYPE=? WHERE USERID=? AND TYPE",
			"UPDATE USERINSIGHTPERMISSION SET USERID=?, TYPE=? WHERE USERID=? AND TYPE" };
	/**
	 * Moves the model usage limits on a person's grants to a new id and login type:
	 * new id, new type, the key type of a person's limit, old id, then the old
	 * type's condition
	 */
	private static final String MOVE_DIRECT_LIMITS = "UPDATE MODELUSAGELIMIT SET SUBJECTID=?, SUBJECTTYPE=? "
			+ "WHERE LIMITTYPE=? AND ENGINEID IS NOT NULL AND SUBJECTID=? AND SUBJECTTYPE";
	/**
	 * Moves a person's all-models default to a new id and login type: new id, new
	 * type, the key type of a person's limit, old id, then the old type's condition
	 */
	private static final String MOVE_ALL_MODELS_DEFAULT = "UPDATE MODELUSAGELIMIT SET SUBJECTID=?, SUBJECTTYPE=? "
			+ "WHERE LIMITTYPE=? AND ENGINEID IS NULL AND SUBJECTID=? AND SUBJECTTYPE";
	/**
	 * Finds whether the account of a login awaits its first sign in: the id, then
	 * the login type
	 */
	private static final String FIND_LOGIN_AWAITING_FIRST_LOGIN = "SELECT AWAITINGFIRSTLOGIN FROM SMSS_USER "
			+ "WHERE ID=? AND TYPE=?";
	/**
	 * Finds an account that awaits its first sign in, made for a login under its
	 * login type or with no login type: true, the login type, the login's id, then
	 * its email, or its id again when it has no email
	 */
	private static final String FIND_ACCOUNT_AWAITING_LOGIN = "SELECT ID, TYPE FROM SMSS_USER WHERE AWAITINGFIRSTLOGIN=? "
			+ "AND (TYPE=? OR TYPE IS NULL OR TYPE='') AND (ID=? OR ID=?)";
	/**
	 * Gives an account that awaits its first sign in the id, login type, name,
	 * username and email of the login it was made for, keeping its own name,
	 * username and email where the login has none: the new id and type, the name,
	 * username and email, then the account's id; the account's login type condition
	 * follows
	 */
	private static final String CLAIM_ACCOUNT = "UPDATE SMSS_USER SET ID=?, TYPE=?, NAME=COALESCE(?, NAME), "
			+ "USERNAME=COALESCE(?, USERNAME), EMAIL=COALESCE(?, EMAIL) WHERE ID=?";
	/**
	 * Saves the name, username and email a login provider sent for a person,
	 * keeping the account's own where the value is null: the name, username and
	 * email, then the login's id and login type
	 */
	private static final String UPDATE_OAUTH_USER = "UPDATE SMSS_USER SET NAME=COALESCE(?, NAME), "
			+ "USERNAME=COALESCE(?, USERNAME), EMAIL=COALESCE(?, EMAIL) WHERE ID=? AND TYPE=?";
	/**
	 * Adds a person who signs in with a login provider: the person, when they made
	 * the account and last signed in, who made it for them, then true, since the
	 * account awaits its first sign in
	 */
	private static final String INSERT_OAUTH_USER = "INSERT INTO SMSS_USER (ID, NAME, USERNAME, EMAIL, TYPE, ADMIN, "
			+ "PUBLISHER, EXPORTER, DATECREATED, LASTLOGIN, CREATEDBY, CREATEDBYTYPE, AWAITINGFIRSTLOGIN) "
			+ "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)";
	/**
	 * Adds an account someone makes for a person, which awaits its first sign in
	 */
	private static final String INSERT_ACCOUNT = "INSERT INTO SMSS_USER (ID, USERNAME, NAME, EMAIL, PASSWORD, SALT, "
			+ "TYPE, PHONE, PHONEEXTENSION, COUNTRYCODE, ADMIN, PUBLISHER, EXPORTER, DATECREATED, CREATEDBY, "
			+ "CREATEDBYTYPE, AWAITINGFIRSTLOGIN) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)";
	/**
	 * Records the first sign in of a login whose account awaits it: false, the
	 * time, the id, the login type, then true
	 */
	private static final String RECORD_FIRST_LOGIN = "UPDATE SMSS_USER SET AWAITINGFIRSTLOGIN=?, FIRSTLOGIN=? "
			+ "WHERE ID=? AND TYPE=? AND AWAITINGFIRSTLOGIN=?";
	/** Finds who made the account of a login: the id, then the login type */
	private static final String FIND_CREATED_BY = "SELECT CREATEDBY, CREATEDBYTYPE FROM SMSS_USER WHERE ID=? AND TYPE=?";
	/**
	 * The name and username an account an admin added kept in place of its owner's
	 * until their first sign in. The startup fill marks the accounts that have it
	 * awaiting their first sign in, then clears it
	 */
	private static final String ADMIN_ADDED_USER = "ADMIN_ADDED_USER";
	/**
	 * Marks the accounts with no first sign in state that await it: true, the
	 * placeholder name and username, then the native login type. An account awaits
	 * its first sign in when it was never signed in to, when its last sign in is
	 * the time it was made, which a directory add sets, or when it still has the
	 * placeholder name or username and is not a native login, since only the first
	 * sign in of a provider login replaces them
	 */
	private static final String MARK_AWAITING_FIRST_LOGIN = "UPDATE SMSS_USER SET AWAITINGFIRSTLOGIN=? "
			+ "WHERE AWAITINGFIRSTLOGIN IS NULL AND (LASTLOGIN IS NULL OR LASTLOGIN=DATECREATED "
			+ "OR ((NAME=? OR USERNAME=?) AND (TYPE IS NULL OR TYPE<>?)))";
	/** Marks the other accounts with no first sign in state signed in: false */
	private static final String MARK_SIGNED_IN = "UPDATE SMSS_USER SET AWAITINGFIRSTLOGIN=? "
			+ "WHERE AWAITINGFIRSTLOGIN IS NULL";
	/** Clears the placeholder name: the placeholder */
	private static final String CLEAR_PLACEHOLDER_NAME = "UPDATE SMSS_USER SET NAME=NULL WHERE NAME=?";
	/** Clears the placeholder username: the placeholder */
	private static final String CLEAR_PLACEHOLDER_USERNAME = "UPDATE SMSS_USER SET USERNAME=NULL WHERE USERNAME=?";
	/** Finds a user id, whatever its login type */
	private static final String FIND_LOGIN = "SELECT ID FROM SMSS_USER WHERE ID=? AND (TYPE=? OR TYPE IS NULL OR TYPE='')";
	/** Finds the account of an id under one login type */
	private static final String FIND_EXACT_LOGIN = "SELECT ID FROM SMSS_USER WHERE ID=? AND TYPE=?";
	/**
	 * Gives the accounts of an id kept with no login type a login type: the type,
	 * then the id
	 */
	private static final String TYPE_ACCOUNT_WITH_NO_LOGIN_TYPE = "UPDATE SMSS_USER SET TYPE=? WHERE ID=? "
			+ "AND (TYPE IS NULL OR TYPE='')";

	/**
	 * An account that awaited its first sign in and was claimed for a login
	 *
	 * @param id          the id the account had
	 * @param type        the login type the account had, null or empty when it had
	 *                    none
	 * @param limitsMoved whether model usage limits moved with it, so the caller
	 *                    marks them changed after the commit
	 */
	private record ClaimedAccount(String id, String type, boolean limitsMoved) {
	}

	/**
	 * Only used for static references
	 */
	private SecurityUpdateUtils() {

	}

	/**
	 * Adds a person who signs in with a login provider, as they sign in. See
	 * {@link #addOAuthUser(AccessToken, User)}.
	 *
	 * @param newUser the person's access token; the email is lower cased
	 * @return true when the person is added, false when they claimed an account
	 *         made for them, their login exists already, or cannot be saved, in
	 *         which case nothing is saved
	 * @throws IllegalArgumentException when the token has no id
	 */
	public static boolean addOAuthUser(AccessToken newUser) throws IllegalArgumentException {
		return addOAuthUser(newUser, null);
	}

	/**
	 * Adds a person who signs in with a login provider. Does not create any
	 * relations, simply the node. The account awaits its first sign in, which
	 * {@link #validateUserLogin} records.
	 * <p>
	 * An account that awaits its first sign in, made for this login under its id or
	 * email, is claimed instead: it gets the login's id, login type, name, username
	 * and email, and the permissions and model usage limits set on it move to the
	 * login's id and login type, all in one transaction. The account must have the
	 * login's type, or none, as the first admin's has. Anyone else is added in one
	 * transaction, unless their id already has an account under the same login type
	 * or the user limit is reached. The same id under another login type is another
	 * person and gets its own account.
	 *
	 * @param newUser the person's access token; the email is lower cased
	 * @param addedBy the person adding them from a directory, who is recorded as
	 *                the account's creator, or null when they are signing in
	 * @return true when the person is added, false when they claimed an account
	 *         made for them, their login exists already, or cannot be saved, in
	 *         which case nothing is saved
	 * @throws IllegalArgumentException when the token has no id
	 */
	public static boolean addOAuthUser(AccessToken newUser, User addedBy) throws IllegalArgumentException {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		if (newUser.getId() == null || newUser.getId().isEmpty()) {
			throw new IllegalArgumentException("User id for the token is null or empty. Must provide a valid id.");
		}
		// lower case the emails coming in
		if (newUser.getEmail() != null) {
			newUser.setEmail(newUser.getEmail().toLowerCase());
		}
		Pair<String, String> creator = addedBy == null ? null : User.getPrimaryUserIdAndTypePair(addedBy);

		AbstractSqlQueryUtil queryUtil = securityDb.getQueryUtil();
		try {
			// an account made for this login that awaits its first sign in is claimed
			ClaimedAccount claimed = QueryExecutionUtility.write(securityDb,
					connection -> claimAccountAwaitingLogin(connection, queryUtil, newUser));
			// Null means no account was claimed. Otherwise grants and limits that moved
			// are marked changed, and the account's new id is recorded, after the commit
			if (claimed != null) {
				if (claimed.limitsMoved()) {
					AccessChangeVersion.markChanged();
				}
				auditAccountClaimed(claimed.id(), claimed.type(), newUser, addedBy);
				return false;
			}

			// see if this login already has an account
			String loginType = newUser.getProvider().toString();
			boolean userExists = SecurityQueryUtils.loginExists(newUser.getId(), loginType);
			if (userExists) {
				classLogger.info("User {} with login type {} already exists", newUser.getId(), loginType);
				return false;
			}

			// need to synchronize the adding of new users
			// so that we do not enter here from different threads
			// and add the same user twice
			synchronized (SecurityUpdateUtils.class) {

				// also add the max user limit check
				String userLimitStr = Utility.getDIHelperProperty(Constants.MAX_USER_LIMIT);
				if (userLimitStr != null && !userLimitStr.trim().isEmpty()) {
					try {
						int userLimit = Integer.parseInt(userLimitStr);
						int currentUserCount = SecurityQueryUtils.getApplicationUserCount();

						// A limit of 0 or less sets no limit
						if (userLimit > 0 && currentUserCount + 1 > userLimit) {
							throw new SemossPixelException("User limit exceeded the max value of " + userLimit);
						}
					} catch (NumberFormatException e) {
						classLogger.error("The user limit {} is not a whole number, so no limit is applied",
								Utility.cleanLogString(userLimitStr), e);
					}
				}

				// the check and the insert share a transaction that commits inside this
				// lock, so 2 threads cannot add the same user
				java.sql.Timestamp timestamp = Utility.getCurrentSqlTimestampUTC();
				return QueryExecutionUtility.write(securityDb, connection -> {
					if (loginExists(connection, newUser.getId(), loginType)) {
						return false;
					}
					QueryExecutionUtility.executeUpdate(connection, INSERT_OAUTH_USER, ps -> {
						int parameterIndex = 1;
						ps.setString(parameterIndex++, newUser.getId());
						queryUtil.setNullableString(ps, parameterIndex++, newUser.getName());
						queryUtil.setNullableString(ps, parameterIndex++, newUser.getUsername());
						queryUtil.setNullableString(ps, parameterIndex++, newUser.getEmail());
						ps.setString(parameterIndex++, loginType);
						// we never add ADMIN this way
						ps.setBoolean(parameterIndex++, false);
						// When admins grant publisher or exporter rights, a new user starts
						// without them; otherwise every new user has them
						ps.setBoolean(parameterIndex++, !adminSetPublisher());
						ps.setBoolean(parameterIndex++, !adminSetExporter());
						ps.setTimestamp(parameterIndex++, timestamp);
						// a person added from a directory has not signed in yet
						if (creator == null) {
							ps.setTimestamp(parameterIndex++, timestamp);
						} else {
							ps.setNull(parameterIndex++, java.sql.Types.TIMESTAMP);
						}
						queryUtil.setNullableString(ps, parameterIndex++, creator == null ? null : creator.getValue0());
						queryUtil.setNullableString(ps, parameterIndex++, creator == null ? null : creator.getValue1());
						ps.setBoolean(parameterIndex++, true);
					});
					return true;
				});
			}
		} catch (Exception e) {
			classLogger.error("Unable to add or synchronize OAuth user records.", e);
		}

		return false;
	}

	/**
	 * Claims the account made for a login that awaits its first sign in, in the
	 * caller's transaction. The login's own account, under its id and login type,
	 * is the one claimed when it has one, and only while it awaits its first sign
	 * in. Otherwise an account under the login's email as its id, with the login's
	 * type, or one with no login type under the login's id or email, is claimed.
	 * The account gets the login's id, login type, name, username and email,
	 * keeping its own name, username and email where the login has none, and what
	 * was set up for it moves with it (see {@link #moveAdminAddedUser}).
	 *
	 * @param connection the connection of the caller's transaction
	 * @param queryUtil  the security database's query utility
	 * @param login      the person's access token
	 * @return the account claimed, with whether model usage limits moved, or null
	 *         when no account awaits this login
	 * @throws Exception when a statement fails
	 */
	private static ClaimedAccount claimAccountAwaitingLogin(Connection connection, AbstractSqlQueryUtil queryUtil,
			AccessToken login) throws Exception {
		String newId = login.getId();
		String newType = login.getProvider().toString();
		Boolean ownAccountAwaits = QueryExecutionUtility.queryOne(connection, FIND_LOGIN_AWAITING_FIRST_LOGIN, ps -> {
			ps.setString(1, newId);
			ps.setString(2, newType);
		}, rs -> rs.getBoolean(1));
		String oldId;
		String oldType;
		if (ownAccountAwaits != null) {
			// a login with its own account claims no other one, and its own only until
			// its first sign in
			if (!ownAccountAwaits) {
				return null;
			}
			oldId = newId;
			oldType = newType;
		} else {
			// the account may have been made under the login's email as its id
			String email = ValueUtils.trimToNull(login.getEmail());
			String idOrEmail = email == null ? newId : email;
			String[] awaiting = QueryExecutionUtility.queryOne(connection, FIND_ACCOUNT_AWAITING_LOGIN, ps -> {
				int parameterIndex = 1;
				ps.setBoolean(parameterIndex++, true);
				ps.setString(parameterIndex++, newType);
				ps.setString(parameterIndex++, newId);
				ps.setString(parameterIndex++, idOrEmail);
			}, rs -> new String[] { rs.getString(1), rs.getString(2) });
			if (awaiting == null) {
				return null;
			}
			oldId = awaiting[0];
			oldType = awaiting[1];
		}
		boolean hasOldType = !ValueUtils.isBlank(oldType);
		String claim = CLAIM_ACCOUNT + (hasOldType ? " AND TYPE=?" : " AND (TYPE IS NULL OR TYPE='')");
		QueryExecutionUtility.executeUpdate(connection, claim, ps -> {
			int parameterIndex = 1;
			ps.setString(parameterIndex++, newId);
			ps.setString(parameterIndex++, newType);
			queryUtil.setNullableString(ps, parameterIndex++, ValueUtils.trimToNull(login.getName()));
			queryUtil.setNullableString(ps, parameterIndex++, ValueUtils.trimToNull(login.getUsername()));
			queryUtil.setNullableString(ps, parameterIndex++, ValueUtils.trimToNull(login.getEmail()));
			ps.setString(parameterIndex++, oldId);
			if (hasOldType) {
				ps.setString(parameterIndex++, oldType);
			}
		});
		// the permissions and model usage limits set on the account move with it
		boolean limitsMoved = moveAdminAddedUser(connection, oldId, oldType, newId, newType);
		return new ClaimedAccount(oldId, oldType, limitsMoved);
	}

	/**
	 * Records that an account made for a person took the id and login type of their
	 * login, as a {@link AuditEventType#USER_UPDATE} event. Nothing is recorded
	 * when the account had them already.
	 *
	 * @param oldId   the id the account had
	 * @param oldType the login type the account had, null or empty when it had none
	 * @param login   the person's access token
	 * @param addedBy the person adding them from a directory, or null when the
	 *                person signs in or signs up, who is then the actor
	 */
	static void auditAccountClaimed(String oldId, String oldType, AccessToken login, User addedBy) {
		String newId = login.getId();
		String newType = login.getProvider().toString();
		if (newId.equals(oldId) && newType.equals(oldType)) {
			return;
		}
		String name = ValueUtils.trimToNull(login.getName());
		Map<String, Object> oldValue = new HashMap<>();
		oldValue.put("id", oldId);
		oldValue.put("type", ValueUtils.trimToNull(oldType));
		UserAuditTrailUtils.AuditEvent event = new UserAuditTrailUtils.AuditEvent()
				.eventType(AuditEventType.USER_UPDATE).subject(newId, newType, name)
				.target(AuditTargetType.USER, newId, name).oldValue(oldValue)
				.newValue(Map.of("id", newId, "type", newType)).details(Map.of("changedFields", List.of("id", "type")));
		if (addedBy == null) {
			event.actor(newId, newType, name);
		} else {
			event.actorUser(addedBy);
		}
		UserAuditTrailUtils.recordEvent(event);
	}

	/**
	 * Whether the security database has an account for this id and login type, read
	 * in the caller's transaction: one with the login type, or one with no login
	 * type, which holds for the id under any login type.
	 *
	 * @param connection the connection of the caller's transaction
	 * @param userId     the user id
	 * @param userType   the login type, such as {@code MICROSOFT}
	 * @return whether the login has an account
	 * @throws Exception when the query fails
	 */
	private static boolean loginExists(Connection connection, String userId, String userType) throws Exception {
		return QueryExecutionUtility.queryOne(connection, FIND_LOGIN, ps -> {
			ps.setString(1, userId);
			ps.setString(2, userType);
		}, rs -> rs.getString(1)) != null;
	}

	/**
	 * Moves what an admin set up for a person to the id and login type they sign in
	 * with the first time, in the caller's transaction: their permissions, the
	 * model usage limits on their grants and their all-models default, which keeps
	 * the limits the admin set. The caller calls
	 * {@link AccessChangeVersion#markChanged()} after its transaction commits, when
	 * this returns true.
	 *
	 * @param connection the connection of the caller's transaction
	 * @param oldId      the id the admin added the person with
	 * @param oldType    the login type the admin added the person with; null or
	 *                   empty for an account kept with no login type, whose
	 *                   permissions and limits on grants are kept with none
	 * @param newId      the id they sign in with
	 * @param newType    the login type they sign in with
	 * @return whether anything moved: false when the id and the login type are the
	 *         ones the admin used
	 * @throws Exception when a statement fails
	 */
	static boolean moveAdminAddedUser(Connection connection, String oldId, String oldType, String newId, String newType)
			throws Exception {
		boolean idChanges = !oldId.equals(newId);
		if (!idChanges && Objects.equals(oldType, newType)) {
			return false;
		}
		String userKeyType = ModelUsageLimitKey.Type.USER.name();
		// Finish each query's login type condition: the all-models default must
		// match the old type, or be null when there is none, and the permissions and
		// the limits on grants move from the old type, or from none when the account
		// had none
		boolean hasOldType = !ValueUtils.isBlank(oldType);
		String oldTypeCondition = hasOldType ? "=?" : " IS NULL";
		String moveAllModelsDefault = MOVE_ALL_MODELS_DEFAULT + (oldType == null ? " IS NULL" : "=?");
		for (String movePermissions : MOVE_PERMISSIONS) {
			QueryExecutionUtility.executeUpdate(connection, movePermissions + oldTypeCondition, ps -> {
				int parameterIndex = 1;
				ps.setString(parameterIndex++, newId);
				ps.setString(parameterIndex++, newType);
				ps.setString(parameterIndex++, oldId);
				if (hasOldType) {
					ps.setString(parameterIndex++, oldType);
				}
			});
		}
		QueryExecutionUtility.executeUpdate(connection, MOVE_DIRECT_LIMITS + oldTypeCondition, ps -> {
			int parameterIndex = 1;
			ps.setString(parameterIndex++, newId);
			ps.setString(parameterIndex++, newType);
			ps.setString(parameterIndex++, userKeyType);
			ps.setString(parameterIndex++, oldId);
			if (hasOldType) {
				ps.setString(parameterIndex++, oldType);
			}
		});
		QueryExecutionUtility.executeUpdate(connection, moveAllModelsDefault, ps -> {
			int parameterIndex = 1;
			ps.setString(parameterIndex++, newId);
			ps.setString(parameterIndex++, newType);
			ps.setString(parameterIndex++, userKeyType);
			ps.setString(parameterIndex++, oldId);
			if (oldType != null) {
				ps.setString(parameterIndex++, oldType);
			}
		});
		return true;
	}

	/**
	 * Checks a login against its stored account. It sets the token's locked flag,
	 * last login and last password reset, and locks the account when its last login
	 * is older than the configured days to lock. When the login is not locked, it
	 * records the login time, ends the account's wait for its first sign in, and
	 * saves or loads the token's user metadata. Only the token's values for keys in
	 * USERMETAKEYS are saved.
	 *
	 * @param newUser the login's token, which gets the locked flag, the dates and
	 *                the metadata
	 * @throws Exception when the account or the password rules cannot be read
	 */
	public static void validateUserLogin(AccessToken newUser) throws Exception {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		// the first admin's account, kept with no login type, takes the type of its
		// first sign in, before the account is read by its login type
		adoptAccountWithNoLoginType(newUser);
		// make sure user is not locked out
		Object[] lastLoginDetails = SecurityQueryUtils.getUserLockAndLastLoginAndLastPassReset(newUser.getId(),
				newUser.getProvider());
		if (lastLoginDetails != null) {
			Boolean isLocked = (Boolean) lastLoginDetails[0];
			if (isLocked == null) {
				isLocked = false;
			}
			SemossDate lastLogin = null;
			SemossDate lastPassReset = null;
			if (lastLoginDetails[1] != null) {
				Object potentialDateValue = lastLoginDetails[1];
				if (potentialDateValue instanceof SemossDate) {
					lastLogin = (SemossDate) potentialDateValue;
				} else if (potentialDateValue instanceof String) {
					lastLogin = SemossDate.genTimeStampDateObj(potentialDateValue + "", securityDb.getDatabaseZoneId());
				}
			}
			if (lastLoginDetails[2] != null) {
				Object potentialDateValue = lastLoginDetails[2];
				if (potentialDateValue instanceof SemossDate) {
					lastPassReset = (SemossDate) potentialDateValue;
				} else if (potentialDateValue instanceof String) {
					lastPassReset = SemossDate.genTimeStampDateObj(potentialDateValue + "",
							securityDb.getDatabaseZoneId());
				}
			}

			int daysToLock = PasswordRequirements.getInstance().getDaysToLock();
			int daysToResetPass = PasswordRequirements.getInstance().getPasswordExpirationDays();

			newUser.setLocked(isLocked);
			newUser.setLastLogin(lastLogin);
			newUser.setLastPasswordReset(lastPassReset);

			if (isLocked) {
				classLogger.info("User {} is locked", newUser.getId());
				return;
			}

			// A days to lock of 0 or less locks no account for not signing in
			if (daysToLock > 0 && lastLogin != null) {
				// check to make sure user is not locked
				ZonedDateTime currentTime = ZonedDateTime.now(ZoneId.of("UTC"));
				if (currentTime.isAfter(lastLogin.getZonedDateTime().plusDays(daysToLock))) {
					classLogger.info("User {} is now locked due to not logging in for over {} days", newUser.getId(),
							daysToLock);
					// we should lock the account
					SecurityUpdateUtils.lockUserAccount(true, newUser.getId(), newUser.getProvider());
					newUser.setLocked(true);
					return;
				}
			}

//			if(daysToResetPass > 0) {
//				// check to make sure user is not locked
//				TimeZone tz = TimeZone.getTimeZone(Utility.getApplicationTimeZoneId());
//				LocalDateTime currentTime = Instant.ofEpochMilli(new Date().getTime()).atZone(tz.toZoneId()).toLocalDateTime();
//				if(currentTime.isAfter(lastLogin.getLocalDateTime().plusDays(daysToResetPass))) {
//					logger.info("User " + newUser.getId() + " is now locked due to not resetting password for over " + daysToResetPass + " days");
//					// we should lock the account
//					SecurityUpdateUtils.lockUserAccount(true, newUser.getId(), newUser.getProvider());
//					newUser.setLocked(true);
//					return false;
//				}
//			}
		}

		// if not locked
		// update the last success login
		if (!newUser.isLocked()) {
			SecurityUpdateUtils.updateUserLastLogin(newUser.getId(), newUser.getProvider());
			recordFirstLogin(newUser);

			// if metadata is set on the token, persist its metakeys. otherwise load it
			if (newUser.getMeta() != null) {
				Map<String, Collection<String>> metakeyValues = new HashMap<>(newUser.getMeta());
				metakeyValues.keySet().retainAll(SecurityUserUtils.getAllMetakeys());
				if (!metakeyValues.isEmpty()) {
					SecurityUserUtils.updateUserMetadata(newUser, metakeyValues);
				}
			} else {
				newUser.setMeta(
						SecurityUserUtils.getAggregateUserMetadata(newUser.getId(), newUser.getProvider(), null, true));
			}
		}
	}

	/**
	 * Gives the account of an id kept with no login type, as the first admin's is,
	 * the login type a person signs in with the first time, in one transaction: the
	 * account, and the grants and model usage limits kept with it (see
	 * {@link #moveAdminAddedUser}). Nothing changes when the id has an account
	 * under this login type already, or none kept with no login type. A failure is
	 * logged and the sign in goes on.
	 *
	 * @param login the person's access token
	 */
	private static void adoptAccountWithNoLoginType(AccessToken login) {
		String id = login.getId();
		if (id == null || login.getProvider() == null) {
			return;
		}
		String type = login.getProvider().toString();
		try {
			Boolean limitsMoved = QueryExecutionUtility.write(SystemEngineRegistry.getSecurityDb(), connection -> {
				boolean hasLogin = QueryExecutionUtility.queryOne(connection, FIND_EXACT_LOGIN, ps -> {
					ps.setString(1, id);
					ps.setString(2, type);
				}, rs -> rs.getString(1)) != null;
				if (hasLogin) {
					return null;
				}
				int typed = QueryExecutionUtility.executeUpdate(connection, TYPE_ACCOUNT_WITH_NO_LOGIN_TYPE, ps -> {
					ps.setString(1, type);
					ps.setString(2, id);
				});
				if (typed == 0) {
					return null;
				}
				// the grants and limits kept with no login type move to the type
				return moveAdminAddedUser(connection, id, "", id, type);
			});
			// Null means no account was kept with no login type. Grants and limits that
			// moved are marked changed after the commit
			if (limitsMoved != null) {
				classLogger.info("Gave the account {} kept with no login type the login type {}", id, type);
				if (limitsMoved) {
					AccessChangeVersion.markChanged();
				}
			}
		} catch (Exception e) {
			classLogger.error("Unable to give the account {} kept with no login type the login type {}", id, type, e);
		}
	}

	/**
	 * Records the first sign in of a login whose account awaits it: the account no
	 * longer awaits it, its FIRSTLOGIN is now, and a
	 * {@link AuditEventType#USER_FIRST_LOGIN} event names who made the account,
	 * when someone made it for the person. Nothing changes for an account that was
	 * signed in to before. A failure is logged and the sign in goes on.
	 *
	 * @param login the person's access token
	 */
	private static void recordFirstLogin(AccessToken login) {
		String id = login.getId();
		String type = login.getProvider().toString();
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		java.sql.Timestamp timestamp = Utility.getCurrentSqlTimestampUTC();
		try {
			int recorded = QueryExecutionUtility.executeUpdate(securityDb, RECORD_FIRST_LOGIN, ps -> {
				int parameterIndex = 1;
				ps.setBoolean(parameterIndex++, false);
				ps.setTimestamp(parameterIndex++, timestamp);
				ps.setString(parameterIndex++, id);
				ps.setString(parameterIndex++, type);
				ps.setBoolean(parameterIndex++, true);
			});
			if (recorded == 0) {
				return;
			}
			String[] createdBy = QueryExecutionUtility.queryOne(securityDb, FIND_CREATED_BY, ps -> {
				ps.setString(1, id);
				ps.setString(2, type);
			}, rs -> new String[] { rs.getString(1), rs.getString(2) });
			Map<String, Object> details = new HashMap<>();
			details.put("provider", type);
			if (createdBy != null && !ValueUtils.isBlank(createdBy[0])) {
				details.put("createdBy", createdBy[0]);
				details.put("createdByType", createdBy[1]);
			}
			String name = ValueUtils.trimToNull(login.getName());
			UserAuditTrailUtils.recordEvent(new UserAuditTrailUtils.AuditEvent()
					.eventType(AuditEventType.USER_FIRST_LOGIN).actor(id, type, name).subject(id, type, name)
					.target(AuditTargetType.USER, id, name).details(details));
		} catch (Exception e) {
			classLogger.error("Unable to record the first sign in of user {} with login type {}", id, type, e);
		}
	}

	/**
	 * Marks every account whether it awaits its first sign in, at startup, in one
	 * transaction. An account with no value awaits it when it was never signed in
	 * to, when its last sign in is the time it was made, which a directory add
	 * sets, or when it still has the {@code ADMIN_ADDED_USER} placeholder as its
	 * name or username and is not a native login; every other account was signed in
	 * to. The placeholder is then cleared, so those accounts show no name or
	 * username until their first sign in fills them. Accounts that have a value are
	 * left as they are, so later startups change nothing.
	 *
	 * @param securityDb the security database
	 */
	static void fillAwaitingFirstLogin(IRDBMSEngine securityDb) {
		try {
			int[] counts = QueryExecutionUtility.write(securityDb, connection -> {
				int awaiting = QueryExecutionUtility.executeUpdate(connection, MARK_AWAITING_FIRST_LOGIN, ps -> {
					int parameterIndex = 1;
					ps.setBoolean(parameterIndex++, true);
					ps.setString(parameterIndex++, ADMIN_ADDED_USER);
					ps.setString(parameterIndex++, ADMIN_ADDED_USER);
					ps.setString(parameterIndex++, AuthProvider.NATIVE.getLabel());
				});
				int signedIn = QueryExecutionUtility.executeUpdate(connection, MARK_SIGNED_IN,
						ps -> ps.setBoolean(1, false));
				QueryExecutionUtility.executeUpdate(connection, CLEAR_PLACEHOLDER_NAME,
						ps -> ps.setString(1, ADMIN_ADDED_USER));
				QueryExecutionUtility.executeUpdate(connection, CLEAR_PLACEHOLDER_USERNAME,
						ps -> ps.setString(1, ADMIN_ADDED_USER));
				return new int[] { awaiting, signedIn };
			});
			if (counts[0] > 0 || counts[1] > 0) {
				classLogger.info("Marked {} accounts awaiting their first sign in and {} accounts signed in to",
						counts[0], counts[1]);
			}
		} catch (Exception e) {
			classLogger.error("Unable to mark which accounts await their first sign in", e);
		}
	}

	/**
	 * Saves the name, username and email a login provider sent for a person to
	 * their account. A blank value leaves the one the account has, and the email is
	 * saved in lower case.
	 *
	 * @param existingToken the login's token, with the person's id, login type and
	 *                      details
	 * @return true when the account was updated, false when every value is blank or
	 *         the update fails
	 * @throws IllegalArgumentException declared for callers; a database error is
	 *                                  logged and returns false
	 */
	public static boolean updateOAuthUser(AccessToken existingToken) throws IllegalArgumentException {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		// A blank value is read as null, for which UPDATE_OAUTH_USER keeps the one the
		// account has
		String name = ValueUtils.trimToNull(existingToken.getName());
		String username = ValueUtils.trimToNull(existingToken.getUsername());
		String email = ValueUtils.trimToNull(existingToken.getEmail());
		// nothing here to update...
		if (name == null && username == null && email == null) {
			return false;
		}
		String lowerCaseEmail = email == null ? null : email.toLowerCase();

		AbstractSqlQueryUtil queryUtil = securityDb.getQueryUtil();
		try {
			QueryExecutionUtility.executeUpdate(securityDb, UPDATE_OAUTH_USER, ps -> {
				int parameterIndex = 1;
				// SET
				queryUtil.setNullableString(ps, parameterIndex++, name);
				queryUtil.setNullableString(ps, parameterIndex++, username);
				queryUtil.setNullableString(ps, parameterIndex++, lowerCaseEmail);
				// WHERE
				ps.setString(parameterIndex++, existingToken.getId());
				ps.setString(parameterIndex++, existingToken.getProvider().toString());
			});
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Unable to update OAuth user profile information.", e);
			return false;
		}

		return true;
	}

	/**
	 * Locks or unlocks a user's account. A database error is logged and not thrown.
	 *
	 * @param isLocked true to lock the account, false to unlock it
	 * @param userId   the user's id
	 * @param type     the user's login type
	 */
	static void lockUserAccount(boolean isLocked, String userId, AuthProvider type) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		String updateQuery = "UPDATE SMSS_USER SET LOCKED=? WHERE ID=? AND TYPE=?";
		try {
			AuthProvider boundType = type;
			QueryExecutionUtility.executeUpdate(securityDb, updateQuery, ps -> {
				int parameterIndex = 1;
				ps.setBoolean(parameterIndex++, isLocked);
				ps.setString(parameterIndex++, userId);
				ps.setString(parameterIndex++, boundType.toString());
			});
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Unable to update the user lock status.", e);
		}
	}

	/**
	 * Records that a user signed in now, as the last login on their account. A
	 * database error is logged and not thrown.
	 *
	 * @param userId the user's id
	 * @param type   the user's login type
	 */
	static void updateUserLastLogin(String userId, AuthProvider type) {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		// update the user last login
		java.sql.Timestamp timestamp = Utility.getCurrentSqlTimestampUTC();
		String updateQuery = "UPDATE SMSS_USER SET LASTLOGIN=? WHERE ID=? AND TYPE=?";
		try {
			AuthProvider boundType = type;
			QueryExecutionUtility.executeUpdate(securityDb, updateQuery, ps -> {
				int parameterIndex = 1;
				ps.setTimestamp(parameterIndex++, timestamp);
				ps.setString(parameterIndex++, userId);
				ps.setString(parameterIndex++, boundType.toString());
			});
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Unable to update the user last-login timestamp.", e);
		}
	}

	/**
	 * Adds a new user to the database, with their all-models default, in one
	 * transaction. Does not create any relations, simply the node. The account
	 * awaits the person's first sign in, which may claim it under another id (see
	 * {@link #addOAuthUser(AccessToken, User)}), and the default is kept then.
	 *
	 * @param addedBy         the admin adding the person, recorded as the account's
	 *                        creator
	 * @param id              the person's user id, which is also the username of a
	 *                        native user
	 * @param name            the person's name, or null to take it from their login
	 *                        provider when they first sign in
	 * @param email           the person's email, saved in lower case, or null for
	 *                        none
	 * @param password        the initial password, which a native user signs in
	 *                        with; other login types sign in with their provider
	 *                        and keep no password
	 * @param type            the login type, such as {@code NATIVE}
	 * @param phone           the person's phone number, or null for none
	 * @param phoneextension  the extension of the phone number, or null for none
	 * @param countrycode     the country code of the phone number, or null for none
	 * @param admin           whether the person is an admin
	 * @param publisher       whether the person is a publisher
	 * @param exporter        whether the person is an exporter
	 * @param modelUsageLimit the person's model usage limit across all models, or
	 *                        null for no limit defined
	 * @return true when the person is added, false when an account has their id and
	 *         login type already
	 * @throws IllegalArgumentException when the login type is missing, a native
	 *                                  user has no password, the limit is not
	 *                                  valid, or the person cannot be saved
	 */
	public static boolean registerUser(User addedBy, String id, String name, String email, String password, String type,
			String phone, String phoneextension, String countrycode, boolean admin, boolean publisher, boolean exporter,
			ModelUsageLimit modelUsageLimit) throws IllegalArgumentException {
		if (ValueUtils.isBlank(type)) {
			throw new IllegalArgumentException("A new user needs the login type they sign in with");
		}
		if (AuthProvider.NATIVE.getLabel().equalsIgnoreCase(type) && ValueUtils.isBlank(password)) {
			throw new IllegalArgumentException("A new native user needs an initial password");
		}
		Pair<String, String> creator = addedBy == null ? null : User.getPrimaryUserIdAndTypePair(addedBy);
		return addAccount(creator, id, name, email, password, type, phone, phoneextension, countrycode, admin,
				publisher, exporter, modelUsageLimit);
	}

	/**
	 * Adds the first admin of a new instance under the id alone, as an admin,
	 * publisher and exporter. This is the only account kept with no login type: it
	 * is this person under any login type, and their first sign in gives it the
	 * type of that login.
	 *
	 * @param id the first admin's user id
	 * @return true when the account is added, false when an account has the id
	 *         already
	 * @throws IllegalArgumentException when the account cannot be saved
	 */
	public static boolean registerInitialAdmin(String id) {
		return addAccount(null, id, null, null, null, null, null, null, null, true, true, true, null);
	}

	/**
	 * Adds an account that awaits its first sign in, with its all-models default,
	 * in one transaction. The default is kept when the person signs in for the
	 * first time.
	 *
	 * @param creator         the id and login type of the person making the
	 *                        account, or null for the first admin's
	 * @param id              the person's user id, which is also the username of a
	 *                        native user
	 * @param name            the person's name, or null to take it from their login
	 *                        provider when they first sign in
	 * @param email           the person's email, saved in lower case, or null for
	 *                        none
	 * @param password        the initial password, saved only for a native user, or
	 *                        null for none
	 * @param type            the login type, such as {@code NATIVE}; null keeps the
	 *                        account with no login type, as this person under any
	 *                        login type
	 * @param phone           the person's phone number, or null for none
	 * @param phoneextension  the extension of the phone number, or null for none
	 * @param countrycode     the country code of the phone number, or null for none
	 * @param admin           whether the person is an admin
	 * @param publisher       whether the person is a publisher
	 * @param exporter        whether the person is an exporter
	 * @param modelUsageLimit the person's model usage limit across all models, or
	 *                        null for no limit defined
	 * @return true when the person is added, false when an account has their id and
	 *         login type already
	 * @throws IllegalArgumentException when the limit is not valid, or the account
	 *                                  cannot be saved
	 */
	private static boolean addAccount(Pair<String, String> creator, String id, String name, String email,
			String password, String type, String phone, String phoneextension, String countrycode, boolean admin,
			boolean publisher, boolean exporter, ModelUsageLimit modelUsageLimit) throws IllegalArgumentException {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		boolean isExistingUser = SecurityQueryUtils.loginExists(id, type);
		if (isExistingUser) {
			return false;
		}

		// also add the max user limit check
		String userLimitStr = Utility.getDIHelperProperty(Constants.MAX_USER_LIMIT);
		if (userLimitStr != null && !userLimitStr.trim().isEmpty()) {
			try {
				int userLimit = Integer.parseInt(userLimitStr);
				int currentUserCount = SecurityQueryUtils.getApplicationUserCount();

				// A limit of 0 or less sets no limit
				if (userLimit > 0 && currentUserCount + 1 > userLimit) {
					throw new SemossPixelException("User limit exceeded the max value of " + userLimit);
				}
			} catch (NumberFormatException e) {
				classLogger.error("The user limit {} is not a whole number, so no limit is applied",
						Utility.cleanLogString(userLimitStr), e);
			}
		}

		String userName = null;
		String salt = null;
		String hashedPassword = null;
		// A native user's username is their id, and a password given is hashed
		// with a new salt. Other users get their username, and a name when none is
		// given, from their provider when they first sign in
		if (AuthProvider.NATIVE.getLabel().equalsIgnoreCase(type)) {
			userName = id;
			if (password != null && !password.isEmpty()) {
				salt = AbstractSecurityUtils.generateSalt();
				hashedPassword = (AbstractSecurityUtils.hash(password, salt));
			}
		}
		if (email == null) {
			email = "";
		}
		if (hashedPassword == null) {
			hashedPassword = "";
		}
		if (salt == null) {
			salt = "";
		}
		if (type == null) {
			type = "";
		}
		if (phone == null) {
			phone = "";
		}
		if (phoneextension == null) {
			phoneextension = "";
		}
		if (countrycode == null) {
			countrycode = "";
		}
		ModelUsageLimitKey allModelsKey = ModelUsageLimitKey.allModels(id, type);
		ModelUsageLimit allModelsDefault = SecurityModelUsageLimitUtils.requireValid(modelUsageLimit, allModelsKey,
				true);

		java.sql.Timestamp timestamp = Utility.getCurrentSqlTimestampUTC();
		AbstractSqlQueryUtil queryUtil = securityDb.getQueryUtil();

		try {
			String boundUserName = userName;
			String boundName = name;
			String boundEmail = email;
			String boundHashedPassword = hashedPassword;
			String boundSalt = salt;
			String boundType = type;
			String boundPhone = phone;
			String boundPhoneextension = phoneextension;
			String boundCountrycode = countrycode;
			QueryExecutionUtility.write(securityDb, connection -> {
				QueryExecutionUtility.executeUpdate(connection, INSERT_ACCOUNT, ps -> {
					int parameterIndex = 1;
					ps.setString(parameterIndex++, id);
					queryUtil.setNullableString(ps, parameterIndex++, boundUserName);
					queryUtil.setNullableString(ps, parameterIndex++, boundName);
					ps.setString(parameterIndex++, boundEmail.toLowerCase());
					ps.setString(parameterIndex++, boundHashedPassword);
					ps.setString(parameterIndex++, boundSalt);
					ps.setString(parameterIndex++, boundType);
					ps.setString(parameterIndex++, boundPhone);
					ps.setString(parameterIndex++, boundPhoneextension);
					ps.setString(parameterIndex++, boundCountrycode);
					ps.setBoolean(parameterIndex++, admin);
					ps.setBoolean(parameterIndex++, publisher);
					ps.setBoolean(parameterIndex++, exporter);
					ps.setTimestamp(parameterIndex++, timestamp);
					queryUtil.setNullableString(ps, parameterIndex++, creator == null ? null : creator.getValue0());
					queryUtil.setNullableString(ps, parameterIndex++, creator == null ? null : creator.getValue1());
					ps.setBoolean(parameterIndex++, true);
				});
				if (allModelsDefault != null) {
					SecurityModelUsageLimitUtils.setLimit(connection, allModelsKey, allModelsDefault, null);
				}
				return null;
			});
			// Once the insert has committed, mark the limits changed and record the
			// admin's change
			if (allModelsDefault != null) {
				AccessChangeVersion.markChanged();
				ModelUsageLimitAudit.recordAdminChange(null, allModelsKey, null, allModelsDefault);
			}
			Map<String, Object> created = new HashMap<>();
			created.put("name", name);
			created.put("email", email);
			created.put("admin", admin);
			created.put("publisher", publisher);
			created.put("exporter", exporter);
			UserAuditTrailUtils.recordEvent(new UserAuditTrailUtils.AuditEvent().eventType(AuditEventType.USER_CREATE)
					.severity(admin ? AuditSeverity.CRITICAL : null).subject(id, type, name)
					.target(AuditTargetType.USER, id, name).newValue(created));
		} catch (RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to add the account of {}", Utility.cleanLogString(id), e);
			throw new IllegalArgumentException("An error occurred adding the user", e);
		}
		return true;
	}

}
