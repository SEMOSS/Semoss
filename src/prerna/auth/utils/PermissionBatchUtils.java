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
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.javatuples.Pair;

import com.google.gson.Gson;
import com.google.gson.JsonParseException;

import prerna.auth.AccessPermissionEnum;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.auth.access.DelegatedPermissionQuery;
import prerna.auth.access.EngineGrantee;
import prerna.auth.access.ModelUsageLimit;
import prerna.auth.access.ModelUsageLimitKey;
import prerna.auth.access.ModelUsageLimitRule;
import prerna.auth.access.PermissionBatch;
import prerna.auth.access.PermissionBatchException;
import prerna.auth.access.PermissionChange;
import prerna.auth.access.PermissionErrorRules;
import prerna.auth.access.PermissionGrant;
import prerna.auth.access.PermissionProblem;
import prerna.auth.access.PermissionSubject;
import prerna.auth.access.PermissionTargetResource;
import prerna.auth.utils.CatalogAdminSettings.Operation;
import prerna.date.SemossDate;
import prerna.engine.api.IEngine;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.api.IRawSelectWrapper;
import prerna.engine.impl.model.usage.ModelUsageCost;
import prerna.io.connector.ms.MicrosoftGraphUserLookup;
import prerna.notifications.NotificationDbUtils;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.filters.SimpleQueryFilter;
import prerna.query.querystruct.selectors.QueryColumnSelector;
import prerna.rdf.engine.wrappers.WrapperManager;
import prerna.util.NotificationConstants;
import prerna.util.QueryExecutionUtility;
import prerna.util.SystemEngineRegistry;
import prerna.util.Utility;
import prerna.util.ValueUtils;
import prerna.util.gson.GsonUtility;

/**
 * Validates and saves permission batches: changes to who can use a project, an
 * engine or an insight, or to who is in or manages a custom group. Every
 * permission change goes through here, and nothing outside this package can
 * call it: Bulk Access Management through
 * {@link SecurityAccessPermissionBatchUtils}, and the single and bulk
 * permission methods, such as {@code SecurityProjectUtils.addProjectUser},
 * through
 * {@link #saveChanges(User, PermissionTargetResource, List, PermissionBatchOptions, PermissionErrorRules)}.
 *
 * <p>
 * A save goes through these steps:
 * </p>
 * <ol>
 * <li>{@code validateBatch} validates each {@link PermissionBatch}: this is
 * where it is decided what can be saved. It makes a
 * {@link PermissionBatchValidation} with a {@link PermissionChangeValidation}
 * for each change, reads the user's {@link PermissionAllowedChanges} on the
 * target once, reads each change, and validates it against the permissions and
 * the current rows. A change, or the whole batch, that cannot be made is
 * blocked with a reason.</li>
 * <li>{@link #save} stops with a {@link PermissionBatchException} holding every
 * {@link PermissionProblem} when anything is blocked, so nothing is saved.
 * {@link #saveChanges} turns those problems into the method's own exception
 * with its {@link PermissionErrorRules}.</li>
 * <li>People picked from the Microsoft directory get an account, and the
 * batches are validated again.</li>
 * <li>{@code writeChange} writes every change of every batch in one
 * transaction, from the values its validation holds.</li>
 * <li>Notifications go out after the save.</li>
 * </ol>
 *
 * <p>
 * Every change follows the same rules: editors change people's access, only
 * owners give or change Author access, only owners change which groups have
 * access, and only a group's managers change its members and its managers.
 * These are the user's own permissions, even when the user is an admin. Admin
 * mode, where every change the batch's shape and the current rows allow is
 * allowed, is on only in {@link PermissionBatchOptions}, which only callers
 * that hold the admin utilities set.
 * </p>
 *
 * <p>
 * A change sets the whole access: its level, its end date, and on a model its
 * usage limit. Leaving the level out is refused, and leaving the end date or
 * the limit out clears it, unless the options keep the level
 * ({@link PermissionBatchOptions#keepingLevels()}), the end date
 * ({@link PermissionBatchOptions#keepingEndDates()}) or the limit
 * ({@link PermissionBatchOptions#keepingModelLimits()}). The limits of people's
 * and teams' grants, and of a model's public use and total, are written through
 * {@link SecurityModelUsageLimitUtils} in the batch's own transaction, so a
 * grant and its limit are saved together or not at all, and removing a grant
 * removes its limit.
 * </p>
 *
 * <p>
 * Access that has ended is no access, though its row stays in the table until
 * {@link ExpiredAccessRemoval} removes it. This is the same for a person, a
 * team, an app, an engine and a team's member: they can be given access again,
 * which replaces the row, and a change that keeps the end date is refused. A
 * change that gives an end date, or a blank one, brings the access back, and a
 * removal takes the row away.
 * </p>
 *
 * <p>
 * Only a model's owners, and admin mode, set usage limits: a person's Direct
 * Limit, a team's limit, the Public Use Limit and the Model Total. Editors add
 * people with no limit and move them between Read-Only and Editor with the
 * limit kept as it is ({@link #validateGrantUsageLimit}).
 * </p>
 */
final class PermissionBatchUtils extends AbstractSecurityUtils {

	private static final Logger classLogger = LogManager.getLogger(PermissionBatchUtils.class);

	// a person's grant is written for one login: the statements that change or
	// remove it end with the login's condition, loginCondition, which
	// bindLogin binds after the target. A change to a grant or a membership is put
	// together from its UPDATE, which names who makes the change, then SET_LEVEL
	// and SET_END_DATE for what it does not keep (changedColumns), and the
	// condition on its row
	private static final String SET_LEVEL = ", PERMISSION=?";
	private static final String SET_END_DATE = ", ENDDATE=?";
	private static final String INSERT_PROJECT_USER = "INSERT INTO PROJECTPERMISSION (USERID, TYPE, PROJECTID, "
			+ "PERMISSION, PERMISSIONGRANTEDBY, PERMISSIONGRANTEDBYTYPE, DATEADDED, ENDDATE) VALUES (?,?,?,?,?,?,?,?)";
	private static final String UPDATE_PROJECT_USER = "UPDATE PROJECTPERMISSION SET PERMISSIONGRANTEDBY=?, "
			+ "PERMISSIONGRANTEDBYTYPE=?, DATEADDED=?";
	private static final String WHERE_PROJECT = " WHERE PROJECTID=? AND ";
	private static final String DELETE_PROJECT_USER = "DELETE FROM PROJECTPERMISSION WHERE PROJECTID=? AND ";
	private static final String DELETE_PROJECT_USER_INSIGHTS = "DELETE FROM USERINSIGHTPERMISSION WHERE PROJECTID=? "
			+ "AND ";

	private static final String INSERT_ENGINE_USER = "INSERT INTO ENGINEPERMISSION (USERID, TYPE, ENGINEID, PERMISSION, "
			+ "PERMISSIONGRANTEDBY, PERMISSIONGRANTEDBYTYPE, DATEADDED, ENDDATE) VALUES (?,?,?,?,?,?,?,?)";
	private static final String UPDATE_ENGINE_USER = "UPDATE ENGINEPERMISSION SET PERMISSIONGRANTEDBY=?, "
			+ "PERMISSIONGRANTEDBYTYPE=?, DATEADDED=?";
	private static final String WHERE_ENGINE = " WHERE ENGINEID=? AND ";
	private static final String DELETE_ENGINE_USER = "DELETE FROM ENGINEPERMISSION WHERE ENGINEID=? AND ";

	private static final String INSERT_INSIGHT_USER = "INSERT INTO USERINSIGHTPERMISSION (USERID, TYPE, PROJECTID, "
			+ "INSIGHTID, PERMISSION, PERMISSIONGRANTEDBY, PERMISSIONGRANTEDBYTYPE, DATEADDED, ENDDATE) "
			+ "VALUES (?,?,?,?,?,?,?,?,?)";
	private static final String UPDATE_INSIGHT_USER = "UPDATE USERINSIGHTPERMISSION SET PERMISSIONGRANTEDBY=?, "
			+ "PERMISSIONGRANTEDBYTYPE=?, DATEADDED=?";
	private static final String WHERE_INSIGHT = " WHERE PROJECTID=? AND INSIGHTID=? AND ";
	private static final String DELETE_INSIGHT_USER = "DELETE FROM USERINSIGHTPERMISSION WHERE PROJECTID=? "
			+ "AND INSIGHTID=? AND ";
	/** Text a change for a person gets when their id has logins of several types */
	static final String SEVERAL_LOGIN_TYPES = "This user id belongs to more than one login type. Send the type.";

	// a statement on access requests reads or marks only the target's own, so a
	// request of another project, engine or insight is left as it is
	private static final String PROJECT_REQUEST_TARGET = " AND PROJECTID = ?";
	private static final String ENGINE_REQUEST_TARGET = " AND ENGINEID = ?";
	private static final String INSIGHT_REQUEST_TARGET = " AND PROJECTID = ? AND INSIGHTID = ?";
	private static final String APPROVE_REQUEST_COLUMNS = " SET PERMISSION = ?, APPROVER_USERID = ?, APPROVER_TYPE = ?, "
			+ "APPROVER_DECISION = ?, APPROVER_TIMESTAMP = ? WHERE ID = ?";
	private static final String APPROVE_PROJECT_REQUEST = "UPDATE PROJECTACCESSREQUEST" + APPROVE_REQUEST_COLUMNS
			+ PROJECT_REQUEST_TARGET;
	private static final String APPROVE_ENGINE_REQUEST = "UPDATE ENGINEACCESSREQUEST" + APPROVE_REQUEST_COLUMNS
			+ ENGINE_REQUEST_TARGET;
	private static final String APPROVE_INSIGHT_REQUEST = "UPDATE INSIGHTACCESSREQUEST" + APPROVE_REQUEST_COLUMNS
			+ INSIGHT_REQUEST_TARGET;
	private static final String DENY_REQUEST_COLUMNS = " SET APPROVER_USERID = ?, APPROVER_TYPE = ?, "
			+ "APPROVER_DECISION = ?, APPROVER_TIMESTAMP = ? WHERE ID = ?";
	private static final String DENY_PROJECT_REQUEST = "UPDATE PROJECTACCESSREQUEST" + DENY_REQUEST_COLUMNS
			+ PROJECT_REQUEST_TARGET;
	private static final String DENY_ENGINE_REQUEST = "UPDATE ENGINEACCESSREQUEST" + DENY_REQUEST_COLUMNS
			+ ENGINE_REQUEST_TARGET;
	private static final String DENY_INSIGHT_REQUEST = "UPDATE INSIGHTACCESSREQUEST" + DENY_REQUEST_COLUMNS
			+ INSIGHT_REQUEST_TARGET;
	private static final String REQUESTER_COLUMNS = "SELECT ID, REQUEST_USERID, REQUEST_TYPE, PERMISSION FROM ";
	private static final String PROJECT_REQUESTER = REQUESTER_COLUMNS + "PROJECTACCESSREQUEST WHERE ID = ?"
			+ PROJECT_REQUEST_TARGET;
	private static final String ENGINE_REQUESTER = REQUESTER_COLUMNS + "ENGINEACCESSREQUEST WHERE ID = ?"
			+ ENGINE_REQUEST_TARGET;
	private static final String INSIGHT_REQUESTER = REQUESTER_COLUMNS + "INSIGHTACCESSREQUEST WHERE ID = ?"
			+ INSIGHT_REQUEST_TARGET;

	private static final String INSERT_PROJECT_GROUP = "INSERT INTO GROUPPROJECTPERMISSION (ID, TYPE, PROJECTID, "
			+ "PERMISSION, DATEADDED, ENDDATE, PERMISSIONGRANTEDBY, PERMISSIONGRANTEDBYTYPE) VALUES (?,?,?,?,?,?,?,?)";
	private static final String UPDATE_PROJECT_GROUP = "UPDATE GROUPPROJECTPERMISSION SET PERMISSIONGRANTEDBY=?, "
			+ "PERMISSIONGRANTEDBYTYPE=?, DATEADDED=?";
	private static final String WHERE_PROJECT_GROUP = " WHERE ID=? AND TYPE=? AND PROJECTID=?";
	private static final String DELETE_PROJECT_GROUP = "DELETE FROM GROUPPROJECTPERMISSION WHERE ID=? AND TYPE=? "
			+ "AND PROJECTID=?";

	private static final String INSERT_ENGINE_GROUP = "INSERT INTO GROUPENGINEPERMISSION (ID, TYPE, ENGINEID, "
			+ "PERMISSION, DATEADDED, ENDDATE, PERMISSIONGRANTEDBY, PERMISSIONGRANTEDBYTYPE) VALUES (?,?,?,?,?,?,?,?)";
	/**
	 * A team's grant on an engine keeps the date it was first given, which orders
	 * the teams a person's model calls are billed to; a grant with no date gets the
	 * date of the change
	 */
	private static final String UPDATE_ENGINE_GROUP = "UPDATE GROUPENGINEPERMISSION SET PERMISSIONGRANTEDBY=?, "
			+ "PERMISSIONGRANTEDBYTYPE=?, DATEADDED=COALESCE(DATEADDED, ?)";
	private static final String WHERE_ENGINE_GROUP = " WHERE ID=? AND TYPE=? AND ENGINEID=?";
	private static final String DELETE_ENGINE_GROUP = "DELETE FROM GROUPENGINEPERMISSION WHERE ID=? AND TYPE=? "
			+ "AND ENGINEID=?";

	private static final String INSERT_ENGINE_GRANTEE = "INSERT INTO ENGINE2ENGINEPERMISSION (ENGINEID, ENGINETYPE, "
			+ "GRANTEEENGINEID, GRANTEEENGINETYPE, PERMISSION, DATEADDED, ENDDATE, PERMISSIONGRANTEDBY, "
			+ "PERMISSIONGRANTEDBYTYPE) VALUES (?,?,?,?,?,?,?,?,?)";
	private static final String SELECT_ENGINE_TYPE = "SELECT ENGINETYPE FROM ENGINE WHERE ENGINEID=?";
	private static final String UPDATE_ENGINE_GRANTEE = "UPDATE ENGINE2ENGINEPERMISSION SET PERMISSIONGRANTEDBY=?, "
			+ "PERMISSIONGRANTEDBYTYPE=?";
	private static final String WHERE_ENGINE_GRANTEE = " WHERE ENGINEID=? AND GRANTEEENGINEID=? "
			+ "AND GRANTEEENGINETYPE=?";
	private static final String DELETE_ENGINE_GRANTEE = "DELETE FROM ENGINE2ENGINEPERMISSION";

	private static final String INSERT_INSIGHT_GROUP = "INSERT INTO GROUPINSIGHTPERMISSION (ID, TYPE, PROJECTID, "
			+ "INSIGHTID, PERMISSION, DATEADDED, ENDDATE, PERMISSIONGRANTEDBY, PERMISSIONGRANTEDBYTYPE) "
			+ "VALUES (?,?,?,?,?,?,?,?,?)";
	private static final String UPDATE_INSIGHT_GROUP = "UPDATE GROUPINSIGHTPERMISSION SET PERMISSIONGRANTEDBY=?, "
			+ "PERMISSIONGRANTEDBYTYPE=?, DATEADDED=?";
	private static final String WHERE_INSIGHT_GROUP = " WHERE ID=? AND TYPE=? AND PROJECTID=? AND INSIGHTID=?";
	private static final String DELETE_INSIGHT_GROUP = "DELETE FROM GROUPINSIGHTPERMISSION WHERE ID=? AND TYPE=? "
			+ "AND PROJECTID=? AND INSIGHTID=?";

	private static final String INSERT_TEAM_MEMBER = "INSERT INTO CUSTOMGROUPASSIGNMENT (GROUPID, USERID, TYPE, "
			+ "DATEADDED, ENDDATE, PERMISSIONGRANTEDBY, PERMISSIONGRANTEDBYTYPE) VALUES (?,?,?,?,?,?,?)";
	/**
	 * A member keeps the date they were added; only when they leave the team
	 * changes
	 */
	private static final String UPDATE_TEAM_MEMBER = "UPDATE CUSTOMGROUPASSIGNMENT SET PERMISSIONGRANTEDBY=?, "
			+ "PERMISSIONGRANTEDBYTYPE=?";
	private static final String WHERE_TEAM_MEMBER = " WHERE GROUPID=? AND USERID=? AND TYPE=?";
	private static final String DELETE_TEAM_MEMBER = "DELETE FROM CUSTOMGROUPASSIGNMENT WHERE GROUPID=? AND USERID=? "
			+ "AND TYPE=?";
	private static final String SELECT_TEAM_MEMBER_END_DATES = "SELECT ENDDATE FROM CUSTOMGROUPASSIGNMENT"
			+ WHERE_TEAM_MEMBER;
	private static final String DELETE_TEAM_MANAGER = "DELETE FROM GROUPMANAGERS WHERE GROUPID=? AND USERID=? AND TYPE=?";

	/** The key of an end date in the rows of the bulk engine methods */
	private static final String END_DATE_KEY = "endDate";
	/** The key of a usage limit in the rows of the bulk engine methods */
	private static final String USAGE_LIMIT_KEY = "usageLimit";
	/** Every access level, by name, the highest first */
	private static final List<String> ALL_LEVELS = List.of(AccessPermissionEnum.OWNER.getLevelName(),
			AccessPermissionEnum.EDIT.getLevelName(), AccessPermissionEnum.READ_ONLY.getLevelName());
	/** Why someone who is not an owner of a model cannot set a usage limit on it */
	static final String OWNERS_SET_LIMITS = "Only owners can set usage limits";
	/** Why an engine cannot be given access to a project */
	static final String PROJECTS_GIVE_APPS_ONLY = "A project gives access to apps and agents only. "
			+ "Engines are given access to engines.";
	/**
	 * Why someone who is not an owner of a model cannot end or shorten the access
	 * of a person with a usage limit on it
	 */
	static final String OWNERS_END_LIMITED_ACCESS = "Only owners can end or shorten the access of someone "
			+ "with a usage limit";
	/**
	 * Why a public use limit or a total cannot be set on something that is not a
	 * model
	 */
	private static final String MODEL_LIMITS_ONLY_ON_MODELS = "Only a model has a public use limit and a total";

	private PermissionBatchUtils() {

	}

	/*
	 * Checking and saving batches
	 */

	/**
	 * Validates batches without saving anything.
	 *
	 * @param user    the user who would save them
	 * @param batches the changes, grouped by what they change
	 * @param options how the changes are checked and saved
	 * @return for each batch, its target and each change's index, whether it is
	 *         allowed, and why not when it is not
	 */
	static List<Map<String, Object>> validate(User user, List<PermissionBatch> batches,
			PermissionBatchOptions options) {
		requireBatches(batches);
		List<Map<String, Object>> results = new ArrayList<>();
		for (PermissionBatchValidation validation : validateBatches(user, batches, options)) {
			results.add(validation.toResult());
		}
		return results;
	}

	/**
	 * Checks and saves the access changes one of the single or bulk permission
	 * methods makes, such as {@code addProjectUser}. The options keep what the
	 * method does, such as who it notifies, and the errors keep the exceptions and
	 * messages it throws.
	 *
	 * @param user    the user making the changes
	 * @param batches the changes, grouped by what they change
	 * @param options how the changes are checked and saved
	 * @param errors  the exceptions the method throws for the problems found
	 * @return how many targets and changes were saved
	 * @throws IllegalAccessException when the errors say so, or when a person
	 *                                picked from the Microsoft directory cannot be
	 *                                looked up
	 */
	static Map<String, Object> saveChanges(User user, List<PermissionBatch> batches, PermissionBatchOptions options,
			PermissionErrorRules errors) throws IllegalAccessException {
		try {
			return save(user, batches, options);
		} catch (PermissionBatchException e) {
			throw exceptionFor(errors, e.getProblems(), e);
		} catch (IllegalAccessException | RuntimeException e) {
			throw e;
		} catch (Exception e) {
			classLogger.error("Could not save the access changes", e);
			PermissionProblem problem = new PermissionProblem(PermissionProblem.ErrorCode.WRITE_FAILED,
					"The access changes could not be saved", batches.get(0).getTarget(), null);
			throw exceptionFor(errors, List.of(problem), new IllegalArgumentException(problem.getMessage(), e));
		}
	}

	/**
	 * {@link #saveChanges(User, List, PermissionBatchOptions, PermissionErrorRules)}
	 * for one target.
	 *
	 * @param user    the user making the changes
	 * @param target  the project, engine, insight or team the changes are on
	 * @param changes the changes to the target
	 * @param options how the changes are checked and saved
	 * @param errors  the exceptions the method throws for the problems found
	 * @return how many targets and changes were saved
	 * @throws IllegalAccessException when the errors say so, or when a person
	 *                                picked from the Microsoft directory cannot be
	 *                                looked up
	 */
	static Map<String, Object> saveChanges(User user, PermissionTargetResource target, List<PermissionChange> changes,
			PermissionBatchOptions options, PermissionErrorRules errors) throws IllegalAccessException {
		return saveChanges(user, List.of(new PermissionBatch(target, changes)), options, errors);
	}

	/**
	 * {@link #saveChanges(User, List, PermissionBatchOptions, PermissionErrorRules)}
	 * for the methods that do not declare {@link IllegalAccessException}: it is
	 * thrown as an {@link IllegalArgumentException} with the same message.
	 *
	 * @param user    the user making the changes
	 * @param batches the changes, grouped by what they change
	 * @param options how the changes are checked and saved
	 * @param errors  the exceptions the method throws for the problems found
	 * @return how many targets and changes were saved
	 */
	static Map<String, Object> saveChangesNoCheckedException(User user, List<PermissionBatch> batches,
			PermissionBatchOptions options, PermissionErrorRules errors) {
		try {
			return saveChanges(user, batches, options, errors);
		} catch (IllegalAccessException e) {
			throw new IllegalArgumentException(e.getMessage(), e);
		}
	}

	/**
	 * {@link #saveChangesNoCheckedException(User, List, PermissionBatchOptions, PermissionErrorRules)}
	 * for one target.
	 *
	 * @param user    the user making the changes
	 * @param target  the project, engine, insight or team the changes are on
	 * @param changes the changes to the target
	 * @param options how the changes are checked and saved
	 * @param errors  the exceptions the method throws for the problems found
	 * @return how many targets and changes were saved
	 */
	static Map<String, Object> saveChangesNoCheckedException(User user, PermissionTargetResource target,
			List<PermissionChange> changes, PermissionBatchOptions options, PermissionErrorRules errors) {
		return saveChangesNoCheckedException(user, List.of(new PermissionBatch(target, changes)), options, errors);
	}

	/**
	 * Turns the problems a save found into the exception the method's errors give
	 * for them. An {@link IllegalAccessException} is returned for the caller to
	 * throw; an unchecked one is thrown here, and so is the fallback when the
	 * errors give neither.
	 *
	 * @param errors   the exceptions the method throws for the problems found
	 * @param problems the problems found
	 * @param fallback the batch's own exception, thrown when the errors give none
	 * @return the {@link IllegalAccessException} the errors give for the problems,
	 *         for the caller to throw; an unchecked one is thrown here
	 */
	private static IllegalAccessException exceptionFor(PermissionErrorRules errors, List<PermissionProblem> problems,
			RuntimeException fallback) {
		Exception exception = errors == null ? null : errors.toException(problems);
		if (exception instanceof IllegalAccessException illegalAccess) {
			return illegalAccess;
		}
		if (exception instanceof RuntimeException runtime) {
			throw runtime;
		}
		throw fallback;
	}

	/**
	 * Validates batches and saves every change of every batch in one transaction:
	 * either all of them are saved or none is. It runs six steps, each marked in
	 * the code:
	 * <ol>
	 * <li>Can every change be made ({@link #validateBatches})? If not, nothing is
	 * saved and every problem is reported.</li>
	 * <li>People picked from the Microsoft directory who have no account get
	 * one.</li>
	 * <li>If any did, the batches are checked again.</li>
	 * <li>Who the rows say gave the access, and when.</li>
	 * <li>Every change is saved in one transaction ({@link #writeChange}). When a
	 * unique key refuses a row, the batches are checked again
	 * ({@link #writeFailureToThrow}).</li>
	 * <li>People are notified, and the counts are returned.</li>
	 * </ol>
	 *
	 * @param user    the user making the changes
	 * @param batches the changes, grouped by what they change
	 * @param options how the changes are checked and saved
	 * @return how many targets and changes were saved
	 * @throws Exception                when the save fails, after rolling it back
	 * @throws PermissionBatchException when any change cannot be made, with every
	 *                                  problem, including one another save made
	 *                                  between the check and the save
	 * @throws IllegalAccessException   when a person picked from the Microsoft
	 *                                  directory cannot be looked up
	 */
	static Map<String, Object> save(User user, List<PermissionBatch> batches, PermissionBatchOptions options)
			throws Exception {
		// Step 1: can every change be made? Every batch is validated against the rows
		// as they are now. If any change is refused, nothing is saved, and the
		// caller gets every problem at once so they can fix them all.
		requireBatches(batches);
		List<PermissionBatchValidation> validations = validateBatches(user, batches, options);
		List<PermissionProblem> problems = new ArrayList<>();
		for (PermissionBatchValidation validation : validations) {
			problems.addAll(validation.problems());
		}
		if (!problems.isEmpty()) {
			throw new PermissionBatchException(describeProblems(problems), problems);
		}

		// Step 2: people picked from the Microsoft directory who have no account get
		// one, since a row can only name an account. This is the one change made
		// before the save, and only once step 1 allowed every change. The accounts
		// stay even if the save does not happen.
		boolean addedAccounts = false;
		for (PermissionBatchValidation validation : validations) {
			for (PermissionChangeValidation change : validation.getChanges()) {
				if (change.needsDirectoryAccount()) {
					MicrosoftGraphUserLookup.addMissingUser(user, change.getSubjectId());
					addedAccounts = true;
				}
			}
		}
		// Step 3: if any account was added, the batches are checked again, since step
		// 1 checked them before those accounts existed and someone else may have
		// changed the access meanwhile. A person who still has no account is
		// refused, so no row is saved for them.
		if (addedAccounts) {
			validations = validateBatches(user, batches, options);
			for (PermissionBatchValidation validation : validations) {
				problems.addAll(validation.problems());
				for (PermissionChangeValidation change : validation.getChanges()) {
					if (change.needsDirectoryAccount()) {
						problems.add(new PermissionProblem(PermissionProblem.ErrorCode.SUBJECT_MISSING,
								change.getChange().getSubject().describe() + " does not exist", validation.getTarget(),
								change.getIndex(), change.getSubjectId()));
					}
				}
			}
			if (!problems.isEmpty()) {
				throw new PermissionBatchException(describeProblems(problems), problems);
			}
		}
		// the validations of step 1, or of step 3 when it ran, in a variable the save
		// can use
		List<PermissionBatchValidation> toSave = validations;

		// Step 4: who the rows say gave the access, and when. That is the grantor the
		// options name, such as the admin approving a request, or else the user. An
		// admin method that only takes access away may have no user to name.
		Pair<String, String> grantor = options.getGrantor() != null ? options.getGrantor()
				: user == null ? new Pair<>(null, null) : User.getPrimaryUserIdAndTypePair(user);
		Timestamp now = Utility.getCurrentSqlTimestampUTC();

		// Step 5: save. Every change of every batch, and the access requests the
		// batches approve, are written in one transaction, so either all of them are
		// saved or none is. Only connection based helpers run inside, so nothing
		// commits on its own. A failure is thrown as writeFailureToThrow says.
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		try {
			QueryExecutionUtility.write(securityDb, conn -> {
				for (PermissionBatchValidation validation : toSave) {
					for (PermissionChangeValidation change : validation.getChanges()) {
						writeChange(conn, validation.getTarget(), change, grantor, now, options);
					}
				}
				if (options.getApprovedRequests() != null) {
					markApproved(conn, options.getApprovedTarget(), options.getApprovedRequests(), grantor, now);
				}
				return null;
			});
		} catch (Exception e) {
			throw writeFailureToThrow(user, batches, options, e);
		}
		// A grant or a team membership decides what a person can use and which usage
		// limit applies to them, so the access and limits cached on this server are
		// read again. This runs after the commit, not inside it, or another thread
		// could read the rows before the commit and cache them under the new version
		AccessChangeVersion.markChanged();

		PermissionBatchAudit.recordChanges(user, toSave, options);

		// Step 6: after the save, the people given access to a project or an engine,
		// or whose access to one changed, are notified as the options say, so nobody
		// hears of access that was not saved. Then the save is logged and its counts
		// returned.
		int changeCount = 0;
		for (PermissionBatchValidation validation : toSave) {
			changeCount += validation.getChanges().size();
			sendNotifications(user, validation, options);
		}
		classLogger.info("User {} applied a permission batch with {} changes to {} targets",
				User.getSingleLogginName(user), changeCount, toSave.size());
		Map<String, Object> result = new LinkedHashMap<>();
		result.put("targets", toSave.size());
		result.put("changes", changeCount);
		return result;
	}

	/**
	 * The exception a save throws when its write fails. A unique key that refuses a
	 * row means another save made the same change between this save's check and its
	 * write, such as two owners giving an app access to one engine at once. The
	 * batches are then checked again against the rows that save left, and the
	 * problems found, such as {@code ALREADY_HAS_ACCESS}, are thrown as a
	 * {@link PermissionBatchException}, as they would be had this save started
	 * after the other. Any other failure, or a check that finds no problem or fails
	 * itself, is returned as it is.
	 *
	 * @param user    the user making the changes
	 * @param batches the changes, grouped by what they change
	 * @param options how the changes are checked and saved
	 * @param failure the write's failure, after it was rolled back
	 * @return the problems the second check found, or the failure
	 */
	private static Exception writeFailureToThrow(User user, List<PermissionBatch> batches,
			PermissionBatchOptions options, Exception failure) {
		// Any failure but a unique key refusing a row is thrown as it is
		if (!QueryExecutionUtility.isDuplicateKey(failure)) {
			return failure;
		}
		// Another save wrote the same row first. validateBatches
		// checks the batches again against what that save left,
		// which says the problem in words the user can act on
		List<PermissionProblem> problems = new ArrayList<>();
		try {
			for (PermissionBatchValidation validation : validateBatches(user, batches, options)) {
				problems.addAll(validation.problems());
			}
		} catch (RuntimeException recheck) {
			// The second check failed itself, so the first failure is the one to show
			failure.addSuppressed(recheck);
			return failure;
		}
		// The second check finds nothing wrong, so the
		// failure is not explained by the other save
		if (problems.isEmpty()) {
			return failure;
		}
		classLogger.info("A unique key refused the permission batch of {}; another save made the same change first",
				User.getSingleLogginName(user));
		PermissionBatchException refused = new PermissionBatchException(describeProblems(problems), problems);
		refused.initCause(failure);
		return refused;
	}

	/**
	 * Joins the problems found into the message of the
	 * {@link PermissionBatchException} a save throws.
	 *
	 * @param problems the problems found
	 * @return the problems as one message: "Some changes cannot be made: " and the
	 *         first five, each with where it is
	 */
	private static String describeProblems(List<PermissionProblem> problems) {
		List<String> lines = new ArrayList<>();
		for (PermissionProblem problem : problems) {
			String where = problem.getTarget() == null ? "the batch" : problem.getTarget().describe();
			lines.add(where + ": " + problem.getMessage());
		}
		int shown = Math.min(lines.size(), 5);
		String more = lines.size() > shown ? " (and " + (lines.size() - shown) + " more)" : "";
		return "Some changes cannot be made: " + String.join("; ", lines.subList(0, shown)) + more;
	}

	/**
	 * Checks that there is at least one batch to validate or save, and that none of
	 * them is null.
	 *
	 * @param batches the changes, grouped by what they change
	 * @throws IllegalArgumentException when there are no batches, or one is empty
	 */
	static void requireBatches(List<PermissionBatch> batches) {
		if (batches == null || batches.isEmpty()) {
			throw new IllegalArgumentException("Must define at least one permission batch");
		}
		for (PermissionBatch batch : batches) {
			if (batch == null) {
				throw new IllegalArgumentException("A permission batch is empty");
			}
		}
	}

	/**
	 * Reads the access one row of the bulk engine methods gives: its level and,
	 * when the row has their keys, its end date and its usage limit.
	 *
	 * @param row a row of the bulk engine methods: {@code permission},
	 *            {@code endDate}, and on a model {@code usageLimit} (a map or JSON
	 *            text). An {@code endDate} key, null included, is the grant's end
	 *            date, a null read as blank for no end. A {@code usageLimit} key,
	 *            null included, is the grant's limit
	 *            ({@link PermissionGrant#withUsageLimit}). A row without a key does
	 *            not give that part, so an add gives none and a change keeps the
	 *            current one, with {@link PermissionBatchOptions#keepingEndDates()}
	 *            for the end date and
	 *            {@link PermissionBatchOptions#keepingModelLimits()} for the limit.
	 * @return the access the row gives
	 * @throws IllegalArgumentException when {@code usageLimit} is not a limit
	 */
	static PermissionGrant engineGrant(Map<String, ?> row) {
		// the key, not its value, says whether the end date or the limit is given: a
		// key with null removes the one an edited person has, while a row without the
		// key gives none
		String endDate = row.containsKey(END_DATE_KEY) ? ValueUtils.toStringOrEmpty(row.get(END_DATE_KEY)) : null;
		PermissionGrant grant = new PermissionGrant(ValueUtils.toStringOrNull(row.get("permission")), endDate);
		if (row.containsKey(USAGE_LIMIT_KEY)) {
			grant.withUsageLimit(readUsageLimit(row.get(USAGE_LIMIT_KEY)));
		}
		return grant;
	}

	/**
	 * Reads a usage limit from any of the forms callers send it in.
	 *
	 * @param value a usage limit as a caller sends it: a {@link ModelUsageLimit}, a
	 *              map read from JSON, JSON text
	 *              ({@link SecurityModelUsageLimitUtils#readJson}), or null
	 * @return the limit, not yet normalized, or null for no limit defined
	 * @throws IllegalArgumentException when the value is not a limit
	 */
	static ModelUsageLimit readUsageLimit(Object value) {
		if (value == null) {
			return null;
		}
		if (value instanceof ModelUsageLimit limit) {
			return limit;
		}
		if (value instanceof String json) {
			return SecurityModelUsageLimitUtils.readJson(json);
		}
		if (value instanceof Map<?, ?> map) {
			Gson gson = GsonUtility.getDefaultGson();
			try {
				return gson.fromJson(gson.toJsonTree(map), ModelUsageLimit.class);
			} catch (JsonParseException e) {
				throw new IllegalArgumentException("The usage limit is not valid: " + e.getMessage());
			}
		}
		throw new IllegalArgumentException("The usage limit is not valid: send it as a JSON object");
	}

	/**
	 * Makes a change with the given action for each person in the rows, all with
	 * the same end date.
	 *
	 * @param action  whether to add, change or remove
	 * @param rows    the people, each with {@code userid}, {@code permission} and,
	 *                when known, {@code type}
	 * @param endDate when the access ends, the same for every row, as
	 *                {@link PermissionGrant#getEndDate()} reads it
	 * @return a change for each row
	 */
	static List<PermissionChange> peopleChanges(PermissionChange.Action action, List<? extends Map<String, ?>> rows,
			String endDate) {
		List<PermissionChange> changes = new ArrayList<>();
		for (Map<String, ?> row : rows) {
			PermissionSubject person = PermissionSubject.ofUser(ValueUtils.toStringOrNull(row.get("userid")),
					ValueUtils.toStringOrNull(row.get("type")));
			changes.add(new PermissionChange(action, person,
					new PermissionGrant(ValueUtils.toStringOrNull(row.get("permission")), endDate)));
		}
		return changes;
	}

	/**
	 * Makes a change with the given action for each person in the rows of the bulk
	 * engine methods, each with the access its own row gives.
	 *
	 * @param action whether to add, change or remove
	 * @param rows   the people on an engine, each with {@code userid} and the
	 *               access {@link #engineGrant(Map)} reads, and optionally
	 *               {@code type}
	 * @return a change for each row
	 */
	static List<PermissionChange> engineChanges(PermissionChange.Action action, List<? extends Map<String, ?>> rows) {
		List<PermissionChange> changes = new ArrayList<>();
		for (Map<String, ?> row : rows) {
			PermissionSubject person = PermissionSubject.ofUser(ValueUtils.toStringOrNull(row.get("userid")),
					ValueUtils.toStringOrNull(row.get("type")));
			changes.add(new PermissionChange(action, person, engineGrant(row)));
		}
		return changes;
	}

	/**
	 * The changes that approve access requests: each person gets the level they
	 * asked for, by a change when they have a grant already, ended or not, and an
	 * add when they do not. {@link PermissionBatchOptions#approving} marks the
	 * requests approved in the same save.
	 *
	 * <p>
	 * With no end date given, someone who has access keeps the one they have.
	 * Access that has ended is given again with no end, since keeping its end date
	 * would approve the request and give no access.
	 * </p>
	 *
	 * @param target   the project, engine or insight
	 * @param requests the requests, each with {@code userid}, the requester's login
	 *                 {@code type} and {@code permission}
	 * @param endDate  when the access ends, blank for never, or null to keep the
	 *                 end date of the people who have access and give the others
	 *                 access that never ends
	 * @return the changes
	 */
	static List<PermissionChange> approvalChanges(PermissionTargetResource target,
			List<? extends Map<String, ?>> requests, String endDate) {
		List<Pair<String, String>> logins = new ArrayList<>();
		for (Map<String, ?> request : requests) {
			logins.add(requesterOf(request));
		}
		Map<Pair<String, String>, StoredAccess> storedAccessByLogin = readStoredAccessByLogin(target, logins);
		List<PermissionChange> changes = new ArrayList<>();
		for (Map<String, ?> request : requests) {
			Pair<String, String> requester = requesterOf(request);
			// A login whose only rows have no level gets an add, which replaces them
			StoredAccess storedAccess = storedAccessByLogin.get(requester);
			boolean hasGrant = storedAccess != null && storedAccess.levelId() != null;
			// A grant that has ended is still here until ExpiredAccessRemoval removes it.
			// A blank end date takes its old one away, where null would keep it
			boolean hasEnded = hasGrant && !storedAccess.hasAccessNow();
			String grantEndDate = endDate == null && hasEnded ? "" : endDate;
			changes.add(new PermissionChange(hasGrant ? PermissionChange.Action.CHANGE : PermissionChange.Action.ADD,
					PermissionSubject.ofUser(requester.getValue0(), requester.getValue1()),
					new PermissionGrant(ValueUtils.toStringOrNull(request.get("permission")), grantEndDate)));
		}
		return changes;
	}

	/**
	 * Reads who made an access request, as its {@code userid} and login
	 * {@code type}.
	 *
	 * @param request the access request, as its columns by name
	 * @return the requester's id and login type; the type is null when the request
	 *         does not give one
	 */
	private static Pair<String, String> requesterOf(Map<String, ?> request) {
		return Pair.with(ValueUtils.toStringOrNull(request.get("userid")), ValueUtils.trimToNull(request.get("type")));
	}

	/**
	 * Marks access requests approved, each with the level it asked for. Only the
	 * target's own requests are marked; a request of another project, engine or
	 * insight is left as it is.
	 *
	 * @param conn     the connection of the save's transaction
	 * @param target   the project, engine, insight or team the changes are on
	 * @param requests the access requests approved, each with its id and the level
	 *                 it asked for
	 * @param approver who the rows say gave the access: an id and a login type
	 * @param now      when the change is made, in UTC
	 * @throws Exception when the requests cannot be updated, which rolls the whole
	 *                   save back
	 */
	private static void markApproved(Connection conn, PermissionTargetResource target,
			List<? extends Map<String, ?>> requests, Pair<String, String> approver, Timestamp now) throws Exception {
		String sql = requestStatement(target, APPROVE_PROJECT_REQUEST, APPROVE_ENGINE_REQUEST, APPROVE_INSIGHT_REQUEST);
		QueryExecutionUtility.executeBatch(conn, sql, requests, (ps, request) -> {
			int index = 1;
			ps.setInt(index++, AccessPermissionEnum
					.getLevelIdByNameOrReadOnly(ValueUtils.toStringOrNull(request.get("permission"))));
			ps.setString(index++, approver.getValue0());
			ps.setString(index++, approver.getValue1());
			ps.setString(index++, "APPROVED");
			ps.setTimestamp(index++, now);
			ps.setString(index++, ValueUtils.toStringOrNull(request.get("requestid")));
			bindRequestTarget(ps, index, target);
		});
	}

	/**
	 * Picks the statement on access requests for the target's type.
	 *
	 * @param target  the project, engine, insight or team the changes are on
	 * @param project the statement for a project's requests
	 * @param engine  the statement for an engine's requests
	 * @param insight the statement for an insight's requests
	 * @return the project's, the engine's or the insight's statement
	 */
	private static String requestStatement(PermissionTargetResource target, String project, String engine,
			String insight) {
		switch (target.getResourceType()) {
		case ENGINE:
			return engine;
		case INSIGHT:
			return insight;
		default:
			return project;
		}
	}

	/**
	 * Binds the target that keeps a statement on access requests to the target's
	 * own: the engine id, the project id, or the project id and the insight id.
	 *
	 * @param ps     the statement to bind the values to
	 * @param index  the first parameter the target binds
	 * @param target the project, engine, insight or team the changes are on
	 * @throws SQLException when a value cannot be bound or read
	 */
	private static void bindRequestTarget(PreparedStatement ps, int index, PermissionTargetResource target)
			throws SQLException {
		if (target.getResourceType() == PermissionTargetResource.TargetResourceType.INSIGHT) {
			ps.setString(index++, target.getProjectId());
		}
		ps.setString(index, target.getId());
	}

	/*
	 * Denying access requests
	 */

	/**
	 * Denies access requests to a project, an engine or an insight: each request is
	 * marked denied, by the user, and its requester is read back, in one
	 * transaction. Only the target's own requests are marked; a request of another
	 * project, engine or insight is left as it is and is not returned. Who can use
	 * the target does not change, so there is no batch to validate, but the user's
	 * permissions are read as they are for a batch
	 * ({@link #readPermissionAllowedChanges}): outside admin mode, only the
	 * target's owners can deny, by their current level, given to them directly or
	 * through a team. A user who is not an editor is blocked as
	 * {@code NO_PERMISSION}, and an editor who is not an owner as
	 * {@code OWNERS_ONLY}.
	 *
	 * <p>
	 * Nothing is sent from here: the caller tells the requesters after this
	 * returns, once the denials are committed, from the rows it returns.
	 * </p>
	 *
	 * @param user       the user denying; in admin mode, null for a method that
	 *                   names who denied them with
	 *                   {@link PermissionBatchOptions#grantedBy}
	 * @param target     the project, engine or insight
	 * @param requestIds the requests' ids
	 * @param options    {@link PermissionBatchOptions#userMode()} or
	 *                   {@link PermissionBatchOptions#adminMode()}
	 * @param errors     the exceptions the method throws for the problems found
	 * @return the requests denied, in the order of their ids, each with
	 *         {@code requestId}, the requester's {@code userId} and login
	 *         {@code type}, and the {@code permission} it asked for, as a level id
	 *         or null
	 * @throws IllegalAccessException when the errors say so
	 */
	static List<Map<String, Object>> denyRequests(User user, PermissionTargetResource target, List<String> requestIds,
			PermissionBatchOptions options, PermissionErrorRules errors) throws IllegalAccessException {
		String missingField = findMissingTargetField(target);
		if (missingField != null) {
			throw new IllegalArgumentException(missingField);
		}
		PermissionAllowedChanges allowed = readPermissionAllowedChanges(user, target, options.isAdminMode());
		PermissionProblem refused = null;
		if (!allowed.canChangePeople()) {
			refused = new PermissionProblem(allowed.getPeopleCode(), allowed.getPeopleReason(), target, null);
		} else if (!allowed.isOwner()) {
			refused = new PermissionProblem(PermissionProblem.ErrorCode.OWNERS_ONLY,
					"Only this " + nounFor(target) + "'s owners can deny access requests", target, null);
		}
		if (refused != null) {
			throw exceptionFor(errors, List.of(refused),
					new PermissionBatchException(refused.getMessage(), List.of(refused)));
		}

		Pair<String, String> denier = options.getGrantor() != null ? options.getGrantor()
				: User.getPrimaryUserIdAndTypePair(user);
		String deny = requestStatement(target, DENY_PROJECT_REQUEST, DENY_ENGINE_REQUEST, DENY_INSIGHT_REQUEST);
		String requester = requestStatement(target, PROJECT_REQUESTER, ENGINE_REQUESTER, INSIGHT_REQUESTER);
		Timestamp now = Utility.getCurrentSqlTimestampUTC();
		List<Map<String, Object>> denied;
		try {
			// the denials and the requesters the caller tells afterwards are one
			// transaction, so only requests that were denied are returned
			denied = QueryExecutionUtility.write(SystemEngineRegistry.getSecurityDb(), conn -> {
				QueryExecutionUtility.executeBatch(conn, deny, requestIds, (ps, requestId) -> {
					int index = 1;
					ps.setString(index++, denier.getValue0());
					ps.setString(index++, denier.getValue1());
					ps.setString(index++, "DENIED");
					ps.setTimestamp(index++, now);
					ps.setString(index++, requestId);
					bindRequestTarget(ps, index, target);
				});
				List<Map<String, Object>> requests = new ArrayList<>();
				for (String requestId : requestIds) {
					QueryExecutionUtility.queryList(conn, requester, ps -> {
						ps.setString(1, requestId);
						bindRequestTarget(ps, 2, target);
					}, PermissionBatchUtils::readRequester, requests);
				}
				return requests;
			});
		} catch (Exception e) {
			classLogger.error("Could not deny the access requests to {}", target.describe(), e);
			PermissionProblem failed = new PermissionProblem(PermissionProblem.ErrorCode.WRITE_FAILED,
					"The access requests could not be denied", target, null);
			throw exceptionFor(errors, List.of(failed), new IllegalArgumentException(failed.getMessage(), e));
		}
		List<String> deniedIds = new ArrayList<>();
		for (Map<String, Object> request : denied) {
			deniedIds.add((String) request.get("requestId"));
		}
		PermissionBatchAudit.recordDenials(user, target, deniedIds, options);
		classLogger.info("User {} denied {} access requests to {}", User.getSingleLogginName(user), deniedIds.size(),
				target.describe());
		return denied;
	}

	/**
	 * Reads the requester of the access request at the result's current row.
	 *
	 * @param rs the result, on the row of an access request
	 * @return the request's {@code requestId}, the requester's {@code userId} and
	 *         login {@code type}, and the {@code permission} it asked for, as a
	 *         level id or null
	 * @throws SQLException when a value cannot be bound or read
	 */
	private static Map<String, Object> readRequester(ResultSet rs) throws SQLException {
		Map<String, Object> request = new HashMap<>();
		request.put("requestId", rs.getString(1));
		request.put("userId", rs.getString(2));
		request.put("type", rs.getString(3));
		int permission = rs.getInt(4);
		request.put("permission", rs.wasNull() ? null : permission);
		return request;
	}

	/**
	 * {@link #denyRequests} for the methods that do not declare
	 * {@link IllegalAccessException}: it is thrown as an
	 * {@link IllegalArgumentException} with the same message.
	 *
	 * @param user       the user denying the requests
	 * @param target     the project, engine or insight the requests are for
	 * @param requestIds the ids of the requests to deny
	 * @param options    how the user's permission is checked and who is notified
	 * @param errors     the exceptions the method throws for the problems found
	 * @return the requests denied, as {@link #denyRequests} returns them
	 */
	static List<Map<String, Object>> denyRequestsNoCheckedException(User user, PermissionTargetResource target,
			List<String> requestIds, PermissionBatchOptions options, PermissionErrorRules errors) {
		try {
			return denyRequests(user, target, requestIds, options, errors);
		} catch (IllegalAccessException e) {
			throw new IllegalArgumentException(e.getMessage(), e);
		}
	}

	/**
	 * The table that holds the access given directly to people on the target, which
	 * is read for their current levels.
	 *
	 * @param target the project, engine, insight or team the changes are on
	 * @return the table of the people given access to a project, an engine or an
	 *         insight directly, or null for a team's members or managers
	 */
	private static String permissionTable(PermissionTargetResource target) {
		switch (target.getResourceType()) {
		case PROJECT:
			return "PROJECTPERMISSION";
		case ENGINE:
			return "ENGINEPERMISSION";
		case INSIGHT:
			return "USERINSIGHTPERMISSION";
		default:
			return null;
		}
	}

	/**
	 * The table that holds the access given to teams on the target, which is read
	 * for their current levels.
	 *
	 * @param target the project, engine, insight or team the changes are on
	 * @return the table of the teams given access to a project, an engine or an
	 *         insight, or null for a team's members or managers
	 */
	private static String teamPermissionTable(PermissionTargetResource target) {
		switch (target.getResourceType()) {
		case PROJECT:
			return "GROUPPROJECTPERMISSION";
		case ENGINE:
			return "GROUPENGINEPERMISSION";
		case INSIGHT:
			return "GROUPINSIGHTPERMISSION";
		default:
			return null;
		}
	}

	/*
	 * Validating batches: deciding, for each change, whether it can be made
	 */

	/**
	 * Validates every batch. A target can be in only one batch, so all the changes
	 * to it are validated together.
	 *
	 * @param user    the user making the changes
	 * @param batches the changes, grouped by what they change
	 * @param options how the changes are checked and saved
	 * @return the validation of each batch, in order
	 */
	private static List<PermissionBatchValidation> validateBatches(User user, List<PermissionBatch> batches,
			PermissionBatchOptions options) {
		List<PermissionBatchValidation> validations = new ArrayList<>();
		Set<String> targets = new HashSet<>();
		for (PermissionBatch batch : batches) {
			PermissionBatchValidation validation = validateBatch(user, batch, options);
			// The first batch on a target that is not blocked claims it, and any later
			// batch on the same target is blocked as a duplicate; a blocked batch
			// claims nothing
			if (!validation.isBlocked() && !targets.add(targetKey(validation.getTarget()))) {
				validation.block(PermissionProblem.ErrorCode.DUPLICATE,
						"This " + nounFor(validation.getTarget()) + " is in more than one batch");
			}
			validations.add(validation);
		}
		return validations;
	}

	/**
	 * Validates one batch: decides, for each of its changes, whether it can be
	 * saved and, if not, why. Nothing is saved here. It runs six steps, each marked
	 * in the code, and the first three can end the validation early:
	 * <ol>
	 * <li>Is the target fully defined ({@link #findMissingTargetField})?</li>
	 * <li>In admin mode, does the target exist ({@link #targetExists})?</li>
	 * <li>What can the user change on the target
	 * ({@link #readPermissionAllowedChanges})? Someone who can change nothing is
	 * refused on every change ({@link #blockForNoPermission}).</li>
	 * <li>What does each change ask for: who, which level, and until when
	 * ({@link #readChangeFields})? A subject in the batch twice is refused.</li>
	 * <li>What access does everyone in the batch have now
	 * ({@link #readStoredAccessByLogin})? On an engine, is it a model, and which
	 * usage limits are defined on it ({@link EngineUsageLimits})?</li>
	 * <li>Can each change be made, given the user's permissions and that access?
	 * Each type of change has its own rules: {@link #validatePersonChange},
	 * {@link #validateTeamChange}, {@link #validateGranteeChange},
	 * {@link #validateModelLimitChange}, {@link #validateMemberChange} and
	 * {@link #validateManagerChange}.</li>
	 * </ol>
	 *
	 * @param user    the user making the changes
	 * @param batch   the changes to one target
	 * @param options how the changes are checked and saved
	 * @return the batch's validation: why the whole batch is blocked, or the result
	 *         of each change
	 */
	private static PermissionBatchValidation validateBatch(User user, PermissionBatch batch,
			PermissionBatchOptions options) {
		PermissionTargetResource target = batch.getTarget();
		PermissionBatchValidation validation = new PermissionBatchValidation(batch);

		// Step 1: is the target fully defined? A project, engine or team needs its
		// id; an insight needs its id and its project's id. This reads only the
		// request.
		String missingField = findMissingTargetField(target);
		if (missingField != null) {
			validation.block(PermissionProblem.ErrorCode.NOT_WELL_FORMED, missingField);
			return validation;
		}

		// Step 2: in admin mode, does the target exist? Admin mode gives every
		// permission without reading the target, so this is where a missing project,
		// engine or insight is caught; a team is read with its permissions in step 3.
		// Outside admin mode a missing target simply gives no permission in step 3, so
		// someone without access cannot tell a missing project or team from one they
		// are not allowed to change, and learns nothing about the people in the batch.
		if (options.isAdminMode() && options.checksTargetExists() && !targetExists(target)) {
			validation.block(PermissionProblem.ErrorCode.INVALID_TARGET, notFoundMessage(target));
			return validation;
		}

		// Step 3: what can the user change on the target? Their permissions come from
		// their current level there, given to them directly or through a team, and
		// are read once for the whole batch. Someone who can change nothing is
		// refused on every change before the changes are even read, unless all they
		// do is leave.
		PermissionAllowedChanges allowed;
		try {
			allowed = readPermissionAllowedChanges(user, target, options.isAdminMode());
		} catch (IllegalArgumentException e) {
			// a target whose permissions cannot be read
			validation.block(PermissionProblem.ErrorCode.INVALID_TARGET, e.getMessage());
			return validation;
		}
		if (!allowed.canChangePeople() && !allowed.canChangeTeams() && !allowed.canChangeGrantees()
				&& !isOnlyLeaving(user, validation, options)) {
			blockForNoPermission(target, allowed, validation);
			return validation;
		}

		// Step 4: what does each change ask for? Its subject, the level it gives and
		// its end date are read from the request, and a change missing one of them
		// is refused. A person on a project, an engine or an insight is changed for
		// one login: a change that does not say which takes the id's sole login, and
		// is refused when the id has several. A subject that is in the batch twice is
		// refused too. The people in the batch are collected for step 5.
		Map<String, Set<String>> loginTypes = readLoginTypesOfUntypedPeople(target, validation);
		Set<String> seen = new HashSet<>();
		List<Pair<String, String>> logins = new ArrayList<>();
		for (PermissionChangeValidation change : validation.getChanges()) {
			readChangeFields(target, change, options, loginTypes);
			if (change.isBlocked()) {
				continue;
			}
			if (!seen.add(subjectKey(target, change))) {
				change.block(PermissionProblem.ErrorCode.DUPLICATE,
						change.getChange().getSubject().describe() + " is in the batch more than once");
				continue;
			}
			if (change.getChange().getSubject().getCategory() == PermissionSubject.SubjectCategory.USER) {
				logins.add(Pair.with(change.getSubjectId(), change.getSubjectType()));
			}
		}

		// Step 5: what access do the people in the batch have now? One query for all
		// of them, so step 6 knows whether each change adds, changes or removes a
		// row that is really there. On an engine, whether it is a model and the
		// usage limits defined on it now are read once too, so step 6 knows which
		// limit each change leaves and whether it changes.
		Map<Pair<String, String>, StoredAccess> storedAccessByLogin = readStoredAccessByLogin(target, logins);
		EngineUsageLimits limits = target.getResourceType() == PermissionTargetResource.TargetResourceType.ENGINE
				? EngineUsageLimits.read(target.getId())
				: null;

		// Step 6: can each change be made, given the user's permissions from step 3 and
		// the access from step 5? Each type of change has its own rules: a team's
		// members, a team's managers, a model's public use or total, a team's access to
		// the target, the permission the target gives an app, an agent or an engine, or
		// a person's access to the target.
		for (PermissionChangeValidation change : validation.getChanges()) {
			if (change.isBlocked()) {
				continue;
			}
			PermissionSubject subject = change.getChange().getSubject();
			if (target.getResourceType() == PermissionTargetResource.TargetResourceType.TEAM) {
				validateMemberChange(target, allowed, change);
			} else if (target.getResourceType() == PermissionTargetResource.TargetResourceType.TEAM_MANAGERS) {
				validateManagerChange(target, allowed, change);
			} else if (isModelLimitSubject(subject)) {
				validateModelLimitChange(target, allowed, change, limits);
			} else if (subject.getCategory() == PermissionSubject.SubjectCategory.TEAM) {
				validateTeamChange(target, allowed, change, options, limits);
			} else if (subject.getCategory() == PermissionSubject.SubjectCategory.GRANTEE) {
				validateGranteeChange(target, allowed, change, options, limits);
			} else {
				validatePersonChange(user, target, allowed, change, storedAccessByLogin, options, limits);
			}
		}
		return validation;
	}

	/**
	 * Blocks the changes of a user who can change nothing on the target, without
	 * reading them, so a malformed change gets the same answer. Each change says
	 * what it needs: giving a team access, a model's public use limit and total,
	 * and an app's, agent's or engine's permission on an engine or a project need
	 * an owner; anything else the permissions to change people. A batch with no
	 * changes is blocked as a whole.
	 *
	 * @param target     the project, engine, insight or team the changes are on
	 * @param allowed    what the user may change on the target
	 * @param validation the batch whose changes are blocked
	 */
	private static void blockForNoPermission(PermissionTargetResource target, PermissionAllowedChanges allowed,
			PermissionBatchValidation validation) {
		// No change to put the reason on, so the batch carries it
		if (validation.getChanges().isEmpty()) {
			validation.block(allowed.getPeopleCode(), allowed.getPeopleReason());
			return;
		}
		for (PermissionChangeValidation change : validation.getChanges()) {
			// Each change gets the reason of its own kind, as readPermissionAllowedChanges
			// worded it: a team's access, a model's own limits, an app's or engine's
			// permission, or a person's access
			PermissionSubject subject = change.getChange() == null ? null : change.getChange().getSubject();
			if (!isTeamTarget(target) && subject != null
					&& subject.getCategory() == PermissionSubject.SubjectCategory.TEAM) {
				change.block(PermissionProblem.ErrorCode.NO_PERMISSION, allowed.getTeamsReason());
			} else if (!isTeamTarget(target) && isModelLimitSubject(subject)) {
				change.block(PermissionProblem.ErrorCode.NO_PERMISSION, allowed.getModelLimitsReason());
			} else if (!isTeamTarget(target) && subject != null
					&& subject.getCategory() == PermissionSubject.SubjectCategory.GRANTEE) {
				change.block(PermissionProblem.ErrorCode.NO_PERMISSION, allowed.getGranteesReason());
			} else {
				change.block(allowed.getPeopleCode(), allowed.getPeopleReason());
			}
		}
	}

	/**
	 * Whether the batch only takes the user off a project or an engine, which lets
	 * a user who can change nothing there still leave.
	 *
	 * @param user       the user making the changes
	 * @param validation the batch
	 * @param options    how the changes are checked and saved
	 * @return whether every change takes away the user's own access to a project or
	 *         an engine, which they may do with no other permission when the
	 *         options allow it
	 */
	private static boolean isOnlyLeaving(User user, PermissionBatchValidation validation,
			PermissionBatchOptions options) {
		if (!options.allowsSelfRemoval() || user == null || validation.getChanges().isEmpty()
				|| validation.getTarget().getResourceType() == PermissionTargetResource.TargetResourceType.INSIGHT
				|| isTeamTarget(validation.getTarget())) {
			return false;
		}
		// Every change must remove the access of the user's primary login; a change
		// that gives no login type names it by its id
		for (PermissionChangeValidation change : validation.getChanges()) {
			PermissionChange accessChange = change.getChange();
			if (accessChange == null || accessChange.getAction() != PermissionChange.Action.REMOVE
					|| accessChange.getSubject() == null || accessChange.getSubject().getId() == null
					|| !isPrimaryLogin(user, accessChange.getSubject().getId().trim(),
							ValueUtils.isBlank(accessChange.getSubject().getType()) ? null
									: SecurityGroupManagerUtils
											.normalizeUserType(accessChange.getSubject().getType()))) {
				return false;
			}
		}
		return true;
	}

	/**
	 * Whether a login is the user's primary login.
	 *
	 * @param user     the signed in user
	 * @param userId   the login's id
	 * @param userType the login's type, or null to match the id alone
	 * @return whether the id, and the login type when given, are the primary
	 *         login's
	 */
	private static boolean isPrimaryLogin(User user, String userId, String userType) {
		Pair<String, String> primary = User.getPrimaryUserIdAndTypePair(user);
		return primary.getValue0().equals(userId) && (userType == null || userType.equals(primary.getValue1()));
	}

	/**
	 * Whether a login is one the user is signed in with.
	 *
	 * @param user     the signed in user, or null for none
	 * @param userId   the login's id
	 * @param userType the login's type, or null to match the id alone
	 * @return whether the user is signed in with a login of that id and, when
	 *         given, that login type
	 */
	private static boolean isLoginOf(User user, String userId, String userType) {
		if (user == null) {
			return false;
		}
		for (AuthProvider login : user.getLogins()) {
			if (user.getAccessToken(login).getId().equals(userId)
					&& (userType == null || userType.equals(login.getLabel()))) {
				return true;
			}
		}
		return false;
	}

	/**
	 * Only looks at the target's fields, not at the database.
	 *
	 * @param target the project, engine, insight or team the changes are on
	 * @return what the target does not say, such as which project it is, or null
	 *         when it is fully defined
	 */
	private static String findMissingTargetField(PermissionTargetResource target) {
		if (target == null || target.getResourceType() == null) {
			return "The batch does not say what it changes";
		}
		if (ValueUtils.isBlank(target.getId())) {
			return "The batch does not say which " + nounFor(target) + " it changes";
		}
		if (target.getResourceType() == PermissionTargetResource.TargetResourceType.INSIGHT
				&& ValueUtils.isBlank(target.getProjectId())) {
			return "The batch does not say which project the insight belongs to";
		}
		return null;
	}

	/**
	 * Whether the target of a batch exists. Admin mode checks it, since admin mode
	 * gives every permission without reading the target.
	 *
	 * @param target the project, engine, insight or team the changes are on
	 * @return whether the project, engine or insight exists; a team is read with
	 *         its permissions instead, so a team target is taken to exist here
	 */
	private static boolean targetExists(PermissionTargetResource target) {
		switch (target.getResourceType()) {
		case PROJECT:
			return SecurityProjectUtils.projectExists(target.getId());
		case ENGINE:
			return SecurityEngineUtils.engineExists(target.getId());
		case INSIGHT:
			return SecurityInsightUtils.insightExists(target.getProjectId(), target.getId());
		default:
			return true;
		}
	}

	/**
	 * The reason a batch is blocked when its target does not exist, naming the
	 * target.
	 *
	 * @param target the project, engine, insight or team the changes are on
	 * @return the message for a project, engine or insight that does not exist
	 */
	private static String notFoundMessage(PermissionTargetResource target) {
		switch (target.getResourceType()) {
		case PROJECT:
			return "Project " + target.getId() + " does not exist";
		case ENGINE:
			return "Engine " + target.getId() + " does not exist";
		case INSIGHT:
			return "Insight " + target.getId() + " does not exist in project " + target.getProjectId();
		default:
			return target.describe() + " does not exist";
		}
	}

	/**
	 * Reads what the user may do on a target. In admin mode they may do everything;
	 * outside it they have only their own permissions, and being an admin gives
	 * nothing.
	 *
	 * <p>
	 * On a project, an engine or an insight, every permission comes from the user's
	 * highest current level there ({@link CurrentPermissionLevel#levelIdOf}),
	 * whether it was given to them directly or to a team they are in: editors
	 * change people's access, and owners also give Author access and change which
	 * teams have access. On a model, only owners set usage limits: anyone's, team
	 * limits, the public use limit and the total. Editors still give and change
	 * Read-Only and Editor access, and the limit stays as it is. On a custom team,
	 * changing its members or its managers needs the user to manage it.
	 * </p>
	 *
	 * <p>
	 * The permissions are read from the rows as they are before anything is saved,
	 * so the changes in the batches being validated never give the user
	 * permissions, even a change that adds them to a team.
	 * </p>
	 *
	 * @param user      the user making the changes
	 * @param target    the project, engine, insight or team
	 * @param adminMode whether in admin mode
	 * @return the user's permissions, with the reasons to give when they are
	 *         missing
	 */
	private static PermissionAllowedChanges readPermissionAllowedChanges(User user, PermissionTargetResource target,
			boolean adminMode) {
		PermissionAllowedChanges allowed = new PermissionAllowedChanges();
		String noun = nounFor(target);
		allowed.setPeopleReason("Only this " + noun + "'s editors and owners can change who can use it");
		allowed.setTeamsReason("Only this " + noun + "'s owners can change which teams can use it");
		allowed.setModelLimitsReason("Only this " + noun + "'s owners can change its public use limit and its total");
		allowed.setGranteesReason("Only this " + noun + "'s owners can change which apps and engines can use it");
		String id = target.getId();
		switch (target.getResourceType()) {
		case PROJECT:
		case ENGINE:
		case INSIGHT: {
			Integer level = adminMode ? Integer.valueOf(AccessPermissionEnum.OWNER.getId())
					: CurrentPermissionLevel.levelIdOf(user, target);
			allowed.setCanChangePeople(level != null && AccessPermissionEnum.canEdit(level));
			allowed.setOwner(level != null && AccessPermissionEnum.isOwner(level));
			allowed.setCanChangeTeams(allowed.isOwner());
			allowed.setCanChangeGrantees(allowed.isOwner()
					&& target.getResourceType() != PermissionTargetResource.TargetResourceType.INSIGHT);
			// a Digital Twin is shared with named people, never with a team. It is
			// read only for someone who could change teams, so nobody else learns
			// the project is one
			if (allowed.isOwner() && target.getResourceType() == PermissionTargetResource.TargetResourceType.PROJECT
					&& SecurityProjectUtils.isDigitalTwin(id)) {
				allowed.setCanChangeTeams(false);
				allowed.setTeamsReason(SecurityProjectUtils.DIGITAL_TWIN_PEOPLE_ONLY);
			}
			allowed.setAddsAreAdminOnly(!adminMode && allowed.canChangePeople() && isAddAdminOnly(target));
			// only owners set usage limits, at any level: letting editors set them on
			// Read-Only and Editor people would let an editor demote another editor,
			// set their limit, and promote them back. Admin mode reads as an owner.
			allowed.setLimitLevels(allowed.isOwner() ? ALL_LEVELS : List.of());
			allowed.setCanChangeModelLimits(allowed.isOwner());
			break;
		}
		case TEAM: {
			boolean isCustom = AdminSecurityGroupUtils.getUncheckedInstance().isCustomGroup(id);
			allowed.setCanChangePeople(
					isCustom && (adminMode || SecurityGroupManagerUtils.userIsGroupManager(user, id)));
			// only admin mode says a team is not a custom team; anyone else is told
			// only who can change it, so they cannot tell a missing team or a login
			// provider group from a custom team they do not manage
			boolean saysNotCustom = adminMode && !isCustom;
			allowed.setPeopleReason(
					saysNotCustom ? "Team " + id + " is not a custom team, so its members come from the login provider"
							: "Only this team's managers can change its members");
			allowed.setPeopleCode(saysNotCustom ? PermissionProblem.ErrorCode.INVALID_TARGET
					: PermissionProblem.ErrorCode.NO_PERMISSION);
			break;
		}
		case TEAM_MANAGERS: {
			boolean isCustom = AdminSecurityGroupUtils.getUncheckedInstance().isCustomGroup(id);
			allowed.setCanChangePeople(
					isCustom && (adminMode || SecurityGroupManagerUtils.userIsGroupManager(user, id)));
			// as for a team's members
			boolean saysNotCustom = adminMode && !isCustom;
			allowed.setPeopleReason(saysNotCustom ? "Team " + id + " is not a custom team, so it has no managers"
					: "Only this team's managers can change who manages it");
			allowed.setPeopleCode(saysNotCustom ? PermissionProblem.ErrorCode.INVALID_TARGET
					: PermissionProblem.ErrorCode.NO_PERMISSION);
			break;
		}
		}
		return allowed;
	}

	/**
	 * Whether only admins can give people access to the target. An engine type with
	 * no admin-only setting, such as a venv, has no such limit; reading the
	 * engine's setting looks up its type, so it is read only for someone it applies
	 * to.
	 *
	 * @param target the project, engine or insight; a team has no such setting
	 * @return whether only admins can give people access to it
	 */
	private static boolean isAddAdminOnly(PermissionTargetResource target) {
		switch (target.getResourceType()) {
		// The setting that leaves giving access to admins, read for the kind of target:
		// a project, an engine by its type, or insights as a whole
		case PROJECT:
			return CatalogAdminSettings.adminOnlyForProject(target.getId(), Operation.ADD_ACCESS);
		case ENGINE:
			try {
				return CatalogAdminSettings.adminOnlyForEngine(target.getId(), Operation.ADD_ACCESS);
			} catch (IllegalArgumentException e) {
				// This engine type has no such setting
				return false;
			}
		case INSIGHT:
			return AbstractSecurityUtils.adminOnlyInsightAddAccess();
		// A team's members and managers have no such setting
		default:
			return false;
		}
	}

	/**
	 * Reads the login types of the people whose changes on a project, an engine or
	 * an insight do not say how they sign in, in one query for the batch, so
	 * {@link #readChangeFields} can give each the login type of their id's sole
	 * login.
	 *
	 * @param target     the project, engine, insight or team the changes are on
	 * @param validation the batch whose people are looked up
	 * @return the login types of each such id; an id with no login is not in the
	 *         map
	 */
	private static Map<String, Set<String>> readLoginTypesOfUntypedPeople(PermissionTargetResource target,
			PermissionBatchValidation validation) {
		if (isTeamTarget(target)) {
			return Map.of();
		}
		Set<String> userIds = new HashSet<>();
		for (PermissionChangeValidation change : validation.getChanges()) {
			PermissionSubject subject = change.getChange() == null ? null : change.getChange().getSubject();
			if (subject != null && subject.getCategory() == PermissionSubject.SubjectCategory.USER
					&& !ValueUtils.isBlank(subject.getId()) && ValueUtils.isBlank(subject.getType())) {
				userIds.add(subject.getId().trim());
			}
		}
		return userIds.isEmpty() ? Map.of() : SecurityUserUtils.getLoginTypes(userIds);
	}

	/**
	 * Reads a change into its validation: the subject's id and type, the level it
	 * gives and its end date. Blocks it as {@code NOT_WELL_FORMED} when something
	 * it needs is missing, or as {@link #readEndDate} says when the end date cannot
	 * be read or has passed. This looks only at the change and the login types read
	 * for the batch, not at the user's permissions. What a change leaves as it is,
	 * when the options let it, is noted first ({@link #readWhatIsKept}).
	 *
	 * <p>
	 * A person given access to a project, an engine or an insight is changed for
	 * one login: a change that gives no login type takes the type of the id's sole
	 * login, and is blocked as {@code LOGIN_TYPE_NEEDED} when the id has logins of
	 * several types; an id with no login keeps no type, and its rows are matched by
	 * the id alone. A team's members and managers need the login type, and have no
	 * level. A change to a member is to their end date; managers have none, so they
	 * can only be added or removed. A model's public use and total have no id; see
	 * {@link #readModelLimitChangeFields}. An app or engine on an engine has an id
	 * and its catalog type; see {@link #readGranteeChangeFields}.
	 * </p>
	 *
	 * @param target     the project, engine, insight or team the changes are on
	 * @param validation the change being checked or saved, which keeps what was
	 *                   read about it and why it is blocked
	 * @param options    how the changes are checked and saved
	 * @param loginTypes the login types of the people whose changes give none, from
	 *                   {@link #readLoginTypesOfUntypedPeople}
	 */
	private static void readChangeFields(PermissionTargetResource target, PermissionChangeValidation validation,
			PermissionBatchOptions options, Map<String, Set<String>> loginTypes) {
		PermissionChange change = validation.getChange();
		if (change == null || change.getAction() == null) {
			validation.block(PermissionProblem.ErrorCode.NOT_WELL_FORMED, "A change does not say what it does");
			return;
		}
		PermissionSubject subject = change.getSubject();
		// A model's public use limit or total: there
		// is no one to name, only a limit to read
		if (isModelLimitSubject(subject)) {
			readModelLimitChangeFields(target, validation);
			return;
		}
		if (subject == null || subject.getCategory() == null || ValueUtils.isBlank(subject.getId())) {
			validation.block(PermissionProblem.ErrorCode.NOT_WELL_FORMED, "A change does not say who it is for");
			return;
		}
		validation.setSubjectId(subject.getId().trim());
		// An app, an agent or an engine: readGranteeChangeFields reads its catalog
		// type, level and end date, by rules of its own
		if (subject.getCategory() == PermissionSubject.SubjectCategory.GRANTEE) {
			readGranteeChangeFields(target, validation, options);
			return;
		}
		boolean isTeamTarget = isTeamTarget(target);
		boolean isManagers = target.getResourceType() == PermissionTargetResource.TargetResourceType.TEAM_MANAGERS;
		// From here on the subject is a team or a person, and its type is settled
		// first. A team needs to say its type
		if (subject.getCategory() == PermissionSubject.SubjectCategory.TEAM) {
			if (isTeamTarget) {
				validation.block(PermissionProblem.ErrorCode.NOT_WELL_FORMED,
						isManagers ? "A team cannot manage another team" : "A team cannot be a member of another team");
				return;
			}
			if (ValueUtils.isBlank(subject.getType())) {
				validation.block(PermissionProblem.ErrorCode.NOT_WELL_FORMED,
						"The change for " + subject.describe() + " does not say what type of team it is");
				return;
			}
			// A team's type is stored as the label of the login provider it names, or
			// as given when it names no provider, such as a custom team, or when the
			// options keep it
			validation.setSubjectType(options.keepsTeamType() ? subject.getType()
					: AuthProvider.getProviderLabel(subject.getType().trim()));
		} else if (!ValueUtils.isBlank(subject.getType())) {
			// A person whose change says how they sign in
			validation.setSubjectType(SecurityGroupManagerUtils.normalizeUserType(subject.getType()));
		} else if (isTeamTarget) {
			validation.block(PermissionProblem.ErrorCode.NOT_WELL_FORMED,
					"The change for " + subject.describe() + " does not say how they sign in");
			return;
		} else {
			// A person whose change does not say how they sign in: the type of the only
			// login the id has. With several the change is refused, and with none the rows
			// are matched by the id alone
			Set<String> types = loginTypes.getOrDefault(validation.getSubjectId(), Set.of());
			if (types.size() > 1) {
				validation.block(PermissionProblem.ErrorCode.LOGIN_TYPE_NEEDED, SEVERAL_LOGIN_TYPES);
				return;
			}
			if (types.size() == 1) {
				validation.setSubjectType(types.iterator().next());
			}
		}

		PermissionGrant to = change.getTo();
		if (isTeamTarget && change.getAction() == PermissionChange.Action.CHANGE) {
			if (isManagers) {
				validation.block(PermissionProblem.ErrorCode.NOT_WELL_FORMED,
						"A team's managers have no access level to change");
				return;
			}
			// a member has only an end date, so a change that gives none, blank to remove
			// it included, says nothing to change
			if (to == null || to.getEndDate() == null) {
				validation.block(PermissionProblem.ErrorCode.NOT_WELL_FORMED,
						"The change for " + subject.describe() + " does not say when their membership ends");
				return;
			}
		}
		// Which of the level and the end date stay as they are; a change that leaves
		// nothing to change is blocked here
		readWhatIsKept(validation, options);
		if (validation.isBlocked()) {
			return;
		}
		// A level is read for everything but a team's members and managers, a removal,
		// and a change that keeps the level
		boolean needsLevel = !isTeamTarget && change.getAction() != PermissionChange.Action.REMOVE
				&& !validation.keepsLevel();
		if (needsLevel) {
			String level = to == null ? null : to.getLevel();
			// Read leniently, anything but a level's name is Read-Only, as the single
			// and bulk permission methods read it; read strictly, it is null
			validation.setLevelId(options.readsLevelsLeniently()
					? Integer.valueOf(AccessPermissionEnum.getLevelIdByNameOrReadOnly(level))
					: levelIdOfName(level));
			if (validation.getLevelId() == null) {
				validation.block(PermissionProblem.ErrorCode.NOT_WELL_FORMED,
						"The change for " + subject.describe() + " does not say which access level to give");
				return;
			}
		}
		if (isManagers && to != null && !ValueUtils.isBlank(to.getEndDate())) {
			validation.block(PermissionProblem.ErrorCode.NOT_WELL_FORMED,
					"A team's managers have no end date, so " + subject.describe() + " cannot be given one");
			return;
		}
		// The end date, refused when it cannot be
		// read or has passed. A removal needs none
		if (change.getAction() != PermissionChange.Action.REMOVE) {
			readEndDate(validation);
		}
	}

	/**
	 * Reads the end date a change gives into its validation. A null or blank one
	 * gives none. Blocks the change as {@code INVALID_DATE} when the end date
	 * cannot be read, and as {@code END_DATE_PASSED} when it is the current time or
	 * earlier: access given with it would be over already, and
	 * {@link ExpiredAccessRemoval} would remove it within a minute. Taking access
	 * away is a removal, which says so.
	 *
	 * @param validation the change being checked or saved, which keeps what was
	 *                   read about it and why it is blocked
	 */
	private static void readEndDate(PermissionChangeValidation validation) {
		PermissionGrant to = validation.getChange().getTo();
		// No end date given, so the access does not end, or
		// keeps the date it has when the change keeps it
		if (to == null || ValueUtils.isBlank(to.getEndDate())) {
			return;
		}
		String subject = validation.getChange().getSubject().describe();
		Timestamp endDate;
		try {
			endDate = AbstractSecurityUtils.calculateEndDate(to.getEndDate().trim());
		} catch (DateTimeParseException e) {
			validation.block(PermissionProblem.ErrorCode.INVALID_DATE,
					"The end date " + to.getEndDate() + " for " + subject + " is not a valid date");
			return;
		}
		// The date can be read, but access given with it would be over already
		if (hasEnded(endDate)) {
			validation.block(PermissionProblem.ErrorCode.END_DATE_PASSED,
					"The end date " + to.getEndDate() + " for " + subject + " has already passed. Choose a later one.");
			return;
		}
		validation.setGivenEndDate(endDate);
	}

	/**
	 * Notes which parts of the access a change leaves as they are, when the options
	 * let it: the level, with {@link PermissionBatchOptions#keepingLevels()}, when
	 * its grant gives none, and the end date, with
	 * {@link PermissionBatchOptions#keepingEndDates()}, when its grant's is null. A
	 * blank end date is not left out: it takes the current one away. Blocks a
	 * change that keeps both and gives no usage limit either as
	 * {@code NOT_WELL_FORMED}, since it says nothing to change.
	 *
	 * <p>
	 * An add keeps nothing: it gives the level and the end date it names, or access
	 * that never ends, over a row that has ended too.
	 * </p>
	 *
	 * @param validation the change being checked or saved, which keeps what was
	 *                   read about it and why it is blocked
	 * @param options    how the changes are checked and saved
	 */
	private static void readWhatIsKept(PermissionChangeValidation validation, PermissionBatchOptions options) {
		PermissionChange change = validation.getChange();
		// An add gives everything it names and a removal takes everything, so only a
		// change keeps something
		if (change.getAction() != PermissionChange.Action.CHANGE) {
			return;
		}
		PermissionGrant to = change.getTo();
		// A part is kept when the options allow it and the change leaves it out. For
		// the end date only null leaves it out, since a blank one means to remove it
		boolean keepsLevel = options.keepsLevels() && (to == null || ValueUtils.isBlank(to.getLevel()));
		boolean keepsEndDate = options.keepsEndDates() && (to == null || to.getEndDate() == null);
		boolean givesLimit = to != null && to.isUsageLimitGiven();
		// Level and end date both kept and no usage
		// limit given: nothing is left to change
		if (keepsLevel && (to == null || (keepsEndDate && !givesLimit))) {
			validation.block(PermissionProblem.ErrorCode.NOT_WELL_FORMED,
					"The change for " + change.getSubject().describe()
							+ " does not say what to change. Send a permission, an end date or both.");
			return;
		}
		validation.setKeepsLevel(keepsLevel);
		validation.setKeepsEndDate(keepsEndDate);
	}

	/**
	 * Reads a change to the access an engine or a project gives an app or an
	 * engine, which the app's custom reactors, an agent's runs or the engine's own
	 * code use: the grantee's catalog type, the level, {@code READ_ONLY} or
	 * {@code EDIT}, and its end date. Blocks it as {@code NOT_WELL_FORMED} when the
	 * target is neither an engine nor a project, when the grantee has no catalog
	 * type or is the target itself, or when an add or a change gives an engine
	 * access to a project, gives {@code OWNER}, or gives no level and does not keep
	 * the current one ({@link #readWhatIsKept}), as {@code INVALID_USAGE_LIMIT}
	 * when a project's grant carries a usage limit, and as {@link #readEndDate}
	 * says when its end date cannot be read or has passed. The usage limit a
	 * model's grant carries is read with the others, in
	 * {@link #validateGrantUsageLimit}.
	 *
	 * @param target     the project, engine, insight or team the changes are on
	 * @param validation the change being checked or saved, which keeps what was
	 *                   read about it and why it is blocked
	 * @param options    how the changes are checked and saved
	 */
	private static void readGranteeChangeFields(PermissionTargetResource target, PermissionChangeValidation validation,
			PermissionBatchOptions options) {
		PermissionChange change = validation.getChange();
		PermissionSubject subject = change.getSubject();
		// Only engines and projects give apps, agents and engines a permission; an
		// insight or a team does not
		boolean isProjectTarget = target.getResourceType() == PermissionTargetResource.TargetResourceType.PROJECT;
		if (!isProjectTarget && target.getResourceType() != PermissionTargetResource.TargetResourceType.ENGINE) {
			validation.block(PermissionProblem.ErrorCode.NOT_WELL_FORMED,
					"An app or engine can be given access only to an engine or a project");
			return;
		}
		// PROJECT for an app or an agent, otherwise the engine's catalog type. With the
		// id it says which grantee this is
		String granteeType = catalogTypeOf(subject.getType());
		if (granteeType == null) {
			validation.block(PermissionProblem.ErrorCode.NOT_WELL_FORMED,
					"The change for " + subject.describe() + " does not say what type of app or engine it is");
			return;
		}
		validation.setSubjectType(granteeType);
		// On a project, only an app with the project's id is the project itself; an
		// engine that shares the id is another grantee
		boolean isItself = validation.getSubjectId().equals(target.getId())
				&& (!isProjectTarget || PermissionSubject.PROJECT_TYPE.equals(granteeType));
		if (isItself) {
			validation.block(PermissionProblem.ErrorCode.NOT_WELL_FORMED,
					isProjectTarget ? "A project cannot be given a permission on itself"
							: "An engine cannot be given a permission on itself");
			return;
		}
		// A removal needs no level or end date, and nothing below keeps a permission
		// from being taken away
		if (change.getAction() == PermissionChange.Action.REMOVE) {
			return;
		}
		// A project gives permissions to apps and agents only, never to an engine
		if (isProjectTarget && !PermissionSubject.PROJECT_TYPE.equals(granteeType)) {
			validation.block(PermissionProblem.ErrorCode.NOT_WELL_FORMED, PROJECTS_GIVE_APPS_ONLY);
			return;
		}
		// Which of the level and the end date stay as they are
		readWhatIsKept(validation, options);
		if (validation.isBlocked()) {
			return;
		}
		PermissionGrant to = change.getTo();
		// The level given is Read-Only or Editor. levelIdOfName gives null for anything
		// that is not a level's name, and Author is never given to an app or an engine
		if (!validation.keepsLevel()) {
			validation.setLevelId(levelIdOfName(to == null ? null : to.getLevel()));
			if (validation.getLevelId() == null) {
				validation.block(PermissionProblem.ErrorCode.NOT_WELL_FORMED,
						"The change for " + subject.describe() + " does not say which access level to give");
				return;
			}
			if (AccessPermissionEnum.isOwner(validation.getLevelId())) {
				validation.block(PermissionProblem.ErrorCode.NOT_WELL_FORMED, "An app or engine can be given Read-Only "
						+ "or Editor access to an engine or a project, not Author access");
				return;
			}
		}
		// Usage limits are a model's, so a project's permission cannot carry one. A
		// change with no grant at all was blocked above
		if (isProjectTarget && to.getUsageLimit() != null) {
			validation.block(PermissionProblem.ErrorCode.INVALID_USAGE_LIMIT,
					"Only a model's grants can have usage limits");
			return;
		}
		readEndDate(validation);
	}

	/**
	 * Reads a change to a model's public use limit or total, which only sets the
	 * limit: it is a {@code CHANGE} on an engine whose {@code to} carries only
	 * {@code usageLimit}, null to remove the limit, with no level or end date.
	 * Blocks it as {@code NOT_WELL_FORMED} otherwise. Whether the engine is a model
	 * is checked with the user's permissions, in {@link #validateModelLimitChange}.
	 *
	 * @param target     the project, engine, insight or team the changes are on
	 * @param validation the change being checked or saved, which keeps what was
	 *                   read about it and why it is blocked
	 */
	private static void readModelLimitChangeFields(PermissionTargetResource target,
			PermissionChangeValidation validation) {
		PermissionChange change = validation.getChange();
		String subject = change.getSubject().describe();
		PermissionGrant to = change.getTo();
		if (target.getResourceType() != PermissionTargetResource.TargetResourceType.ENGINE) {
			validation.block(PermissionProblem.ErrorCode.NOT_WELL_FORMED, MODEL_LIMITS_ONLY_ON_MODELS);
		} else if (change.getAction() != PermissionChange.Action.CHANGE) {
			validation.block(PermissionProblem.ErrorCode.NOT_WELL_FORMED, Character.toUpperCase(subject.charAt(0))
					+ subject.substring(1) + " can only be changed, not added or removed");
		} else if (to == null || !ValueUtils.isBlank(to.getLevel()) || !ValueUtils.isBlank(to.getEndDate())) {
			// public use and the total are not grants, so a level or an end date on
			// them would never be saved; it is refused rather than dropped
			validation.block(PermissionProblem.ErrorCode.NOT_WELL_FORMED,
					"The change for " + subject + " sets only its usage limit, with no access level or end date");
		} else if (!to.isUsageLimitGiven()) {
			// the limit is all there is to change, so a change without one is refused
			// rather than read as removing it
			validation.block(PermissionProblem.ErrorCode.NOT_WELL_FORMED,
					"The change for " + subject + " does not say which usage limit to set");
		}
	}

	/**
	 * Validates a change to a person's access to a project, an engine or an
	 * insight, and blocks it when it cannot be made:
	 * <ul>
	 * <li>{@code NO_PERMISSION}: the user is not an editor of the target. Anyone
	 * may take away their own access to a project or an engine when the options
	 * allow it.</li>
	 * <li>{@code NO_PERMISSION}: a user who is not an owner gives themselves
	 * access, or changes their own, such as to move or drop its end date. Only
	 * leaving is open to them.</li>
	 * <li>An add: {@code ADMIN_ONLY} when only admins can give access and the
	 * options enforce it; {@code ALREADY_HAS_ACCESS}; {@code GIVES_AUTHOR} when a
	 * non-owner gives Author access; {@code SUBJECT_MISSING} when the person has no
	 * account.</li>
	 * <li>A change: {@code NO_ACCESS} when the person has none to change;
	 * {@code CHANGES_AUTHOR} when a non-owner changes an Author's access;
	 * {@code GIVES_AUTHOR} when a non-owner gives Author access;
	 * {@code ENDS_LIMITED_ACCESS} when a non-owner gives a person with a usage
	 * limit on the model an earlier end date.</li>
	 * <li>An add or a change: {@code AUTHOR_END_DATE} when it gives an Author an
	 * end date ({@link #enforceNoEndDateForAuthor}).</li>
	 * <li>A removal: {@code NO_ACCESS} when the person has none to take away;
	 * {@code CHANGES_AUTHOR} when a non-owner takes away an Author's access;
	 * {@code ENDS_LIMITED_ACCESS} when a non-owner takes away the access of a
	 * person with a usage limit on the model, their own included.</li>
	 * <li>On an engine, the usage limit the change leaves
	 * ({@link #validateGrantUsageLimit}): {@code OWNERS_ONLY} when someone who is
	 * not an owner sets a limit other than the current one, an add's included;
	 * {@code INVALID_USAGE_LIMIT} when the limit cannot be defined there.</li>
	 * </ul>
	 * What rows with no level, and rows that have ended, count as is the same as
	 * for a team, an app or an engine ({@link #readCurrentAccess}).
	 *
	 * @param user                the user making the changes
	 * @param target              the project, engine, insight or team the changes
	 *                            are on
	 * @param allowed             what the user may change on the target
	 * @param validation          the change being checked or saved, which keeps
	 *                            what was read about it and why it is blocked
	 * @param storedAccessByLogin the access each login has now, by id and login
	 *                            type; a login with no row is not in the map
	 * @param options             how the changes are checked and saved
	 * @param limits              on an engine, the usage limits defined on it now;
	 *                            null on any other target
	 */
	private static void validatePersonChange(User user, PermissionTargetResource target,
			PermissionAllowedChanges allowed, PermissionChangeValidation validation,
			Map<Pair<String, String>, StoredAccess> storedAccessByLogin, PermissionBatchOptions options,
			EngineUsageLimits limits) {
		PermissionSubject subject = validation.getChange().getSubject();
		PermissionChange.Action action = validation.getChange().getAction();
		Pair<String, String> login = Pair.with(validation.getSubjectId(), validation.getSubjectType());

		// Step 1: may the user change people's access here? They need to be an
		// editor, directly or through a team. Anyone may still leave a project or an
		// engine, whatever their level, when the options allow it.
		boolean isSelfRemoval = options.allowsSelfRemoval() && user != null && action == PermissionChange.Action.REMOVE
				&& target.getResourceType() != PermissionTargetResource.TargetResourceType.INSIGHT
				&& isPrimaryLogin(user, validation.getSubjectId(), validation.getSubjectType());
		if (!allowed.canChangePeople() && !isSelfRemoval) {
			validation.block(PermissionProblem.ErrorCode.NO_PERMISSION, allowed.getPeopleReason());
			return;
		}

		// Step 2: is it the user's own access? Someone who is not an owner can only
		// leave: they cannot give themselves access or change their own, such as to
		// move or drop its end date. Otherwise an editor could keep their access past
		// its end, or turn the access a team gives them into a lasting grant of their
		// own.
		// The subject is matched against every login the user is signed in with
		boolean isSelf = isLoginOf(user, validation.getSubjectId(), validation.getSubjectType());
		if (isSelf && action != PermissionChange.Action.REMOVE && !allowed.isOwner()) {
			validation.block(PermissionProblem.ErrorCode.NO_PERMISSION,
					"Only this " + nounFor(target) + "'s owners can change their own access");
			return;
		}

		// Step 3: what access does the person have now? Their rows were read with
		// everyone else's in the batch (step 5 of validateBatch).
		Integer currentLevelId = readCurrentAccess(validation, storedAccessByLogin.get(login));
		boolean isOwnerNow = currentLevelId != null && AccessPermissionEnum.isOwner(currentLevelId);
		boolean givesOwner = validation.getLevelId() != null && AccessPermissionEnum.isOwner(validation.getLevelId());

		// Step 4: can the change be made, given that access? Only owners give,
		// change or take away Author access.
		switch (action) {
		case ADD:
			// an add needs a target where the user may give access, which some
			// settings keep to admins; someone with no access yet; and an account
			// for them
			if (allowed.addsAreAdminOnly() && options.enforcesAdminOnlyAdds()) {
				validation.block(PermissionProblem.ErrorCode.ADMIN_ONLY,
						"Only admins can give people access to this " + nounFor(target));
			} else if (currentLevelId != null) {
				validation.block(PermissionProblem.ErrorCode.ALREADY_HAS_ACCESS,
						subject.describe() + " already has access");
			} else if (givesOwner && !allowed.isOwner()) {
				validation.block(PermissionProblem.ErrorCode.GIVES_AUTHOR, "Only owners can give Author access");
			} else {
				validatePersonHasAccount(validation);
			}
			break;
		case CHANGE:
			// a change needs someone who has access to change
			if (currentLevelId == null) {
				validation.block(PermissionProblem.ErrorCode.NO_ACCESS,
						subject.describe() + " no longer has access to change");
			} else if (isOwnerNow && !allowed.isOwner()) {
				validation.block(PermissionProblem.ErrorCode.CHANGES_AUTHOR,
						"Only owners can change an Author's access");
			} else if (givesOwner && !allowed.isOwner()) {
				validation.block(PermissionProblem.ErrorCode.GIVES_AUTHOR, "Only owners can give Author access");
			} else if (shortensLimitedAccess(target, allowed, validation, limits)) {
				validation.block(PermissionProblem.ErrorCode.ENDS_LIMITED_ACCESS, OWNERS_END_LIMITED_ACCESS);
			}
			break;
		case REMOVE:
			// a removal needs someone who has access to take away; someone leaving
			// may take away their own, whatever it is
			if (currentLevelId == null) {
				validation.block(PermissionProblem.ErrorCode.NO_ACCESS,
						subject.describe() + " no longer has access to remove");
			} else if (isOwnerNow && !allowed.isOwner() && !isSelfRemoval) {
				validation.block(PermissionProblem.ErrorCode.CHANGES_AUTHOR,
						"Only owners can remove an Author's access");
			} else if (hasLimitOnlyOwnersChange(target, allowed, validation, limits)) {
				// the limit goes with the grant, so an editor could otherwise lift it by
				// taking the person away and adding them back, and on a public model taking
				// them away is enough; leaving is no different
				validation.block(PermissionProblem.ErrorCode.ENDS_LIMITED_ACCESS, OWNERS_END_LIMITED_ACCESS);
			}
			break;
		}

		// Step 5: is the person an Author after the change? Then the access has no end
		// date.
		enforceNoEndDateForAuthor(validation);

		// Step 6: on an engine, what usage limit does the change leave, and may the
		// user set it? Only owners set usage limits; anyone else keeps the current one.
		if (!validation.isBlocked() && limits != null) {
			validateGrantUsageLimit(target, allowed, validation, options, limits);
		}
	}

	/**
	 * Reads the access the subject of a change has now into its validation, from
	 * what its rows on the target say, for a person, a team, an app or an engine. A
	 * change that keeps the level gets the current one as the level it leaves.
	 *
	 * <p>
	 * A row with no level counts as no access. A row that has ended stays in the
	 * table until {@link ExpiredAccessRemoval} removes it. It counts as no access
	 * to an add, which replaces it rather than adding a second one, and to a change
	 * that keeps the end date, which would leave access that is still over. A
	 * removal, and a change that sets the end date or takes it away, still work on
	 * it.
	 * </p>
	 *
	 * @param validation   the change being checked or saved, which keeps what was
	 *                     read about it and why it is blocked
	 * @param storedAccess the access the subject's rows on the target give, or null
	 *                     when it has none
	 * @return the current level's id, or null when the subject has no access to the
	 *         change
	 */
	private static Integer readCurrentAccess(PermissionChangeValidation validation, StoredAccess storedAccess) {
		// Access that has ended stays in the table until ExpiredAccessRemoval takes its
		// row. It counts as no access for an add, and for a change that keeps the end
		// date, since the result would still be over. For a removal, or a change that
		// gives a new end date, the row is there to work on
		boolean needsAccessNow = validation.getChange().getAction() == PermissionChange.Action.ADD
				|| validation.keepsEndDate();
		boolean countsAsNoAccess = storedAccess == null || (needsAccessNow && !storedAccess.hasAccessNow());
		Integer currentLevelId = countsAsNoAccess ? null : storedAccess.levelId();
		validation.setCurrentLevelId(currentLevelId);
		validation.setCurrentEndDate(countsAsNoAccess ? null : storedAccess.endDate());
		// Rows that count as no access are still there, so an add takes them away
		// before it writes its own
		validation.setHasRowsToReplace(currentLevelId == null && storedAccess != null);
		// A change with a new end date brings ended access back, so the save adds the
		// row again if ExpiredAccessRemoval takes it meanwhile
		validation.setRenewsEndedAccess(validation.getChange().getAction() == PermissionChange.Action.CHANGE
				&& currentLevelId != null && !storedAccess.hasAccessNow());
		// A change that keeps the level leaves the one the subject has now
		if (validation.keepsLevel()) {
			validation.setLevelId(currentLevelId);
		}
		return currentLevelId;
	}

	/**
	 * Holds a change of a person's or a team's access to the rule that an Author's
	 * access never ends:
	 * <ul>
	 * <li>A change that would leave an Author with the end date it gives is blocked
	 * as {@code AUTHOR_END_DATE}, whether it gives the level too or the subject has
	 * it already.</li>
	 * <li>A change that makes the subject an Author and gives no end date removes
	 * the one it has, rather than keeping it.</li>
	 * </ul>
	 * An Author whose row has an end date keeps it through any other change, such
	 * as one of their usage limit, until a change with a blank one removes it, so
	 * access that was given for a while does not turn into lasting access unasked.
	 *
	 * <p>
	 * It runs after {@link #readCurrentAccess}, which gives a change that keeps the
	 * level the one the subject has, and which counts access that has ended as none
	 * for a change that keeps the end date.
	 * </p>
	 *
	 * @param validation the change being checked or saved, which keeps what was
	 *                   read about it and why it is blocked
	 */
	private static void enforceNoEndDateForAuthor(PermissionChangeValidation validation) {
		if (validation.isBlocked() || validation.getChange().getAction() == PermissionChange.Action.REMOVE
				|| !AccessPermissionEnum.isOwner(validation.getLevelId())) {
			return;
		}
		if (validation.getGivenEndDate() != null) {
			validation.block(PermissionProblem.ErrorCode.AUTHOR_END_DATE, "An Author's access never ends, so "
					+ validation.getChange().getSubject().describe() + " cannot be given an end date");
			return;
		}
		Integer currentLevelId = validation.getCurrentLevelId();
		boolean becomesOwner = currentLevelId == null || !AccessPermissionEnum.isOwner(currentLevelId);
		if (becomesOwner) {
			// with no end date of its own and none kept, the change writes that the
			// access never ends
			validation.setKeepsEndDate(false);
		}
	}

	/**
	 * Whether the person has a Direct Limit on the model that the user may not
	 * change, since only owners set usage limits. The user then cannot take that
	 * person's access away or shorten it.
	 *
	 * @param target     the project, engine, insight or team the changes are on
	 * @param allowed    what the user may change on the target
	 * @param validation the change being checked or saved, which keeps what was
	 *                   read about it and why it is blocked
	 * @param limits     the usage limits defined on the engine now, or null on any
	 *                   other target
	 * @return whether the person's grant on a model has a usage limit, rules or
	 *         Unlimited, that the user may not change. Ending or shortening the
	 *         grant would take the limit away with it.
	 */
	private static boolean hasLimitOnlyOwnersChange(PermissionTargetResource target, PermissionAllowedChanges allowed,
			PermissionChangeValidation validation, EngineUsageLimits limits) {
		if (limits == null || !limits.isModel() || allowed.canChangeModelLimits()) {
			return false;
		}
		return limits.hasDirectLimit(validation.getSubjectId(), validation.getSubjectType());
	}

	/**
	 * Whether a change moves the end date of a person with a Direct Limit earlier
	 * than it is now, when the user may not change that limit.
	 *
	 * @param target     the project, engine, insight or team the changes are on
	 * @param allowed    what the user may change on the target
	 * @param validation the change being checked or saved, which keeps what was
	 *                   read about it and why it is blocked
	 * @param limits     the usage limits defined on the engine now, or null on any
	 *                   other target
	 * @return whether a change gives a person whose usage limit the user may not
	 *         change an end date earlier than the one they have, so their grant,
	 *         and its limit, would end sooner. Dropping the end date, or moving it
	 *         later, keeps the limit for as long or longer.
	 */
	private static boolean shortensLimitedAccess(PermissionTargetResource target, PermissionAllowedChanges allowed,
			PermissionChangeValidation validation, EngineUsageLimits limits) {
		if (validation.getGivenEndDate() == null || !hasLimitOnlyOwnersChange(target, allowed, validation, limits)) {
			return false;
		}
		OffsetDateTime current = validation.getCurrentEndDate();
		// Access that never ends now is shortened by any end date
		return current == null || validation.getEndDateAfterChange().isBefore(current);
	}

	/**
	 * Validates a change to a team's access to a project, an engine or an insight,
	 * and blocks it when it cannot be made:
	 * <ul>
	 * <li>{@code NO_PERMISSION}: the user is not an owner of the target, directly
	 * or through a team.</li>
	 * <li>An add: {@code SUBJECT_MISSING} when the team is not registered and the
	 * options check that; {@code ALREADY_HAS_ACCESS}.</li>
	 * <li>A change: {@code NO_ACCESS} when the team has none to change;
	 * {@code SAME_LEVEL} when it has the level already, the change leaves its end
	 * date alone and the options refuse that.</li>
	 * <li>An add or a change: {@code AUTHOR_END_DATE} when it gives a team with
	 * Author access an end date ({@link #enforceNoEndDateForAuthor}).</li>
	 * <li>A removal: {@code NO_ACCESS} when the team has none to take away.</li>
	 * <li>On an engine, the team limit the change leaves
	 * ({@link #validateGrantUsageLimit}): {@code INVALID_USAGE_LIMIT} when it
	 * cannot be defined there.</li>
	 * </ul>
	 * Access that has ended counts as {@link #readCurrentAccess} says.
	 *
	 * @param target     the project, engine, insight or team the changes are on
	 * @param allowed    what the user may change on the target
	 * @param validation the change being checked or saved, which keeps what was
	 *                   read about it and why it is blocked
	 * @param options    how the changes are checked and saved
	 * @param limits     on an engine, the usage limits defined on it now; null on
	 *                   any other target
	 */
	private static void validateTeamChange(PermissionTargetResource target, PermissionAllowedChanges allowed,
			PermissionChangeValidation validation, PermissionBatchOptions options, EngineUsageLimits limits) {
		PermissionSubject subject = validation.getChange().getSubject();

		// Step 1: may the user change which teams have access here? Only owners can,
		// directly or through a team.
		if (!allowed.canChangeTeams()) {
			validation.block(PermissionProblem.ErrorCode.NO_PERMISSION, allowed.getTeamsReason());
			return;
		}

		// Step 2: what access does the team have now? It is read from the team's rows
		// on the target.
		Integer currentLevelId = readCurrentAccess(validation,
				readTeamStoredAccess(target, validation.getSubjectId(), validation.getSubjectType()));

		// Step 3: can the change be made, given that level?
		switch (validation.getChange().getAction()) {
		case ADD:
			// an add needs a team that exists, when the options check that, and that
			// has no access yet
			if (options.checksTeamExists() && !AdminSecurityGroupUtils.getUncheckedInstance()
					.groupExists(validation.getSubjectId(), validation.getSubjectType())) {
				validation.block(PermissionProblem.ErrorCode.SUBJECT_MISSING, subject.describe() + " does not exist");
			} else if (currentLevelId != null) {
				validation.block(PermissionProblem.ErrorCode.ALREADY_HAS_ACCESS,
						subject.describe() + " already has access");
			}
			break;
		case CHANGE:
			// a change needs a team that has access to change. When the options refuse a
			// change that would leave everything as it is, it also needs another level
			// or an end date, a blank one that removes the team's included
			if (currentLevelId == null) {
				validation.block(PermissionProblem.ErrorCode.NO_ACCESS,
						subject.describe() + " no longer has access to change");
			} else if (options.rejectsSameLevel() && validation.keepsEndDate() && !validation.keepsLevel()
					&& currentLevelId.equals(validation.getLevelId())) {
				validation.block(PermissionProblem.ErrorCode.SAME_LEVEL,
						subject.describe() + " already has this level");
			}
			break;
		case REMOVE:
			// a removal needs a team that has access to take away
			if (currentLevelId == null) {
				validation.block(PermissionProblem.ErrorCode.NO_ACCESS,
						subject.describe() + " no longer has access to remove");
			}
			break;
		}

		// Step 4: does the team have Author access after the change? Then it has no end
		// date.
		enforceNoEndDateForAuthor(validation);

		// Step 5: on an engine, what team limit does the change leave? Only owners
		// change teams' access, so only owners set it.
		if (!validation.isBlocked() && limits != null) {
			validateGrantUsageLimit(target, allowed, validation, options, limits);
		}
	}

	/**
	 * Validates a change to the permission an engine or a project gives an app, an
	 * agent or an engine, and blocks it when it cannot be made:
	 * <ul>
	 * <li>{@code NO_PERMISSION}: the user is not an owner of the engine or project,
	 * directly or through a team.</li>
	 * <li>An add: {@code ADMIN_ONLY} when only admins can give access to it and the
	 * options check that; {@code SUBJECT_MISSING} when no app, or no engine of that
	 * catalog type, has the id; {@code ALREADY_HAS_ACCESS}.</li>
	 * <li>A change: {@code NO_ACCESS} when the grantee has none to change.</li>
	 * <li>A removal: {@code NO_ACCESS} when the grantee has none to take away.</li>
	 * <li>The App Limit or Engine Limit the change leaves
	 * ({@link #validateGrantUsageLimit}): {@code INVALID_USAGE_LIMIT} when the
	 * engine is not a model or the limit cannot be defined there.</li>
	 * </ul>
	 * Access that has ended counts as {@link #readCurrentAccess} says.
	 *
	 * @param target     the engine or project the change is on
	 * @param allowed    what the user may change on it
	 * @param validation the change, read, to block when it cannot be made
	 * @param options    how the batch is saved, which says whether adds are left to
	 *                   admins
	 * @param limits     the usage limits defined on the engine now, or null on a
	 *                   project
	 */
	private static void validateGranteeChange(PermissionTargetResource target, PermissionAllowedChanges allowed,
			PermissionChangeValidation validation, PermissionBatchOptions options, EngineUsageLimits limits) {
		PermissionSubject subject = validation.getChange().getSubject();
		// Step 1: may the user change it? Only an owner of the engine or project can,
		// and admin mode. This comes first, so anyone else is told only that
		if (!allowed.canChangeGrantees()) {
			validation.block(PermissionProblem.ErrorCode.NO_PERMISSION, allowed.getGranteesReason());
			return;
		}
		// Step 2: what does the target give the app, agent or engine now?
		// getStoredAccess reads its row, ended or not, and readCurrentAccess decides
		// whether that counts as access for this change
		EngineGrantee grantee = new EngineGrantee(validation.getSubjectId(), validation.getSubjectType());
		Integer currentLevelId = readCurrentAccess(validation,
				SecurityEngine2EngineUtils.getStoredAccess(grantee, target.getId(), isProjectTarget(target)));
		// Step 3: can the change be made, given that access?
		switch (validation.getChange().getAction()) {
		case ADD:
			// An add needs a target where the user may give access,
			// which some settings keep to admins, an app or engine that
			// exists as the type the change says, and no permission yet
			if (allowed.addsAreAdminOnly() && options.enforcesAdminOnlyAdds()) {
				validation.block(PermissionProblem.ErrorCode.ADMIN_ONLY,
						"Only admins can give apps and engines access to this " + nounFor(target));
			} else if (!granteeExists(grantee)) {
				validation.block(PermissionProblem.ErrorCode.SUBJECT_MISSING, subject.describe() + " does not exist");
			} else if (currentLevelId != null) {
				validation.block(PermissionProblem.ErrorCode.ALREADY_HAS_ACCESS,
						subject.describe() + " already has access");
			}
			break;
		case CHANGE:
			// A change needs a permission to change
			if (currentLevelId == null) {
				validation.block(PermissionProblem.ErrorCode.NO_ACCESS,
						subject.describe() + " no longer has access to change");
			}
			break;
		case REMOVE:
			// A removal needs a permission to take away
			if (currentLevelId == null) {
				validation.block(PermissionProblem.ErrorCode.NO_ACCESS,
						subject.describe() + " no longer has access to remove");
			}
			break;
		}
		// Step 4: on an engine, what App Limit or Engine Limit does the change leave,
		// and can it be defined there? limits is null on a project, which has none
		if (!validation.isBlocked() && limits != null) {
			validateGrantUsageLimit(target, allowed, validation, options, limits);
		}
	}

	/**
	 * Whether an app, or an engine of the grantee's catalog type, has the grantee's
	 * id.
	 *
	 * @param grantee the app or engine
	 * @return whether it exists as that type
	 */
	private static boolean granteeExists(EngineGrantee grantee) {
		// An app or an agent is a project
		if (grantee.isProject()) {
			return SecurityProjectUtils.projectExists(grantee.engineId());
		}
		// An engine must have the id and be of the type the change says, since the type
		// is part of who the permission is for
		if (!SecurityEngineUtils.engineExists(grantee.engineId())) {
			return false;
		}
		try {
			return SecurityEngineUtils.getEngineType(grantee.engineId()).name().equals(grantee.engineType());
		} catch (IllegalArgumentException e) {
			return false;
		}
	}

	/**
	 * Validates a change to a model's public use limit or total, and blocks it when
	 * it cannot be made:
	 * <ul>
	 * <li>{@code OWNERS_ONLY}: the user is not an owner of the model, directly or
	 * through a team.</li>
	 * <li>{@code INVALID_USAGE_LIMIT}: the engine is not a model, or the limit
	 * cannot be defined there ({@link SecurityModelUsageLimitUtils#findProblem}),
	 * such as a rule for each person on the total.</li>
	 * </ul>
	 * Making the model public is not part of it; that is still
	 * {@code setEngineGlobal}.
	 *
	 * @param target     the project, engine, insight or team the changes are on
	 * @param allowed    what the user may change on the target
	 * @param validation the change being checked or saved, which keeps what was
	 *                   read about it and why it is blocked
	 * @param limits     the usage limits defined on the engine now
	 */
	private static void validateModelLimitChange(PermissionTargetResource target, PermissionAllowedChanges allowed,
			PermissionChangeValidation validation, EngineUsageLimits limits) {
		// Step 1: may the user change it? Only the model's owners can, and admin
		// mode. This comes first, so anyone else is told only that.
		if (!allowed.canChangeModelLimits()) {
			validation.block(PermissionProblem.ErrorCode.OWNERS_ONLY, allowed.getModelLimitsReason());
			return;
		}

		// Step 2: only a model has a public use limit and a total
		if (!limits.isModel()) {
			validation.block(PermissionProblem.ErrorCode.INVALID_USAGE_LIMIT, MODEL_LIMITS_ONLY_ON_MODELS);
			return;
		}

		// Step 3: can the limit be defined there? 0 means no limit defined, so rules
		// of 0 are dropped first.
		ModelUsageLimitKey key = validation.getChange().getSubject()
				.getCategory() == PermissionSubject.SubjectCategory.PUBLIC
						? ModelUsageLimitKey.publicUse(target.getId())
						: ModelUsageLimitKey.modelTotal(target.getId());
		ModelUsageLimit limit = SecurityModelUsageLimitUtils.normalize(validation.getChange().getTo().getUsageLimit());
		String problem = SecurityModelUsageLimitUtils.findProblem(limit, key, limits.costLimitsAvailableFor(limit));
		if (problem != null) {
			validation.block(PermissionProblem.ErrorCode.INVALID_USAGE_LIMIT, problem);
			return;
		}
		// Step 4: a limit sent back as it is writes nothing, so it needs no owner to
		// write to
		ModelUsageLimit current = limits.current(key);
		validation.setCurrentUsageLimit(current);
		if (sameLimit(current, limit)) {
			validation.keepUsageLimit(current);
		} else {
			validation.setUsageLimit(limit);
			validation.setLimitKey(key);
		}
	}

	/**
	 * Reads the usage limit a change leaves on a person's, a team's, an app's or an
	 * engine's grant on an engine ({@link #readGrantUsageLimit}), and blocks the
	 * change when it cannot be made. Only a limit that changes is checked; removing
	 * a grant removes its limit.
	 * <ul>
	 * <li>{@code INVALID_USAGE_LIMIT}: the engine is not a model, or the limit
	 * cannot be defined on the grant
	 * ({@link SecurityModelUsageLimitUtils#findProblem}), such as a cost rule on a
	 * model without known prices.</li>
	 * <li>{@code OWNERS_ONLY}: a user who is not an owner leaves a limit other than
	 * the current one, at any level: only owners set usage limits. An editor's add
	 * gives no limit, and an editor's change of level keeps the limit as it is. A
	 * user who is not an owner cannot change their own grant at all
	 * ({@link #validatePersonChange}). Teams' access needs an owner already.</li>
	 * </ul>
	 * Editors set no limits, at any level, because an editor could otherwise demote
	 * another editor, set their limit, and promote them back.
	 *
	 * @param target     the project, engine, insight or team the changes are on
	 * @param allowed    what the user may change on the target
	 * @param validation the change being checked or saved, which keeps what was
	 *                   read about it and why it is blocked
	 * @param options    how the changes are checked and saved
	 * @param limits     the usage limits defined on the engine now
	 */
	private static void validateGrantUsageLimit(PermissionTargetResource target, PermissionAllowedChanges allowed,
			PermissionChangeValidation validation, PermissionBatchOptions options, EngineUsageLimits limits) {
		PermissionSubject.SubjectCategory category = validation.getChange().getSubject().getCategory();
		boolean isTeam = category == PermissionSubject.SubjectCategory.TEAM;
		boolean isGrantee = category == PermissionSubject.SubjectCategory.GRANTEE;
		ModelUsageLimitKey key = isTeam
				? ModelUsageLimitKey.team(target.getId(), validation.getSubjectId(), validation.getSubjectType())
				: isGrantee
						? ModelUsageLimitKey.grantee(target.getId(), validation.getSubjectId(),
								validation.getSubjectType())
						// a change that does not give the login type gets it from SMSS_USER when the
						// limit is written
						: ModelUsageLimitKey.direct(target.getId(), validation.getSubjectId(),
								validation.getSubjectType());
		ModelUsageLimit current = limits.current(key);
		validation.setCurrentUsageLimit(current);

		// Step 1: what limit does the change leave? A removal leaves none, since the
		// limit belongs to the grant.
		readGrantUsageLimit(validation, options, current);
		if (validation.getChange().getAction() == PermissionChange.Action.REMOVE) {
			// noting the key makes writeUsageLimit delete the limit with the grant;
			// anyone who may remove the grant may remove its limit
			if (limits.isModel()) {
				validation.setLimitKey(key);
			}
			return;
		}
		// a limit left as it is writes nothing, so it passes for anyone, before the
		// owners-only check: this is how an editor's change of level gets through.
		// On an engine that is not a model the current limit is null, so a grant that
		// gives none passes here too.
		if (validation.keepsUsageLimit() || sameLimit(current, validation.getUsageLimit())) {
			validation.keepUsageLimit(current);
			if (limits.isModel()) {
				validation.setLimitKey(key);
			}
			return;
		}

		// Step 2: only a model's grants have limits
		if (!limits.isModel()) {
			validation.block(PermissionProblem.ErrorCode.INVALID_USAGE_LIMIT,
					"Only a model's grants can have usage limits");
			return;
		}

		// Step 3: may the user set this limit? Only owners set usage limits, a
		// person's or a team's, at any level. An editor's add that gives a limit
		// ends here too, since an add has no current limit to keep, and so does an
		// editor's add over an ended grant whose limit is still defined.
		if (!allowed.canChangeModelLimits()) {
			validation.block(PermissionProblem.ErrorCode.OWNERS_ONLY, OWNERS_SET_LIMITS);
			return;
		}

		// Step 4: can the limit be defined on the grant?
		String problem = SecurityModelUsageLimitUtils.findProblem(validation.getUsageLimit(), key,
				limits.costLimitsAvailableFor(validation.getUsageLimit()));
		if (problem != null) {
			validation.block(PermissionProblem.ErrorCode.INVALID_USAGE_LIMIT, problem);
			return;
		}
		validation.setLimitKey(key);
	}

	/**
	 * Reads the usage limit an add or a change leaves on a grant, into its
	 * validation:
	 * <ol>
	 * <li>With {@link PermissionBatchOptions#keepingModelLimits()}, a change whose
	 * grant does not give its usage limit keeps the current limit as it is, such as
	 * a change of level only or a bulk row without a {@code usageLimit} key.</li>
	 * <li>Otherwise the grant's {@code usageLimit}, where null is no limit defined:
	 * the one given with {@link PermissionGrant#withUsageLimit}, which is also how
	 * one is read from JSON.</li>
	 * </ol>
	 * The limit is normalized, so rules of 0 are dropped, since 0 means no limit
	 * defined. A removal leaves no limit.
	 *
	 * @param validation the change being checked or saved, which keeps what was
	 *                   read about it and why it is blocked
	 * @param options    how the changes are checked and saved
	 * @param current    the grant's limit now, or null
	 */
	private static void readGrantUsageLimit(PermissionChangeValidation validation, PermissionBatchOptions options,
			ModelUsageLimit current) {
		PermissionChange change = validation.getChange();
		PermissionGrant to = change.getTo();
		// the limit belongs to the grant, so a removal leaves none
		if (change.getAction() == PermissionChange.Action.REMOVE || to == null) {
			validation.setUsageLimit(null);
			return;
		}
		// only a change keeps a limit; an add is for someone with no grant yet, so it
		// gives the grant's limit, or none
		if (options.keepsModelLimits() && change.getAction() == PermissionChange.Action.CHANGE
				&& !to.isUsageLimitGiven()) {
			validation.keepUsageLimit(current);
			return;
		}
		// normalized before it is compared with the current limit, so a limit whose
		// rules are all 0 is the same as no limit defined
		validation.setUsageLimit(SecurityModelUsageLimitUtils.normalize(to.getUsageLimit()));
	}

	/**
	 * Validates adding or removing a member of a custom team, or changing when
	 * their membership ends, and blocks it when it cannot be made:
	 * <ul>
	 * <li>{@code NO_PERMISSION}: the user does not manage the team; or
	 * {@code INVALID_TARGET}: the team is not a custom team, so its members come
	 * from the login provider.</li>
	 * <li>An add: {@code ALREADY_HAS_ACCESS} when the person is a member;
	 * {@code SUBJECT_MISSING} when they have no account.</li>
	 * <li>A change or a removal: {@code NO_ACCESS} when the person is not a
	 * member.</li>
	 * </ul>
	 * A membership that has ended counts as none to an add, which replaces it. A
	 * new end date and a removal still work on it, until
	 * {@link ExpiredAccessRemoval} removes it.
	 *
	 * @param target     the project, engine, insight or team the changes are on
	 * @param allowed    what the user may change on the target
	 * @param validation the change being checked or saved, which keeps what was
	 *                   read about it and why it is blocked
	 */
	private static void validateMemberChange(PermissionTargetResource target, PermissionAllowedChanges allowed,
			PermissionChangeValidation validation) {
		PermissionSubject subject = validation.getChange().getSubject();

		// Step 1: may the user change this team's members? Only a custom team has
		// members to change, and only its managers change them (any admin, in admin
		// mode). A login provider group's members come from the provider.
		if (!allowed.canChangePeople()) {
			validation.block(allowed.getPeopleCode(), allowed.getPeopleReason());
			return;
		}

		// Step 2: is the person a member now? Each of their rows on the team is a
		// membership, with the date it ends or none
		List<Timestamp> endDates = readMembershipEndDates(target.getId(), validation.getSubjectId(),
				validation.getSubjectType());
		boolean isMemberNow = endDates.stream().anyMatch(endDate -> !hasEnded(endDate));
		validation.setHasRowsToReplace(!isMemberNow && !endDates.isEmpty());

		// Step 3: can the change be made? An add needs someone who is not a member
		// now and has an account; a new end date and a removal need a membership,
		// ended or not.
		PermissionChange.Action action = validation.getChange().getAction();
		if (action == PermissionChange.Action.ADD) {
			if (isMemberNow) {
				validation.block(PermissionProblem.ErrorCode.ALREADY_HAS_ACCESS,
						subject.describe() + " is already a member");
			} else {
				validatePersonHasAccount(validation);
			}
		} else if (endDates.isEmpty()) {
			validation.block(PermissionProblem.ErrorCode.NO_ACCESS, subject.describe() + " is no longer a member to "
					+ (action == PermissionChange.Action.CHANGE ? "change" : "remove"));
		} else {
			validation.setRenewsEndedAccess(action == PermissionChange.Action.CHANGE && !isMemberNow);
		}
	}

	/**
	 * Validates adding or removing a manager of a custom team, and blocks it when
	 * it cannot be made:
	 * <ul>
	 * <li>{@code NO_PERMISSION}: the user does not manage the team; or
	 * {@code INVALID_TARGET}: the team is not a custom team, so it has no
	 * managers.</li>
	 * <li>An add: {@code ALREADY_HAS_ACCESS} when the person manages the team;
	 * {@code SUBJECT_MISSING} when they have no account.</li>
	 * <li>A removal: {@code NO_ACCESS} when the person does not manage the
	 * team.</li>
	 * </ul>
	 *
	 * @param target     the project, engine, insight or team the changes are on
	 * @param allowed    what the user may change on the target
	 * @param validation the change being checked or saved, which keeps what was
	 *                   read about it and why it is blocked
	 */
	private static void validateManagerChange(PermissionTargetResource target, PermissionAllowedChanges allowed,
			PermissionChangeValidation validation) {
		PermissionSubject subject = validation.getChange().getSubject();

		// Step 1: may the user change who manages this team? Only a custom team has
		// managers, and only its managers change them (any admin, in admin mode).
		if (!allowed.canChangePeople()) {
			validation.block(allowed.getPeopleCode(), allowed.getPeopleReason());
			return;
		}

		// Step 2: does the person manage the team now?
		boolean isManager = SecurityGroupManagerUtils.managerExists(target.getId(), validation.getSubjectId(),
				validation.getSubjectType());

		// Step 3: can the change be made? An add needs someone who does not manage
		// the team yet and has an account; a removal needs a manager.
		if (validation.getChange().getAction() == PermissionChange.Action.ADD) {
			if (isManager) {
				validation.block(PermissionProblem.ErrorCode.ALREADY_HAS_ACCESS,
						subject.describe() + " already manages this team");
			} else {
				validatePersonHasAccount(validation);
			}
		} else if (!isManager) {
			validation.block(PermissionProblem.ErrorCode.NO_ACCESS,
					subject.describe() + " no longer manages this team");
		}
	}

	/**
	 * Blocks an add as {@code SUBJECT_MISSING} when the person has no account. A
	 * person picked from the Microsoft directory gets one when the batch is saved,
	 * so they are marked for it instead. With no login type, any account with the
	 * id will do.
	 *
	 * @param validation the add, which is blocked or marked for a new account
	 */
	private static void validatePersonHasAccount(PermissionChangeValidation validation) {
		String subjectId = validation.getSubjectId();
		String subjectType = validation.getSubjectType();
		if (SecurityQueryUtils.loginExists(subjectId, subjectType)) {
			return;
		}
		if (AuthProvider.MICROSOFT.getLabel().equals(subjectType) && MicrosoftGraphUserLookup.isEnabled()) {
			validation.setNeedsDirectoryAccount(true);
			return;
		}
		validation.block(PermissionProblem.ErrorCode.SUBJECT_MISSING,
				validation.getChange().getSubject().describe() + " does not exist");
	}

	/*
	 * Current rows
	 */

	/**
	 * Reads the access each login's rows give now on a project, an engine or an
	 * insight, in one query. Rows that have ended count too, since a change writes
	 * over every row a login has. A login's rows are those with its id and its
	 * login type; a login with no login type has every row of its id.
	 *
	 * @param target the project, engine or insight
	 * @param logins the logins, each an id and a login type or null
	 * @return each login's access; a login with no row is not in the map
	 * @throws IllegalArgumentException when the rows cannot be read
	 */
	private static Map<Pair<String, String>, StoredAccess> readStoredAccessByLogin(PermissionTargetResource target,
			List<Pair<String, String>> logins) {
		Map<Pair<String, String>, StoredAccess> storedAccessByLogin = new HashMap<>();
		String table = permissionTable(target);
		if (logins.isEmpty() || table == null) {
			return storedAccessByLogin;
		}
		// The query asks by id, and one id can be in the batch with several login
		// types, so each id leads back to its logins
		Map<String, List<Pair<String, String>>> loginsById = new HashMap<>();
		for (Pair<String, String> login : logins) {
			loginsById.computeIfAbsent(login.getValue0(), id -> new ArrayList<>()).add(login);
		}
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector(table + "__USERID"));
		qs.addSelector(new QueryColumnSelector(table + "__TYPE"));
		qs.addSelector(new QueryColumnSelector(table + "__PERMISSION"));
		qs.addSelector(new QueryColumnSelector(table + "__ENDDATE"));
		CurrentPermissionLevel.filterToTarget(qs, table, target);
		qs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter(table + "__USERID", "==", new ArrayList<>(loginsById.keySet())));
		// Each row is given to the logins it belongs to: the one with its type, and one
		// with no type. StoredAccess.with joins the rows of a login that has several
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance()
				.getRawWrapper(SystemEngineRegistry.getSecurityDb(), qs)) {
			while (wrapper.hasNext()) {
				Object[] row = wrapper.next().getValues();
				String rowType = ValueUtils.toStringOrNull(row[1]);
				StoredAccess thisRow = StoredAccess.ofRow(row[2], row[3]);
				for (Pair<String, String> login : loginsById.getOrDefault(String.valueOf(row[0]), List.of())) {
					if (login.getValue1() == null || login.getValue1().equals(rowType)) {
						storedAccessByLogin.merge(login, thisRow, StoredAccess::with);
					}
				}
			}
		} catch (Exception e) {
			classLogger.error("Could not read who has access to {}", target.describe(), e);
			throw new IllegalArgumentException("Could not read who has access to " + target.describe());
		}
		return storedAccessByLogin;
	}

	/**
	 * Reads when a person's own access to a project, an engine or an insight ends,
	 * for the messages sent after a save, which may have kept the end date they
	 * had.
	 *
	 * @param target   the project, engine or insight
	 * @param userId   the person's id
	 * @param userType their login type, or null for every row of the id
	 * @return the end date in UTC, as an ISO date and time, or null when the access
	 *         never ends or they have none
	 * @throws IllegalArgumentException when the rows cannot be read
	 */
	static String readPersonEndDate(PermissionTargetResource target, String userId, String userType) {
		Pair<String, String> login = Pair.with(userId, ValueUtils.trimToNull(userType));
		StoredAccess storedAccess = readStoredAccessByLogin(target, List.of(login)).get(login);
		return storedAccess == null || storedAccess.endDate() == null ? null : storedAccess.endDate().toString();
	}

	/**
	 * Reads the access a team's rows give now on a project, an engine or an
	 * insight. Rows that have ended count too.
	 *
	 * @param target    the project, engine or insight
	 * @param groupId   the team's id
	 * @param groupType the team's type
	 * @return the team's access, or null when it has no row
	 * @throws IllegalArgumentException when the rows cannot be read
	 */
	private static StoredAccess readTeamStoredAccess(PermissionTargetResource target, String groupId,
			String groupType) {
		String table = teamPermissionTable(target);
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector(table + "__PERMISSION"));
		qs.addSelector(new QueryColumnSelector(table + "__ENDDATE"));
		CurrentPermissionLevel.filterToTarget(qs, table, target);
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(table + "__ID", "==", groupId));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(table + "__TYPE", "==", groupType));
		StoredAccess storedAccess = null;
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance()
				.getRawWrapper(SystemEngineRegistry.getSecurityDb(), qs)) {
			while (wrapper.hasNext()) {
				Object[] row = wrapper.next().getValues();
				StoredAccess thisRow = StoredAccess.ofRow(row[0], row[1]);
				storedAccess = storedAccess == null ? thisRow : storedAccess.with(thisRow);
			}
		} catch (Exception e) {
			classLogger.error("Could not read the access team {} has to {}", groupId, target.describe(), e);
			throw new IllegalArgumentException("Could not read who has access to " + target.describe());
		}
		return storedAccess;
	}

	/**
	 * Reads when each membership a person has in a custom team ends, ended or not.
	 *
	 * @param groupId  the team's id
	 * @param userId   the person's id
	 * @param userType the person's login type
	 * @return the end date of each of the person's rows on the team, null for a
	 *         membership that never ends; empty when they have none
	 * @throws IllegalArgumentException when the rows cannot be read
	 */
	private static List<Timestamp> readMembershipEndDates(String groupId, String userId, String userType) {
		try {
			return QueryExecutionUtility.queryList(SystemEngineRegistry.getSecurityDb(), SELECT_TEAM_MEMBER_END_DATES,
					ps -> {
						ps.setString(1, groupId);
						ps.setString(2, userId);
						ps.setString(3, userType);
					}, rs -> rs.getTimestamp(1));
		} catch (Exception e) {
			classLogger.error("Could not read whether {} is a member of team {}", userId, groupId, e);
			throw new IllegalArgumentException("Could not read who is in team " + groupId);
		}
	}

	/*
	 * Saving
	 */

	/**
	 * Writes one change from its validation: the rows of the permission table
	 * ({@link #writeRows}), and on a model the usage limit the change leaves
	 * ({@link #writeUsageLimit}), in the same transaction, so both are saved or
	 * neither is.
	 *
	 * @param conn       the connection of the save's transaction
	 * @param target     the project, engine, insight or team the changes are on
	 * @param validation the change being checked or saved, which keeps what was
	 *                   read about it and why it is blocked
	 * @param grantor    who the rows say gave the access, as user id and login type
	 * @param now        when the change is made, in UTC
	 * @param options    how the changes are checked and saved
	 * @throws Exception when the rows cannot be written, which rolls the whole save
	 *                   back
	 */
	private static void writeChange(Connection conn, PermissionTargetResource target,
			PermissionChangeValidation validation, Pair<String, String> grantor, Timestamp now,
			PermissionBatchOptions options) throws Exception {
		// a model's public use and total have only a usage limit
		if (isModelLimitSubject(validation.getChange().getSubject())) {
			writeUsageLimit(conn, validation, grantor, false);
			return;
		}
		PermissionChange.Action action = validation.getChange().getAction();
		// Rows with no level, or that have ended, count as no access but are still
		// there. An add takes them away first, as ExpiredAccessRemoval would, so the
		// subject has one row that starts over, with its own date added, whether or not
		// the sweep runs during the save. That date orders the teams a person's model
		// calls are billed to, and the tables of people and teams have no key that
		// would refuse a second row.
		boolean isLimitGone = false;
		if (action == PermissionChange.Action.ADD && validation.hasRowsToReplace()) {
			isLimitGone = writeRows(conn, target, PermissionChange.Action.REMOVE, validation, grantor, now,
					options) == 0;
		}
		int rowsWritten = writeRows(conn, target, action, validation, grantor, now, options);
		// The sweep can remove an ended row after this save read it, and a change then
		// finds no row. An approval, and a change that renews ended access, give the
		// subject access, so they add the row instead. Any other change finds none when
		// the access was taken away meanwhile, and does not bring it back.
		if (rowsWritten == 0 && action == PermissionChange.Action.CHANGE
				&& (options.getApprovedRequests() != null || validation.renewsEndedAccess())) {
			writeRows(conn, target, PermissionChange.Action.ADD, validation, grantor, now, options);
			isLimitGone = true;
		}
		// The sweep takes a grant's usage limit with its row, so a limit this change
		// keeps is written again when the rows it found are gone. The access would
		// otherwise come back with no limit defined.
		writeUsageLimit(conn, validation, grantor, isLimitGone);
	}

	/**
	 * Adds, changes or takes away the rows of a change's subject on the target: an
	 * app's or an engine's grant, a team's manager or member, or a team's or a
	 * person's grant. What a change keeps is left out of its update, so each row
	 * keeps its own.
	 *
	 * @param conn       the connection of the save's transaction
	 * @param target     the project, engine, insight or team the changes are on
	 * @param action     what to do to the rows, which for an add that replaces rows
	 *                   is a removal first
	 * @param validation the change being checked or saved, which keeps what was
	 *                   read about it and why it is blocked
	 * @param grantor    who the rows say gave the access, as user id and login type
	 * @param now        when the change is made, in UTC
	 * @param options    how the changes are checked and saved
	 * @return how many rows were written, 0 when a change or a removal finds none
	 * @throws Exception when the rows cannot be written, which rolls the whole save
	 *                   back
	 */
	private static int writeRows(Connection conn, PermissionTargetResource target, PermissionChange.Action action,
			PermissionChangeValidation validation, Pair<String, String> grantor, Timestamp now,
			PermissionBatchOptions options) throws Exception {
		// A change to a team itself: who manages it, or who is in it
		if (target.getResourceType() == PermissionTargetResource.TargetResourceType.TEAM_MANAGERS) {
			return writeTeamManager(conn, target.getId(), action, validation, grantor, now);
		}
		if (target.getResourceType() == PermissionTargetResource.TargetResourceType.TEAM) {
			return writeTeamMember(conn, target.getId(), action, validation, grantor, now);
		}
		// A change on a project, an engine or an insight: each kind of subject has its
		// own permission table
		return switch (validation.getChange().getSubject().getCategory()) {
		case GRANTEE -> writeGranteeGrant(conn, target, action, validation, grantor, now);
		case TEAM -> writeTeamGrant(conn, target, action, validation, grantor, now);
		default -> writePersonGrant(conn, target, action, validation, grantor, now, options);
		};
	}

	/**
	 * Adds or removes a manager of a custom team. A manager has no level and no end
	 * date, so there is nothing to change.
	 *
	 * @param conn       the connection of the save's transaction
	 * @param groupId    the team's id
	 * @param action     whether to add, change or remove
	 * @param validation the change being checked or saved, which keeps what was
	 *                   read about it and why it is blocked
	 * @param grantor    who the rows say gave the access, as user id and login type
	 * @param now        when the change is made, in UTC
	 * @return how many rows were written
	 * @throws Exception when the rows cannot be written, which rolls the whole save
	 *                   back
	 */
	private static int writeTeamManager(Connection conn, String groupId, PermissionChange.Action action,
			PermissionChangeValidation validation, Pair<String, String> grantor, Timestamp now) throws Exception {
		String userId = validation.getSubjectId();
		String userType = validation.getSubjectType();
		if (action == PermissionChange.Action.ADD) {
			return QueryExecutionUtility.executeUpdate(conn, SecurityGroupManagerUtils.INSERT_MANAGER_QUERY, ps -> {
				int i = 1;
				ps.setString(i++, groupId);
				ps.setString(i++, userId);
				ps.setString(i++, userType);
				ps.setTimestamp(i++, now);
				ps.setString(i++, grantor.getValue0());
				ps.setString(i++, grantor.getValue1());
			});
		}
		return QueryExecutionUtility.executeUpdate(conn, DELETE_TEAM_MANAGER, ps -> {
			int i = 1;
			ps.setString(i++, groupId);
			ps.setString(i++, userId);
			ps.setString(i++, userType);
		});
	}

	/**
	 * Adds or removes a member of a custom team, or changes when their membership
	 * ends. A member has no level.
	 *
	 * @param conn       the connection of the save's transaction
	 * @param groupId    the team's id
	 * @param action     whether to add, change or remove
	 * @param validation the change being checked or saved, which keeps what was
	 *                   read about it and why it is blocked
	 * @param grantor    who the rows say gave the access, as user id and login type
	 * @param now        when the change is made, in UTC
	 * @return how many rows were written
	 * @throws Exception when the rows cannot be written, which rolls the whole save
	 *                   back
	 */
	private static int writeTeamMember(Connection conn, String groupId, PermissionChange.Action action,
			PermissionChangeValidation validation, Pair<String, String> grantor, Timestamp now) throws Exception {
		String userId = validation.getSubjectId();
		String userType = validation.getSubjectType();
		if (action == PermissionChange.Action.ADD) {
			return QueryExecutionUtility.executeUpdate(conn, INSERT_TEAM_MEMBER, ps -> {
				int i = 1;
				ps.setString(i++, groupId);
				ps.setString(i++, userId);
				ps.setString(i++, userType);
				ps.setTimestamp(i++, now);
				setNullableTimestamp(ps, i++, validation.getGivenEndDate());
				ps.setString(i++, grantor.getValue0());
				ps.setString(i++, grantor.getValue1());
			});
		}
		if (action == PermissionChange.Action.CHANGE) {
			// The end date is the only thing a member has to change, and is left out of the
			// update when the change keeps it
			String endDateColumn = validation.keepsEndDate() ? "" : SET_END_DATE;
			return QueryExecutionUtility.executeUpdate(conn, UPDATE_TEAM_MEMBER + endDateColumn + WHERE_TEAM_MEMBER,
					ps -> {
						int i = 1;
						ps.setString(i++, grantor.getValue0());
						ps.setString(i++, grantor.getValue1());
						if (!validation.keepsEndDate()) {
							setNullableTimestamp(ps, i++, validation.getGivenEndDate());
						}
						ps.setString(i++, groupId);
						ps.setString(i++, userId);
						ps.setString(i++, userType);
					});
		}
		return QueryExecutionUtility.executeUpdate(conn, DELETE_TEAM_MEMBER, ps -> {
			int i = 1;
			ps.setString(i++, groupId);
			ps.setString(i++, userId);
			ps.setString(i++, userType);
		});
	}

	/**
	 * Writes a person's grant on a project, an engine or an insight for their
	 * login: adds it, changes its level, its end date or both, or takes it away.
	 *
	 * @param conn       the connection of the save's transaction
	 * @param target     the project, engine, insight or team the changes are on
	 * @param action     whether to add, change or remove
	 * @param validation the change being checked or saved, which keeps what was
	 *                   read about it and why it is blocked
	 * @param grantor    who the rows say gave the access, as user id and login type
	 * @param now        when the change is made, in UTC
	 * @param options    how the changes are checked and saved
	 * @return how many of the person's rows were written
	 * @throws Exception when the rows cannot be written, which rolls the whole save
	 *                   back
	 */
	private static int writePersonGrant(Connection conn, PermissionTargetResource target,
			PermissionChange.Action action, PermissionChangeValidation validation, Pair<String, String> grantor,
			Timestamp now, PermissionBatchOptions options) throws Exception {
		String id = target.getId();
		String projectId = target.getProjectId();
		String subjectId = validation.getSubjectId();
		String subjectType = validation.getSubjectType();
		// Ends each update and delete with the person's login type, or with the id
		// alone when no type is known
		String login = loginCondition(subjectType);
		// The three kinds of target do the same in their own table: an add inserts the
		// row, a change updates only the columns it gives (changedColumns), and a
		// removal deletes the person's rows
		switch (target.getResourceType()) {
		case PROJECT:
			if (action == PermissionChange.Action.ADD) {
				return QueryExecutionUtility.executeUpdate(conn, INSERT_PROJECT_USER, ps -> {
					int i = 1;
					ps.setString(i++, subjectId);
					setNullableString(ps, i++, subjectType);
					ps.setString(i++, id);
					ps.setInt(i++, validation.getLevelId());
					ps.setString(i++, grantor.getValue0());
					ps.setString(i++, grantor.getValue1());
					ps.setTimestamp(i++, now);
					setNullableTimestamp(ps, i++, validation.getGivenEndDate());
				});
			} else if (action == PermissionChange.Action.CHANGE) {
				return QueryExecutionUtility.executeUpdate(conn,
						UPDATE_PROJECT_USER + changedColumns(validation) + WHERE_PROJECT + login, ps -> {
							int i = 1;
							ps.setString(i++, grantor.getValue0());
							ps.setString(i++, grantor.getValue1());
							ps.setTimestamp(i++, now);
							i = bindChangedColumns(ps, i, validation);
							ps.setString(i++, id);
							bindLogin(ps, i, subjectId, subjectType);
						});
			} else {
				int removed = QueryExecutionUtility.executeUpdate(conn, DELETE_PROJECT_USER + login, ps -> {
					ps.setString(1, id);
					bindLogin(ps, 2, subjectId, subjectType);
				});
				// When the options ask for it, a person taken off the project also loses
				// their permissions on its insights, in the same transaction. An add that
				// replaces their row gives them access, so it takes nothing else away
				if (options.removesInsightPermissions()
						&& validation.getChange().getAction() == PermissionChange.Action.REMOVE) {
					QueryExecutionUtility.executeUpdate(conn, DELETE_PROJECT_USER_INSIGHTS + login, ps -> {
						ps.setString(1, id);
						bindLogin(ps, 2, subjectId, subjectType);
					});
				}
				return removed;
			}
		case ENGINE:
			if (action == PermissionChange.Action.ADD) {
				return QueryExecutionUtility.executeUpdate(conn, INSERT_ENGINE_USER, ps -> {
					int i = 1;
					ps.setString(i++, subjectId);
					setNullableString(ps, i++, subjectType);
					ps.setString(i++, id);
					ps.setInt(i++, validation.getLevelId());
					ps.setString(i++, grantor.getValue0());
					ps.setString(i++, grantor.getValue1());
					ps.setTimestamp(i++, now);
					setNullableTimestamp(ps, i++, validation.getGivenEndDate());
				});
			} else if (action == PermissionChange.Action.CHANGE) {
				return QueryExecutionUtility.executeUpdate(conn,
						UPDATE_ENGINE_USER + changedColumns(validation) + WHERE_ENGINE + login, ps -> {
							int i = 1;
							ps.setString(i++, grantor.getValue0());
							ps.setString(i++, grantor.getValue1());
							ps.setTimestamp(i++, now);
							i = bindChangedColumns(ps, i, validation);
							ps.setString(i++, id);
							bindLogin(ps, i, subjectId, subjectType);
						});
			} else {
				return QueryExecutionUtility.executeUpdate(conn, DELETE_ENGINE_USER + login, ps -> {
					ps.setString(1, id);
					bindLogin(ps, 2, subjectId, subjectType);
				});
			}
		case INSIGHT:
			if (action == PermissionChange.Action.ADD) {
				return QueryExecutionUtility.executeUpdate(conn, INSERT_INSIGHT_USER, ps -> {
					int i = 1;
					ps.setString(i++, subjectId);
					setNullableString(ps, i++, subjectType);
					ps.setString(i++, projectId);
					ps.setString(i++, id);
					ps.setInt(i++, validation.getLevelId());
					ps.setString(i++, grantor.getValue0());
					ps.setString(i++, grantor.getValue1());
					ps.setTimestamp(i++, now);
					setNullableTimestamp(ps, i++, validation.getGivenEndDate());
				});
			} else if (action == PermissionChange.Action.CHANGE) {
				return QueryExecutionUtility.executeUpdate(conn,
						UPDATE_INSIGHT_USER + changedColumns(validation) + WHERE_INSIGHT + login, ps -> {
							int i = 1;
							ps.setString(i++, grantor.getValue0());
							ps.setString(i++, grantor.getValue1());
							ps.setTimestamp(i++, now);
							i = bindChangedColumns(ps, i, validation);
							ps.setString(i++, projectId);
							ps.setString(i++, id);
							bindLogin(ps, i, subjectId, subjectType);
						});
			} else {
				return QueryExecutionUtility.executeUpdate(conn, DELETE_INSIGHT_USER + login, ps -> {
					ps.setString(1, projectId);
					ps.setString(2, id);
					bindLogin(ps, 3, subjectId, subjectType);
				});
			}
		default:
			return 0;
		}
	}

	/**
	 * Writes a team's grant on a project, an engine or an insight: adds it, changes
	 * its level, its end date or both, or takes it away.
	 *
	 * @param conn       the connection of the save's transaction
	 * @param target     the project, engine, insight or team the changes are on
	 * @param action     whether to add, change or remove
	 * @param validation the change being checked or saved, which keeps what was
	 *                   read about it and why it is blocked
	 * @param grantor    who the rows say gave the access, as user id and login type
	 * @param now        when the change is made, in UTC
	 * @return how many of the team's rows were written
	 * @throws Exception when the rows cannot be written, which rolls the whole save
	 *                   back
	 */
	private static int writeTeamGrant(Connection conn, PermissionTargetResource target, PermissionChange.Action action,
			PermissionChangeValidation validation, Pair<String, String> grantor, Timestamp now) throws Exception {
		String groupId = validation.getSubjectId();
		String groupType = validation.getSubjectType();
		boolean isInsight = target.getResourceType() == PermissionTargetResource.TargetResourceType.INSIGHT;
		// The statements of the target's own table; what each one does is the same for
		// a project, an engine and an insight
		String insert = target.getResourceType() == PermissionTargetResource.TargetResourceType.PROJECT
				? INSERT_PROJECT_GROUP
				: target.getResourceType() == PermissionTargetResource.TargetResourceType.ENGINE ? INSERT_ENGINE_GROUP
						: INSERT_INSIGHT_GROUP;
		String update = target.getResourceType() == PermissionTargetResource.TargetResourceType.PROJECT
				? UPDATE_PROJECT_GROUP
				: target.getResourceType() == PermissionTargetResource.TargetResourceType.ENGINE ? UPDATE_ENGINE_GROUP
						: UPDATE_INSIGHT_GROUP;
		String where = target.getResourceType() == PermissionTargetResource.TargetResourceType.PROJECT
				? WHERE_PROJECT_GROUP
				: target.getResourceType() == PermissionTargetResource.TargetResourceType.ENGINE ? WHERE_ENGINE_GROUP
						: WHERE_INSIGHT_GROUP;
		String delete = target.getResourceType() == PermissionTargetResource.TargetResourceType.PROJECT
				? DELETE_PROJECT_GROUP
				: target.getResourceType() == PermissionTargetResource.TargetResourceType.ENGINE ? DELETE_ENGINE_GROUP
						: DELETE_INSIGHT_GROUP;
		String id = target.getId();
		String projectId = target.getProjectId();
		if (action == PermissionChange.Action.ADD) {
			return QueryExecutionUtility.executeUpdate(conn, insert, ps -> {
				int i = 1;
				ps.setString(i++, groupId);
				ps.setString(i++, groupType);
				// An insight is found by its project's id and its own
				if (isInsight) {
					ps.setString(i++, projectId);
				}
				ps.setString(i++, id);
				ps.setInt(i++, validation.getLevelId());
				ps.setTimestamp(i++, now);
				setNullableTimestamp(ps, i++, validation.getGivenEndDate());
				ps.setString(i++, grantor.getValue0());
				ps.setString(i++, grantor.getValue1());
			});
		} else if (action == PermissionChange.Action.CHANGE) {
			return QueryExecutionUtility.executeUpdate(conn, update + changedColumns(validation) + where, ps -> {
				int i = 1;
				ps.setString(i++, grantor.getValue0());
				ps.setString(i++, grantor.getValue1());
				ps.setTimestamp(i++, now);
				i = bindChangedColumns(ps, i, validation);
				ps.setString(i++, groupId);
				ps.setString(i++, groupType);
				if (isInsight) {
					ps.setString(i++, projectId);
				}
				ps.setString(i++, id);
			});
		} else {
			return QueryExecutionUtility.executeUpdate(conn, delete, ps -> {
				int i = 1;
				ps.setString(i++, groupId);
				ps.setString(i++, groupType);
				if (isInsight) {
					ps.setString(i++, projectId);
				}
				ps.setString(i++, id);
			});
		}
	}

	/**
	 * Writes the access an engine or a project gives an app or an engine: its one
	 * row in {@code ENGINE2ENGINEPERMISSION} is added, changed or removed. An add
	 * keeps the type of the target giving it, {@code PROJECT} for a project or an
	 * engine's catalog type read in the same transaction, and a change keeps the
	 * date the access was first given.
	 *
	 * @param conn       the connection of the save's transaction
	 * @param target     the project, engine, insight or team the changes are on
	 * @param action     whether to add, change or remove
	 * @param validation the change being checked or saved, which keeps what was
	 *                   read about it and why it is blocked
	 * @param grantor    who the rows say gave the access, as user id and login type
	 * @param now        when the change is made, in UTC
	 * @return how many rows were written
	 * @throws Exception when the rows cannot be written, which rolls the whole save
	 *                   back
	 */
	private static int writeGranteeGrant(Connection conn, PermissionTargetResource target,
			PermissionChange.Action action, PermissionChangeValidation validation, Pair<String, String> grantor,
			Timestamp now) throws Exception {
		String targetId = target.getId();
		boolean targetIsProject = isProjectTarget(target);
		String granteeId = validation.getSubjectId();
		String granteeType = validation.getSubjectType();
		if (action == PermissionChange.Action.ADD) {
			// The row keeps the type of the target too, so an engine and a project with the
			// same id stay two targets. A project's type is known; an engine's is read
			// here, on the save's own connection
			String engineType;
			if (targetIsProject) {
				engineType = PermissionSubject.PROJECT_TYPE;
			} else {
				List<String> engineTypes = QueryExecutionUtility.queryList(conn, SELECT_ENGINE_TYPE,
						ps -> ps.setString(1, targetId), rs -> rs.getString(1));
				engineType = engineTypes.isEmpty() ? null : engineTypes.get(0);
			}
			return QueryExecutionUtility.executeUpdate(conn, INSERT_ENGINE_GRANTEE, ps -> {
				int i = 1;
				ps.setString(i++, targetId);
				ps.setString(i++, engineType);
				ps.setString(i++, granteeId);
				ps.setString(i++, granteeType);
				ps.setInt(i++, validation.getLevelId());
				ps.setTimestamp(i++, now);
				setNullableTimestamp(ps, i++, validation.getGivenEndDate());
				ps.setString(i++, grantor.getValue0());
				ps.setString(i++, grantor.getValue1());
			});
		}
		// The one row this target gives this grantee. granteeTargetCondition keeps it
		// to an engine's row or a project's
		String where = WHERE_ENGINE_GRANTEE + granteeTargetCondition(targetIsProject);
		if (action == PermissionChange.Action.CHANGE) {
			return QueryExecutionUtility.executeUpdate(conn, UPDATE_ENGINE_GRANTEE + changedColumns(validation) + where,
					ps -> {
						int i = 1;
						ps.setString(i++, grantor.getValue0());
						ps.setString(i++, grantor.getValue1());
						i = bindChangedColumns(ps, i, validation);
						ps.setString(i++, targetId);
						ps.setString(i++, granteeId);
						ps.setString(i++, granteeType);
					});
		}
		return QueryExecutionUtility.executeUpdate(conn, DELETE_ENGINE_GRANTEE + where, ps -> {
			int i = 1;
			ps.setString(i++, targetId);
			ps.setString(i++, granteeId);
			ps.setString(i++, granteeType);
		});
	}

	/**
	 * The part of an update that sets what a change gives: the level and the end
	 * date, each left out when the change keeps it, so a value someone else saves
	 * meanwhile is not written over.
	 *
	 * @param validation the change, which says what it keeps
	 * @return the columns, whose values {@link #bindChangedColumns} binds
	 */
	private static String changedColumns(PermissionChangeValidation validation) {
		return (validation.keepsLevel() ? "" : SET_LEVEL) + (validation.keepsEndDate() ? "" : SET_END_DATE);
	}

	/**
	 * Binds the values of {@link #changedColumns}.
	 *
	 * @param ps         the statement to bind the values to
	 * @param index      the first parameter the columns bind
	 * @param validation the change, which has the level and end date to bind
	 * @return the parameter after the last one bound
	 * @throws SQLException when a value cannot be bound or read
	 */
	private static int bindChangedColumns(PreparedStatement ps, int index, PermissionChangeValidation validation)
			throws SQLException {
		int i = index;
		if (!validation.keepsLevel()) {
			ps.setInt(i++, validation.getLevelId());
		}
		if (!validation.keepsEndDate()) {
			setNullableTimestamp(ps, i++, validation.getGivenEndDate());
		}
		return i;
	}

	/**
	 * The condition that keeps a change or a removal of a grantee's row on its own
	 * kind of target, so a project and an engine with the same id are two targets.
	 * Rows written before the target's type was kept are an engine's.
	 *
	 * @param targetIsProject whether the target is a project
	 * @return the condition, to add after the row's other conditions
	 */
	private static String granteeTargetCondition(boolean targetIsProject) {
		return targetIsProject ? " AND ENGINETYPE='" + PermissionSubject.PROJECT_TYPE + "'"
				: " AND (ENGINETYPE IS NULL OR ENGINETYPE<>'" + PermissionSubject.PROJECT_TYPE + "')";
	}

	/**
	 * Whether what a batch changes is a project, which keeps its grants to apps and
	 * agents apart from an engine's with the same id.
	 *
	 * @param target what the batch changes
	 * @return whether it is a project
	 */
	private static boolean isProjectTarget(PermissionTargetResource target) {
		return target.getResourceType() == PermissionTargetResource.TargetResourceType.PROJECT;
	}

	/**
	 * Binds a date that can be missing, such as an end date, as a null of the
	 * column's type.
	 *
	 * @param ps    the statement to bind the values to
	 * @param index the parameter to bind
	 * @param value the date, or null
	 * @throws SQLException when a value cannot be bound or read
	 */
	private static void setNullableTimestamp(PreparedStatement ps, int index, Timestamp value) throws SQLException {
		if (value == null) {
			ps.setNull(index, Types.TIMESTAMP);
		} else {
			ps.setTimestamp(index, value);
		}
	}

	/**
	 * Binds a text that can be missing, such as a login type, as a null of the
	 * column's type.
	 *
	 * @param ps    the statement to bind the values to
	 * @param index the parameter to bind
	 * @param value the text, or null
	 * @throws SQLException when a value cannot be bound or read
	 */
	private static void setNullableString(PreparedStatement ps, int index, String value) throws SQLException {
		if (value == null) {
			ps.setNull(index, Types.VARCHAR);
		} else {
			ps.setString(index, value);
		}
	}

	/**
	 * The condition that a person permission row is one login's grant: its id and
	 * its login type. With no login type, which only the first admin is changed
	 * with before their first sign in, every row of the id.
	 *
	 * @param userType the login type, or null
	 * @return the condition, whose values {@link #bindLogin} binds
	 */
	private static String loginCondition(String userType) {
		return userType == null ? "USERID=?" : "USERID=? AND TYPE=?";
	}

	/**
	 * Binds the values of {@link #loginCondition}.
	 *
	 * @param ps       the statement to bind the values to
	 * @param index    the first parameter the condition binds
	 * @param userId   the person's id
	 * @param userType the person's login type, or null when the condition matches
	 *                 the id alone
	 * @throws SQLException when a value cannot be bound
	 */
	private static void bindLogin(PreparedStatement ps, int index, String userId, String userType) throws SQLException {
		ps.setString(index, userId);
		if (userType != null) {
			ps.setString(index + 1, userType);
		}
	}

	/**
	 * Writes the usage limit a change leaves, in the batch's transaction, through
	 * {@link SecurityModelUsageLimitUtils#setLimit}: a person's grant on a model
	 * ({@link ModelUsageLimitKey#direct}, with their login type), a team's
	 * ({@link ModelUsageLimitKey#team}), or the model's public use or total. A
	 * removed person's grant takes the limit of its login with it. A change that
	 * keeps the limit writes nothing while the limit is there, and one that is not
	 * on a model never does.
	 *
	 * <p>
	 * Nothing here marks the limits changed: {@link #save} calls
	 * {@link AccessChangeVersion#markChanged()} once the transaction has committed.
	 * </p>
	 *
	 * @param conn        the connection of the save's transaction
	 * @param validation  the change being checked or saved, which keeps what was
	 *                    read about it and why it is blocked
	 * @param by          who changes it, as user id and login type
	 * @param isLimitGone whether the grant's limit was removed with its rows after
	 *                    this save read it, so a limit the change keeps has to be
	 *                    written
	 * @throws Exception when the rows cannot be written, which rolls the whole save
	 *                   back
	 */
	private static void writeUsageLimit(Connection conn, PermissionChangeValidation validation, Pair<String, String> by,
			boolean isLimitGone) throws Exception {
		ModelUsageLimitKey key = validation.getLimitKey();
		if (key == null || (validation.keepsUsageLimit() && !isLimitGone)) {
			return;
		}
		if (key.isDirect() && validation.getChange().getAction() == PermissionChange.Action.REMOVE) {
			// the login's grant is gone, and its limit goes with it
			SecurityModelUsageLimitUtils.deleteDirectLimits(conn, key.engineId(), key.subjectId(), key.subjectType());
			return;
		}
		// replaces the owner's limit; null, as a team's removal leaves, deletes it.
		// A person's limit is kept with their login type, from SMSS_USER when the
		// change does not give one.
		SecurityModelUsageLimitUtils.setLimit(conn, key, validation.getUsageLimit(), by);
	}

	/**
	 * Sends the notifications for people given access to a project or an engine and
	 * for people whose level or end date there changed, as the options ask. Each
	 * says when the access ends. A change of level names the two levels, and one of
	 * the end date alone is an {@code END_DATE_CHANGE}; a change that leaves both
	 * as they were, such as one of the usage limit, sends none. Notifications are
	 * kept in their own database, so a failure is logged and does not undo the
	 * save.
	 *
	 * @param user       the user who made the changes, named in the notification
	 * @param validation the batch that was saved
	 * @param options    which notifications to send
	 */
	private static void sendNotifications(User user, PermissionBatchValidation validation,
			PermissionBatchOptions options) {
		PermissionTargetResource target = validation.getTarget();
		boolean isProject = target.getResourceType() == PermissionTargetResource.TargetResourceType.PROJECT;
		boolean isEngine = target.getResourceType() == PermissionTargetResource.TargetResourceType.ENGINE;
		if ((!isProject && !isEngine) || !Utility.isNotificationDatabaseEnabled()) {
			return;
		}
		String source;
		try {
			source = isProject ? NotificationConstants.APP_CATALOG
					: String.valueOf(SecurityEngineUtils.getEngineType(target.getId())).toLowerCase(Locale.ROOT);
		} catch (Exception e) {
			classLogger.warn("Could not read the type of engine {} for notifications", target.getId(), e);
			return;
		}
		for (PermissionChangeValidation change : validation.getChanges()) {
			if (change.getChange().getSubject().getCategory() != PermissionSubject.SubjectCategory.USER
					|| change.getChange().getAction() == PermissionChange.Action.REMOVE) {
				continue;
			}
			boolean isAdd = change.getChange().getAction() == PermissionChange.Action.ADD;
			if (isAdd ? !options.notifiesAdds() : !options.notifiesChanges()) {
				continue;
			}
			boolean changesLevel = !isAdd && !change.getLevelId().equals(change.getCurrentLevelId());
			boolean changesEndDate = !isAdd && change.changesEndDate();
			if (!isAdd && !changesLevel && !changesEndDate) {
				continue;
			}
			String type = isAdd ? NotificationConstants.Type.USER_ADDITION
					: changesLevel ? NotificationConstants.Type.PERMISSION_CHANGE
							: NotificationConstants.Type.END_DATE_CHANGE;
			String previous = isAdd ? null
					: AccessPermissionEnum.getLevelNameByIdOrReadOnly(change.getCurrentLevelId());
			// a blank end date tells the person theirs was removed; null says nothing,
			// since the access never ended before the change either
			OffsetDateTime endsAt = change.getEndDateAfterChange();
			String endDate = endsAt != null ? endsAt.toString() : changesEndDate ? "" : null;
			try {
				NotificationDbUtils.createNotification(user, change.getSubjectId(), change.getSubjectType(),
						target.getId(), type, source, NotificationConstants.Priority.MEDIUM, previous,
						AccessPermissionEnum.getLevelNameByIdOrReadOnly(change.getLevelId()), endDate,
						NotificationConstants.DisplaySurface.BELL);
			} catch (Exception e) {
				classLogger.warn("Could not send the access notification for {} on {}", change.getSubjectId(),
						target.describe(), e);
			}
		}
	}

	/*
	 * Current access
	 */

	/**
	 * Reads who can use a project or an engine now, or who is in or manages a
	 * custom group, in the shape batches use, with what the user may change. With
	 * {@code asAdmin}, it reads in admin mode.
	 *
	 * @param user    the user asking
	 * @param target  the project, engine, custom group's members or custom group's
	 *                managers
	 * @param asAdmin whether the user reads in admin mode
	 * @return who can use the target and what the user may change, in the shape
	 *         {@link SecurityAccessPermissionBatchUtils#getPermissions(User, PermissionTargetResource)}
	 *         describes
	 * @throws IllegalAccessException when the user cannot view the target, or
	 *                                cannot manage the group
	 * @see SecurityAccessPermissionBatchUtils#getPermissions(User,
	 *      PermissionTargetResource)
	 */
	static Map<String, Object> readPermissions(User user, PermissionTargetResource target, boolean asAdmin)
			throws IllegalAccessException {
		String reason = findMissingTargetField(target);
		if (reason != null) {
			throw new IllegalArgumentException(reason);
		}
		boolean isProject = target.getResourceType() == PermissionTargetResource.TargetResourceType.PROJECT;
		boolean isTeam = isTeamTarget(target);
		if (!isProject && !isTeam && target.getResourceType() != PermissionTargetResource.TargetResourceType.ENGINE) {
			throw new IllegalArgumentException("Only a project's, an engine's or a team's access can be read here");
		}

		// the people are read first, which checks that the user may see them
		List<Map<String, Object>> peopleRows = readPeople(user, target, null, asAdmin);
		List<Map<String, Object>> groups = isTeam ? new ArrayList<>() : readGroups(user, target, asAdmin);
		// read once for every grant; on an engine that is not a model there are none,
		// so its grants carry a null usageLimit
		EngineUsageLimits limits = target.getResourceType() == PermissionTargetResource.TargetResourceType.ENGINE
				? EngineUsageLimits.read(target.getId())
				: null;

		List<Map<String, Object>> people = new ArrayList<>();
		for (Map<String, Object> row : peopleRows) {
			Map<String, Object> person = new LinkedHashMap<>();
			person.put("subject", personSubject(row));
			person.put("access", accessOf(target, row, limits));
			people.add(person);
		}

		List<Map<String, Object>> teams = new ArrayList<>();
		for (Map<String, Object> row : groups) {
			Map<String, Object> subject = new LinkedHashMap<>();
			subject.put("category", PermissionSubject.SubjectCategory.TEAM.name());
			subject.put("id", row.get("ID"));
			subject.put("type", row.get("TYPE"));
			Map<String, Object> access = new LinkedHashMap<>();
			access.put("level", AccessPermissionEnum.getLevelNameByIdOrReadOnly(String.valueOf(row.get("PERMISSION"))));
			access.put("endDate", toIsoUtc(row.get("ENDDATE")));
			access.put("usageLimit",
					limits == null ? null
							: limits.current(ModelUsageLimitKey.team(target.getId(), String.valueOf(row.get("ID")),
									String.valueOf(row.get("TYPE")))));
			Map<String, Object> team = new LinkedHashMap<>();
			team.put("subject", subject);
			team.put("access", access);
			teams.add(team);
		}

		PermissionAllowedChanges allowed = readPermissionAllowedChanges(user, target, asAdmin);
		Map<String, Object> allowedChanges = new LinkedHashMap<>();
		allowedChanges.put("canChangePeople", allowed.canChangePeople());
		allowedChanges.put("canGiveAuthorAccess", allowed.isOwner());
		allowedChanges.put("canChangeTeams", allowed.canChangeTeams());
		allowedChanges.put("addsAreAdminOnly", allowed.addsAreAdminOnly());

		Map<String, Object> result = new LinkedHashMap<>();
		result.put("people", people);
		result.put("teams", teams);
		if (isProject || target.getResourceType() == PermissionTargetResource.TargetResourceType.ENGINE) {
			boolean canViewGrantees = canViewGrantees(user, target, asAdmin);
			allowedChanges.put("canViewGrantees", canViewGrantees);
			allowedChanges.put("canChangeGrantees", allowed.canChangeGrantees());
			result.put("grantees",
					canViewGrantees ? readGrantees(target.getId(), isProject, limits) : new ArrayList<>());
			boolean canViewReceivedPermissions = canViewReceivedPermissions(user, target, asAdmin);
			allowedChanges.put("canViewReceivedPermissions", canViewReceivedPermissions);
			result.put("receivedPermissions",
					canViewReceivedPermissions ? readReceivedPermissions(granteeOf(target)) : new ArrayList<>());
		}
		result.put("allowedPermissionChanges", allowedChanges);
		if (limits != null && limits.isModel()) {
			// a model's own limits, and what the user may change of them: limitLevels
			// is empty and canChangeModelLimits false for anyone but owners and admin
			// mode, since only they set usage limits
			String engineId = target.getId();
			allowedChanges.put("limitLevels", allowed.getLimitLevels());
			allowedChanges.put("canChangeModelLimits", allowed.canChangeModelLimits());
			Map<String, Object> publicUse = new LinkedHashMap<>();
			publicUse.put("isPublic", SecurityEngineUtils.engineIsGlobal(engineId));
			publicUse.put("usageLimit", limits.current(ModelUsageLimitKey.publicUse(engineId)));
			result.put("publicUse", publicUse);
			Map<String, Object> modelTotal = new LinkedHashMap<>();
			modelTotal.put("usageLimit", limits.current(ModelUsageLimitKey.modelTotal(engineId)));
			result.put("modelTotal", modelTotal);
			// cost rules on this model's limits need its known prices, and price is the
			// entry its cost is worked out with
			result.put("costLimitsAvailable", limits.costLimitsAvailable());
			result.put("price", ModelUsageCost.priceEntry(engineId));
		}
		return result;
	}

	/**
	 * Whether a user may see which apps and engines an engine gives a permission
	 * to: its editors and owners, and anyone in admin mode. The grantees, their
	 * levels and their App Limits and Engine Limits are not shown to someone who
	 * can only view the engine.
	 *
	 * @param user     the user reading the engine's permissions
	 * @param engineId the engine
	 * @param asAdmin  true in admin mode
	 * @return true when the user may see the engine's apps and engines
	 */
	static boolean canViewGrantees(User user, String engineId, boolean asAdmin) {
		return canViewGrantees(user, PermissionTargetResource.engine(engineId), asAdmin);
	}

	/**
	 * Whether a user may see which apps and engines an engine or a project gives a
	 * permission to: its editors and owners, and anyone in admin mode.
	 *
	 * @param user    the user reading the permissions
	 * @param target  the engine or project
	 * @param asAdmin true in admin mode
	 * @return true when the user may see its apps and engines
	 */
	static boolean canViewGrantees(User user, PermissionTargetResource target, boolean asAdmin) {
		if (asAdmin) {
			return true;
		}
		return isProjectTarget(target) ? SecurityProjectUtils.userCanEditProject(user, target.getId())
				: SecurityEngineUtils.userCanEditEngine(user, target.getId());
	}

	/**
	 * Reads the apps and engines an engine gives access to, for an app's custom
	 * reactors or another engine's own code to use, in the shape batches use: each
	 * with its subject, the grantee's id, catalog type and name (an app's display
	 * name, or an engine's, when it has one), and its subtype (an engine's subtype,
	 * or an app's project type, such as CODE), and its access, the level, the end
	 * date and on a model the App Limit or Engine Limit.
	 *
	 * @param engineId the engine
	 * @return one entry for each app and engine, ordered by catalog type and id
	 */
	static List<Map<String, Object>> readEngineGrantees(String engineId) {
		return readGrantees(engineId, false, EngineUsageLimits.read(engineId));
	}

	/**
	 * Reads the apps and engines a project gives access to, in the shape
	 * {@link #readEngineGrantees(String)} reads an engine's. A project's grants
	 * have no usage limits.
	 *
	 * @param projectId the project
	 * @return one entry for each app and engine, ordered by catalog type and id
	 */
	static List<Map<String, Object>> readProjectGrantees(String projectId) {
		return readGrantees(projectId, true, null);
	}

	/**
	 * Reads the apps, agents and engines a target gives a permission to, for
	 * {@link #readPermissions}.
	 *
	 * @param targetId        the engine or project giving the permissions
	 * @param targetIsProject whether it is a project
	 * @param limits          the usage limits defined on the engine now, or null on
	 *                        a project, which has none
	 * @return each grantee's {@code subject} and {@code access}, in the shape
	 *         batches use
	 */
	private static List<Map<String, Object>> readGrantees(String targetId, boolean targetIsProject,
			EngineUsageLimits limits) {
		List<Map<String, Object>> grantees = new ArrayList<>();
		for (Map<String, Object> row : SecurityEngine2EngineUtils.getGrantees(targetId, targetIsProject)) {
			String granteeId = String.valueOf(row.get("GRANTEEENGINEID"));
			String granteeType = String.valueOf(row.get("GRANTEEENGINETYPE"));
			boolean granteeIsProject = PermissionSubject.PROJECT_TYPE.equals(granteeType);
			Map<String, Object> subject = new LinkedHashMap<>();
			subject.put("category", PermissionSubject.SubjectCategory.GRANTEE.name());
			subject.put("id", granteeId);
			subject.put("type", granteeType);
			subject.put("name", granteeIsProject ? nameOf(row.get("PROJECTDISPLAYNAME"), row.get("PROJECTNAME"))
					: nameOf(row.get("ENGINEDISPLAYNAME"), row.get("ENGINENAME")));
			subject.put("subtype", granteeIsProject ? row.get("PROJECTTYPE") : row.get("ENGINESUBTYPE"));
			Map<String, Object> access = new LinkedHashMap<>();
			access.put("level", AccessPermissionEnum.getLevelNameByIdOrReadOnly(String.valueOf(row.get("PERMISSION"))));
			access.put("endDate", toIsoUtc(row.get("ENDDATE")));
			access.put("usageLimit", limits == null ? null
					: limits.current(ModelUsageLimitKey.grantee(targetId, granteeId, granteeType)));
			Map<String, Object> grantee = new LinkedHashMap<>();
			grantee.put("subject", subject);
			grantee.put("access", access);
			grantees.add(grantee);
		}
		return grantees;
	}

	/**
	 * Whether a user may see which engines and projects give an app, an agent or an
	 * engine a permission: the editors and owners of the app, agent or engine, and
	 * anyone in admin mode, the same people who see what it gives a permission to
	 * ({@link #canViewGrantees}).
	 *
	 * @param user    the user asking
	 * @param target  the project or engine
	 * @param asAdmin whether the user reads in admin mode
	 * @return whether the user sees the engines and projects that give the target a
	 *         permission
	 */
	static boolean canViewReceivedPermissions(User user, PermissionTargetResource target, boolean asAdmin) {
		return canViewGrantees(user, target, asAdmin);
	}

	/**
	 * The grantee a project or an engine is in {@code ENGINE2ENGINEPERMISSION}: an
	 * app for a project, and an engine with its catalog type.
	 *
	 * @param target the project or engine
	 * @return the grantee, or null for an engine the security database does not
	 *         list
	 */
	private static EngineGrantee granteeOf(PermissionTargetResource target) {
		if (target.getResourceType() == PermissionTargetResource.TargetResourceType.PROJECT) {
			return EngineGrantee.ofProject(target.getId());
		}
		try {
			return new EngineGrantee(target.getId(), SecurityEngineUtils.getEngineType(target.getId()).name());
		} catch (IllegalArgumentException e) {
			return null;
		}
	}

	/**
	 * Reads the engines and projects that give an app or an engine a permission,
	 * the other side of {@link #readEngineGrantees(String)}: each with its
	 * {@code target}, the engine or project whose Access Control holds the
	 * permission ({@code resourceType} {@code ENGINE} or {@code PROJECT}, its id,
	 * its type, {@code PROJECT} for a project, its name, the display name when it
	 * has one, and its subtype, a project's type for a project), and its
	 * {@code access}, the level, the end date and, on a model, the App Limit or
	 * Engine Limit the model gives.
	 *
	 * @param grantee the app or engine, or null for none
	 * @return one entry for each engine or project, ordered by catalog type and id
	 */
	static List<Map<String, Object>> readReceivedPermissions(EngineGrantee grantee) {
		List<Map<String, Object>> receivedPermissions = new ArrayList<>();
		if (grantee == null) {
			return receivedPermissions;
		}
		List<Map<String, Object>> rows = SecurityEngine2EngineUtils.getEnginesGivingAccessTo(grantee);
		// The limits of every model among the rows are read in one call; a project
		// or an engine that is not a model has no limit to read
		List<ModelUsageLimitKey> limitKeys = new ArrayList<>();
		for (Map<String, Object> row : rows) {
			if (IEngine.CATALOG_TYPE.MODEL.name().equals(row.get("ENGINETYPE"))) {
				limitKeys.add(ModelUsageLimitKey.grantee(String.valueOf(row.get("ENGINEID")), grantee.engineId(),
						grantee.engineType()));
			}
		}
		Map<ModelUsageLimitKey, ModelUsageLimit> limits = SecurityModelUsageLimitUtils.getLimits(limitKeys);
		for (Map<String, Object> row : rows) {
			String engineId = String.valueOf(row.get("ENGINEID"));
			boolean isProject = PermissionSubject.PROJECT_TYPE.equals(row.get("ENGINETYPE"));
			Map<String, Object> engine = new LinkedHashMap<>();
			engine.put("resourceType", isProject ? PermissionTargetResource.TargetResourceType.PROJECT.name()
					: PermissionTargetResource.TargetResourceType.ENGINE.name());
			engine.put("id", engineId);
			engine.put("type", row.get("ENGINETYPE"));
			engine.put("name", isProject ? nameOf(row.get("PROJECTDISPLAYNAME"), row.get("PROJECTNAME"))
					: nameOf(row.get("ENGINEDISPLAYNAME"), row.get("ENGINENAME")));
			engine.put("subtype", isProject ? row.get("PROJECTTYPE") : row.get("ENGINESUBTYPE"));
			Map<String, Object> access = new LinkedHashMap<>();
			access.put("level", AccessPermissionEnum.getLevelNameByIdOrReadOnly(String.valueOf(row.get("PERMISSION"))));
			access.put("endDate", toIsoUtc(row.get("ENDDATE")));
			access.put("usageLimit",
					limits.get(ModelUsageLimitKey.grantee(engineId, grantee.engineId(), grantee.engineType())));
			Map<String, Object> entry = new LinkedHashMap<>();
			entry.put("target", engine);
			entry.put("access", access);
			receivedPermissions.add(entry);
		}
		return receivedPermissions;
	}

	/**
	 * Reads every permission an engine or a project gives an app or an engine, on
	 * the engines and projects the user can edit, or on every one in admin mode,
	 * for the page that lists them all. Each entry has its {@code target} (the
	 * engine or project giving it, as {@link #readReceivedPermissions} has it), its
	 * {@code subject} (the app or engine given it, as {@link #readEngineGrantees}
	 * has it), its {@code access} (the level, the end date and, on a model, the App
	 * Limit or Engine Limit) and {@code canChange}, true for the target's owners
	 * and in admin mode.
	 *
	 * @param user    the user asking
	 * @param asAdmin true in admin mode
	 * @param query   the search, each side's kind and type, and the page
	 * @return {@code grants}, the entries of the page, by target then grantee name,
	 *         and {@code total}, how many match
	 */
	static Map<String, Object> readAllGrants(User user, boolean asAdmin, DelegatedPermissionQuery query) {
		String search = query.search() == null ? "" : query.search().trim().toLowerCase(Locale.ROOT);
		int limit = query.limit();
		int offset = query.offset();
		Map<String, Integer> levels = new HashMap<>();
		List<ListedGrant> grants = new ArrayList<>();
		for (Map<String, Object> row : SecurityEngine2EngineUtils.getAllGrants()) {
			String targetId = (String) row.get("ENGINEID");
			boolean isProject = PermissionSubject.PROJECT_TYPE.equals(row.get("ENGINETYPE"));
			Map<String, Object> target = grantTarget(row, isProject);
			Map<String, Object> subject = grantSubject(row);
			boolean isProjectGrantee = PermissionSubject.PROJECT_TYPE.equals(subject.get("type"));
			if (!DelegatedPermissionQuery.matchesKind(query.targetKind(), isProject)
					|| !DelegatedPermissionQuery.matchesKind(query.granteeKind(), isProjectGrantee)
					|| !matchesType(target, query.targetType()) || !matchesType(subject, query.granteeType())
					|| !matchesSearch(search, target, subject)) {
				continue;
			}
			// The user's level on each target is read once and reused for its other
			// grants; the key names the kind, since a project and an engine can share
			// an id
			Integer level = asAdmin ? Integer.valueOf(AccessPermissionEnum.OWNER.getId())
					: levels.computeIfAbsent((isProject ? "P:" : "E:") + targetId,
							key -> readCurrentLevelId(user, isProject ? PermissionTargetResource.project(targetId)
									: PermissionTargetResource.engine(targetId)));
			// The target's editors and owners see its grants; only owners change them
			if (level == null || !AccessPermissionEnum.canEdit(level)) {
				continue;
			}
			Map<String, Object> access = new LinkedHashMap<>();
			access.put("level", AccessPermissionEnum.getLevelNameByIdOrReadOnly(String.valueOf(row.get("PERMISSION"))));
			access.put("endDate", toIsoUtc(row.get("ENDDATE")));
			// Filled in below, for the grants of the page that are on a model
			access.put("usageLimit", null);
			grants.add(new ListedGrant(target, subject, access, AccessPermissionEnum.isOwner(level)));
		}
		grants.sort(Comparator.comparing((ListedGrant grant) -> sortName(grant.target()))
				.thenComparing(grant -> sortName(grant.subject())));
		// The page is cut from the sorted list after the offset; a limit of 0 or
		// less keeps every grant after it. Only the page's usage limits are read
		int from = Math.min(Math.max(offset, 0), grants.size());
		int to = limit > 0 ? Math.min(from + limit, grants.size()) : grants.size();
		List<ListedGrant> page = grants.subList(from, to);

		List<ModelUsageLimitKey> limitKeys = new ArrayList<>();
		for (ListedGrant grant : page) {
			if (grant.isOnModel()) {
				limitKeys.add(grant.limitKey());
			}
		}
		Map<ModelUsageLimitKey, ModelUsageLimit> limits = SecurityModelUsageLimitUtils.getLimits(limitKeys);
		List<Map<String, Object>> listed = new ArrayList<>();
		for (ListedGrant grant : page) {
			if (grant.isOnModel()) {
				grant.access().put("usageLimit", limits.get(grant.limitKey()));
			}
			Map<String, Object> entry = new LinkedHashMap<>();
			entry.put("target", grant.target());
			entry.put("subject", grant.subject());
			entry.put("access", grant.access());
			entry.put("canChange", grant.canChange());
			listed.add(entry);
		}
		Map<String, Object> result = new LinkedHashMap<>();
		result.put("grants", listed);
		result.put("total", grants.size());
		return result;
	}

	/**
	 * One permission as the page that lists them all shows it.
	 *
	 * @param target    the engine or project giving it
	 * @param subject   the app or engine given it
	 * @param access    the level, end date and usage limit
	 * @param canChange whether the user can change it
	 */
	private record ListedGrant(Map<String, Object> target, Map<String, Object> subject, Map<String, Object> access,
			boolean canChange) {

		/**
		 * Whether the permission is on a model, the only engine whose grants have a
		 * usage limit.
		 *
		 * @return whether the engine giving it is a model
		 */
		boolean isOnModel() {
			return IEngine.CATALOG_TYPE.MODEL.name().equals(target.get("type"));
		}

		/**
		 * The key of the App Limit or Engine Limit that goes with the permission.
		 *
		 * @return the key of the grantee's limit on the engine
		 */
		ModelUsageLimitKey limitKey() {
			return ModelUsageLimitKey.grantee(String.valueOf(target.get("id")), String.valueOf(subject.get("id")),
					String.valueOf(subject.get("type")));
		}
	}

	/**
	 * Reads the user's current level on a target for the page that lists every
	 * permission, treating a failed read as no access.
	 *
	 * @param user   the user asking
	 * @param target the project or engine
	 * @return the level's id, or null when the user has no access now or the rows
	 *         cannot be read
	 */
	private static Integer readCurrentLevelId(User user, PermissionTargetResource target) {
		try {
			return CurrentPermissionLevel.levelIdOf(user, target);
		} catch (IllegalArgumentException e) {
			return null;
		}
	}

	/**
	 * Describes the engine or project giving a permission, from the permission's
	 * row.
	 *
	 * @param row       a row of every permission, with the names of its target and
	 *                  its grantee
	 * @param isProject whether the target is a project
	 * @return the target's {@code resourceType}, id, type, name and subtype
	 */
	private static Map<String, Object> grantTarget(Map<String, Object> row, boolean isProject) {
		Map<String, Object> target = new LinkedHashMap<>();
		target.put("resourceType", isProject ? PermissionTargetResource.TargetResourceType.PROJECT.name()
				: PermissionTargetResource.TargetResourceType.ENGINE.name());
		target.put("id", row.get("ENGINEID"));
		// The type kept on the row or, on a row that keeps none, the target
		// engine's catalog type from its ENGINE row
		Object engineType = row.get("ENGINETYPE") != null ? row.get("ENGINETYPE") : row.get("TARGETCATALOGTYPE");
		target.put("type", isProject ? PermissionSubject.PROJECT_TYPE : engineType);
		target.put("name", isProject ? nameOf(row.get("TARGETPROJECTDISPLAYNAME"), row.get("TARGETPROJECTNAME"))
				: nameOf(row.get("TARGETENGINEDISPLAYNAME"), row.get("TARGETENGINENAME")));
		target.put("subtype", isProject ? row.get("TARGETPROJECTTYPE") : row.get("TARGETENGINESUBTYPE"));
		return target;
	}

	/**
	 * Describes the app, agent or engine given a permission, from the permission's
	 * row.
	 *
	 * @param row a row of every permission, with the names of its target and its
	 *            grantee
	 * @return the grantee's category, id, type, name and subtype
	 */
	private static Map<String, Object> grantSubject(Map<String, Object> row) {
		boolean granteeIsProject = PermissionSubject.PROJECT_TYPE.equals(row.get("GRANTEEENGINETYPE"));
		Map<String, Object> subject = new LinkedHashMap<>();
		subject.put("category", PermissionSubject.SubjectCategory.GRANTEE.name());
		subject.put("id", row.get("GRANTEEENGINEID"));
		subject.put("type", row.get("GRANTEEENGINETYPE"));
		subject.put("name",
				granteeIsProject ? nameOf(row.get("GRANTEEPROJECTDISPLAYNAME"), row.get("GRANTEEPROJECTNAME"))
						: nameOf(row.get("GRANTEEENGINEDISPLAYNAME"), row.get("GRANTEEENGINENAME")));
		subject.put("subtype", granteeIsProject ? row.get("GRANTEEPROJECTTYPE") : row.get("GRANTEEENGINESUBTYPE"));
		return subject;
	}

	/**
	 * Whether a target or a grantee is of a type a filter asks for: a project by
	 * its project type, such as SKILL, an engine by its catalog type.
	 *
	 * @param side a target or a grantee, with its type and subtype
	 * @param type the type to keep, in any case, or blank for every type
	 * @return whether it is of that type
	 */
	private static boolean matchesType(Map<String, Object> side, String type) {
		if (type == null || type.isBlank()) {
			return true;
		}
		Object sideType = PermissionSubject.PROJECT_TYPE.equals(side.get("type")) ? side.get("subtype")
				: side.get("type");
		return type.trim().equalsIgnoreCase(String.valueOf(sideType));
	}

	/**
	 * Whether a permission matches a search, by the id or name of the target giving
	 * it or of the grantee.
	 *
	 * @param query   the text to find, in lower case, or empty for everything
	 * @param target  the engine or project giving the permission
	 * @param subject the app, agent or engine given it
	 * @return whether any of the four contains the text
	 */
	private static boolean matchesSearch(String query, Map<String, Object> target, Map<String, Object> subject) {
		if (query.isEmpty()) {
			return true;
		}
		for (String value : List.of(String.valueOf(target.get("id")), String.valueOf(target.get("name")),
				String.valueOf(subject.get("id")), String.valueOf(subject.get("name")))) {
			if (value.toLowerCase(Locale.ROOT).contains(query)) {
				return true;
			}
		}
		return false;
	}

	/**
	 * The name a target or a grantee is sorted by, ignoring case.
	 *
	 * @param side a target or a grantee
	 * @return its name in lower case, or empty when it has none
	 */
	private static String sortName(Map<String, Object> side) {
		Object name = side.get("name");
		return name == null ? "" : String.valueOf(name).toLowerCase(Locale.ROOT);
	}

	/**
	 * The name to show for an engine or project: its display name when it has one.
	 *
	 * @param displayName the display name, or null
	 * @param name        the name
	 * @return the display name, or the name when the display name is blank
	 */
	private static Object nameOf(Object displayName, Object name) {
		return displayName == null || String.valueOf(displayName).isBlank() ? name : displayName;
	}

	/*
	 * Copying access
	 */

	/**
	 * Reads the people to copy into a target from a source, with the access each
	 * has on both. With {@code asAdmin}, it reads in admin mode.
	 *
	 * @param user    the user asking
	 * @param source  the project, engine, custom group's members or custom group's
	 *                managers to copy from
	 * @param target  the one being changed
	 * @param asAdmin whether the user reads in admin mode
	 * @return one row for each person, in the shape
	 *         {@link SecurityAccessPermissionBatchUtils#getPermissionsToCopy(User, PermissionTargetResource, PermissionTargetResource)}
	 *         describes
	 * @throws IllegalAccessException when the user cannot see the source's or the
	 *                                target's people
	 * @see SecurityAccessPermissionBatchUtils#getPermissionsToCopy(User,
	 *      PermissionTargetResource, PermissionTargetResource)
	 */
	static List<Map<String, Object>> readPermissionsToCopy(User user, PermissionTargetResource source,
			PermissionTargetResource target, boolean asAdmin) throws IllegalAccessException {
		String sourceReason = findMissingTargetField(source);
		String targetReason = findMissingTargetField(target);
		if (sourceReason != null || targetReason != null) {
			throw new IllegalArgumentException(sourceReason != null ? sourceReason : targetReason);
		}
		if (source.getResourceType() == PermissionTargetResource.TargetResourceType.INSIGHT
				|| target.getResourceType() == PermissionTargetResource.TargetResourceType.INSIGHT) {
			throw new IllegalArgumentException("Copying access to or from an insight is not supported yet");
		}
		// a team's members and managers can each be copied into either list of any
		// team, its own included, such as its managers into its members; managers
		// are never copied to or from a project or an engine
		boolean involvesManagers = source.getResourceType() == PermissionTargetResource.TargetResourceType.TEAM_MANAGERS
				|| target.getResourceType() == PermissionTargetResource.TargetResourceType.TEAM_MANAGERS;
		if (involvesManagers && !(isTeamTarget(source) && isTeamTarget(target))) {
			throw new IllegalArgumentException(
					"A team's managers can be copied only to or from a team's members or managers");
		}
		if (source.getResourceType() == target.getResourceType() && source.getId().equals(target.getId())) {
			throw new IllegalArgumentException("Pick a different " + nounFor(source) + " to copy from");
		}

		List<Map<String, Object>> sourceRows = readPeople(user, source, target, asAdmin);
		Map<String, Map<String, Object>> targetRows = new HashMap<>();
		for (Map<String, Object> row : readPeople(user, target, null, asAdmin)) {
			targetRows.put(personKey(row), row);
		}
		// each grant comes with its usage limit, so a copy between models can keep it
		EngineUsageLimits sourceLimits = source.getResourceType() == PermissionTargetResource.TargetResourceType.ENGINE
				? EngineUsageLimits.read(source.getId())
				: null;
		EngineUsageLimits targetLimits = target.getResourceType() == PermissionTargetResource.TargetResourceType.ENGINE
				? EngineUsageLimits.read(target.getId())
				: null;

		List<Map<String, Object>> rows = new ArrayList<>();
		for (Map<String, Object> row : sourceRows) {
			Map<String, Object> inTarget = targetRows.get(personKey(row));
			Map<String, Object> copy = new LinkedHashMap<>();
			copy.put("subject", personSubject(row));
			copy.put("source", accessOf(source, row, sourceLimits));
			copy.put("target", inTarget == null ? null : accessOf(target, inTarget, targetLimits));
			copy.put("inTarget", inTarget != null);
			rows.add(copy);
		}
		return rows;
	}

	/**
	 * Reads the people of a project or engine, or a custom group's members or
	 * managers, in one shape: the keys {@code id}, {@code type}, {@code name},
	 * {@code email}, for a project or engine {@code permission} and
	 * {@code end_date}, and for a group's members {@code end_date}, when their
	 * membership ends. Usage limits are read apart, from
	 * {@link SecurityModelUsageLimitUtils#getEngineLimits}.
	 *
	 * @param user    the user asking
	 * @param from    the project, engine, custom group's members or custom group's
	 *                managers
	 * @param context for a group's members, the project or engine whose owners and
	 *                editors may read them, or null
	 * @param asAdmin whether in admin mode, which reads without checking who asks
	 * @return the people, one map each; empty for anything else, such as an insight
	 * @throws IllegalAccessException when the user may not see its people
	 */
	static List<Map<String, Object>> readPeople(User user, PermissionTargetResource from,
			PermissionTargetResource context, boolean asAdmin) throws IllegalAccessException {
		switch (from.getResourceType()) {
		case PROJECT:
			return asAdmin ? SecurityUserProjectUtils.getProjectUsers(from.getId(), null, null, -1, -1)
					: SecurityProjectUtils.getProjectUsers(user, from.getId(), null, null, -1, -1);
		case ENGINE:
			return asAdmin ? SecurityUserEngineUtils.getEngineUsers(from.getId(), null, null, -1, -1)
					: SecurityEngineUtils.getEngineUsers(user, from.getId(), null, null, -1, -1);
		case TEAM: {
			requireCanReadMembers(user, from.getId(), context, asAdmin);
			// A member's row names the person userid and the end of their membership
			// enddate, so both are copied to id and end_date, the keys the rows of a
			// project and an engine use
			List<Map<String, Object>> people = new ArrayList<>();
			for (Map<String, Object> member : AdminSecurityGroupUtils.getUncheckedInstance()
					.getGroupMembers(from.getId(), null, -1, -1)) {
				Map<String, Object> person = new HashMap<>(member);
				person.put("id", member.get("userid"));
				person.put("end_date", member.get("enddate"));
				people.add(person);
			}
			return people;
		}
		case TEAM_MANAGERS: {
			requireCanReadManagers(user, from.getId(), asAdmin);
			List<Map<String, Object>> people = new ArrayList<>();
			for (Map<String, Object> manager : SecurityGroupManagerUtils.queryGroupManagers(from.getId())) {
				Map<String, Object> person = new HashMap<>(manager);
				person.put("id", manager.get("userid"));
				people.add(person);
			}
			return people;
		}
		default:
			return new ArrayList<>();
		}
	}

	/**
	 * The groups that have access to a project or an engine: for anyone who can
	 * view it, or for anyone in admin mode
	 *
	 * @param user    the user asking
	 * @param target  the project or engine
	 * @param asAdmin whether the user reads in admin mode
	 * @return the groups, one map each
	 * @throws IllegalAccessException when the user cannot view the project or
	 *                                engine
	 */
	static List<Map<String, Object>> readGroups(User user, PermissionTargetResource target, boolean asAdmin)
			throws IllegalAccessException {
		boolean isProject = target.getResourceType() == PermissionTargetResource.TargetResourceType.PROJECT;
		if (asAdmin) {
			return isProject ? SecurityGroupProjectUtils.queryGroupsWithAccessToProject(target.getId(), -1, -1)
					: SecurityGroupEngineUtils.queryGroupsWithAccessToEngine(target.getId(), -1, -1);
		}
		return isProject ? SecurityGroupProjectUtils.getGroupsWithAccessToProject(user, target.getId(), -1, -1)
				: SecurityGroupEngineUtils.getGroupsWithAccessToEngine(user, target.getId(), -1, -1);
	}

	/**
	 * Checks that the user may read a custom group's members: its managers, the
	 * owners of the project or engine being changed, its editors when the group can
	 * use it, or anyone in admin mode. Being an admin gives nothing outside admin
	 * mode. Who may read them is checked first, so someone who may not is told only
	 * that and cannot tell a missing team or a login provider group from a custom
	 * team.
	 *
	 * @param user    the user asking
	 * @param groupId the team's id
	 * @param context the project or engine being changed, or null for none
	 * @param asAdmin whether the user reads in admin mode
	 * @throws IllegalAccessException   when the user may not read its members
	 * @throws IllegalArgumentException when the group is not a custom group, which
	 *                                  only those who may read it are told
	 */
	private static void requireCanReadMembers(User user, String groupId, PermissionTargetResource context,
			boolean asAdmin) throws IllegalAccessException {
		String projectId = context != null
				&& context.getResourceType() == PermissionTargetResource.TargetResourceType.PROJECT ? context.getId()
						: null;
		String engineId = context != null
				&& context.getResourceType() == PermissionTargetResource.TargetResourceType.ENGINE ? context.getId()
						: null;
		boolean mayRead = asAdmin || SecurityGroupManagerUtils.userIsGroupManager(user, groupId)
				|| ((projectId != null || engineId != null)
						&& SecurityGroupManagerUtils.userCanViewGroupPeople(user, groupId, projectId, engineId));
		if (!mayRead) {
			throw new IllegalAccessException(
					"Only this team's managers, and the owners and editors of what it can use, can see its members");
		}
		if (!AdminSecurityGroupUtils.getUncheckedInstance().isCustomGroup(groupId)) {
			throw new IllegalArgumentException(
					"Team " + groupId + " is not a custom team, so its members come from the login provider");
		}
	}

	/**
	 * Checks that the user may read a custom group's managers: its managers, or
	 * anyone in admin mode. Being an admin gives nothing outside admin mode. Who
	 * may read them is checked first, as for {@link #requireCanReadMembers}.
	 *
	 * @param user    the user asking
	 * @param groupId the team's id
	 * @param asAdmin whether the user reads in admin mode
	 * @throws IllegalAccessException   when the user may not read its managers
	 * @throws IllegalArgumentException when the group is not a custom group, which
	 *                                  only those who may read it are told
	 */
	private static void requireCanReadManagers(User user, String groupId, boolean asAdmin)
			throws IllegalAccessException {
		if (!asAdmin && !SecurityGroupManagerUtils.userIsGroupManager(user, groupId)) {
			throw new IllegalAccessException("Only this team's managers can see who manages it");
		}
		if (!AdminSecurityGroupUtils.getUncheckedInstance().isCustomGroup(groupId)) {
			throw new IllegalArgumentException("Team " + groupId + " is not a custom team, so it has no managers");
		}
	}

	/**
	 * People are keyed by id and login type, on a project, an engine or a group
	 * alike.
	 *
	 * @param person a person's row, with {@code id} and {@code type}
	 * @return the key that matches the same login on another target
	 */
	private static String personKey(Map<String, Object> person) {
		return person.get("id") + ":" + person.get("type");
	}

	/**
	 * Describes a person the way a batch names the subject of a change.
	 *
	 * @param person a person's row, with id, login type, name and email
	 * @return the subject: its category, id, type, name and email
	 */
	private static Map<String, Object> personSubject(Map<String, Object> person) {
		Map<String, Object> subject = new LinkedHashMap<>();
		subject.put("category", PermissionSubject.SubjectCategory.USER.name());
		subject.put("id", person.get("id"));
		subject.put("type", person.get("type"));
		subject.put("name", person.get("name"));
		subject.put("email", person.get("email"));
		return subject;
	}

	/**
	 * What a person has on a target, in the shape a batch gives it to them there.
	 *
	 * @param target where they have it
	 * @param person their row from {@link #readPeople}
	 * @param limits the usage limits on an engine, or null for any other target
	 * @return their whole grant on a project or an engine; only the {@code endDate}
	 *         of their membership for a group's member; null for a group's manager,
	 *         who has neither a level nor an end date
	 */
	private static Map<String, Object> accessOf(PermissionTargetResource target, Map<String, Object> person,
			EngineUsageLimits limits) {
		switch (target.getResourceType()) {
		case TEAM: {
			Map<String, Object> membership = new LinkedHashMap<>();
			membership.put("endDate", toIsoUtc(person.get("end_date")));
			return membership;
		}
		case TEAM_MANAGERS:
			return null;
		default:
			return grantOf(person, directLimit(limits, person));
		}
	}

	/**
	 * Builds the access shown for a person in a read of current access or of access
	 * to copy, from their row.
	 *
	 * @param person a person's row from {@link #readPeople}
	 * @param limit  the usage limit of their grant, or null for no limit defined
	 * @return the grant in the shape batches use: {@code level}, {@code endDate}
	 *         and {@code usageLimit}
	 */
	private static Map<String, Object> grantOf(Map<String, Object> person, ModelUsageLimit limit) {
		Map<String, Object> grant = new LinkedHashMap<>();
		grant.put("level", person.get("permission"));
		grant.put("endDate", toIsoUtc(person.get("end_date")));
		grant.put("usageLimit", limit);
		return grant;
	}

	/**
	 * Looks up the Direct Limit of a person's grant on an engine, from the limits
	 * read once for the engine.
	 *
	 * @param limits the usage limits on an engine, or null for any other target
	 * @param person a person's row from {@link #readPeople}
	 * @return the usage limit of the person's grant on the engine, or null
	 */
	private static ModelUsageLimit directLimit(EngineUsageLimits limits, Map<String, Object> person) {
		return limits == null ? null
				: limits.current(ModelUsageLimitKey.direct(limits.engineId, String.valueOf(person.get("id")),
						ValueUtils.toStringOrNull(person.get("type"))));
	}

	/**
	 * End dates are stored in UTC; this writes one as an ISO date and time in UTC,
	 * which a batch can send back as it is.
	 *
	 * @param value a date as the database returns it, or null
	 * @return the date, such as {@code 2026-12-31T00:00Z}, or null
	 */
	static String toIsoUtc(Object value) {
		LocalDateTime local = null;
		if (value instanceof SemossDate date) {
			local = date.getLocalDateTime();
		} else if (value instanceof Timestamp timestamp) {
			local = timestamp.toLocalDateTime();
		} else if (value instanceof LocalDateTime dateTime) {
			local = dateTime;
		} else if (value instanceof java.util.Date date) {
			local = new Timestamp(date.getTime()).toLocalDateTime();
		} else if (value != null && !ValueUtils.isBlank(value.toString())) {
			try {
				// A date read as text has a space between the date and the time, where
				// ISO 8601 puts a T
				local = LocalDateTime.parse(value.toString().trim().replace(' ', 'T'));
			} catch (DateTimeParseException e) {
				classLogger.warn("Could not read the end date {}", value);
			}
		}
		return local == null ? null : local.atOffset(ZoneOffset.UTC).toString();
	}

	/*
	 * Small helpers
	 */

	/**
	 * Reads an access level strictly by its name, ignoring case and surrounding
	 * spaces.
	 *
	 * @param levelName the level's name, or null
	 * @return the id of an access level, or null for anything but {@code OWNER},
	 *         {@code EDIT} or {@code READ_ONLY}
	 */
	static Integer levelIdOfName(String levelName) {
		if (ValueUtils.isBlank(levelName)) {
			return null;
		}
		switch (levelName.trim().toUpperCase(Locale.ROOT)) {
		case "OWNER":
			return AccessPermissionEnum.OWNER.getId();
		case "EDIT":
			return AccessPermissionEnum.EDIT.getId();
		case "READ_ONLY":
			return AccessPermissionEnum.READ_ONLY.getId();
		default:
			return null;
		}
	}

	/**
	 * Reads an app's or engine's catalog type by its name, ignoring case and
	 * surrounding spaces.
	 *
	 * @param type the type sent with a grantee
	 * @return the catalog type's name, {@code PROJECT} for an app, or null for
	 *         anything that is not a catalog type
	 */
	static String catalogTypeOf(String type) {
		if (ValueUtils.isBlank(type)) {
			return null;
		}
		String name = type.trim().toUpperCase(Locale.ROOT);
		for (IEngine.CATALOG_TYPE catalogType : IEngine.CATALOG_TYPE.values()) {
			if (catalogType.name().equals(name)) {
				return name;
			}
		}
		return null;
	}

	/**
	 * The key that tells whether two batches change the same target. An insight's
	 * has its project's id too.
	 *
	 * @param target what a batch changes
	 * @return the key
	 */
	private static String targetKey(PermissionTargetResource target) {
		return target.getResourceType() + ":" + (target.getProjectId() == null ? "" : target.getProjectId() + ":")
				+ target.getId();
	}

	/**
	 * The key that tells whether two changes in a batch are for the same subject: a
	 * team, a grantee or a person by their id and type, and a model's public use or
	 * total by its category, since a model has one of each.
	 *
	 * @param target     what the batch changes
	 * @param validation a change whose subject has been read
	 * @return the key
	 */
	private static String subjectKey(PermissionTargetResource target, PermissionChangeValidation validation) {
		PermissionSubject subject = validation.getChange().getSubject();
		if (isModelLimitSubject(subject)) {
			// a model has one public use and one total
			return subject.getCategory().name();
		}
		if (subject.getCategory() == PermissionSubject.SubjectCategory.TEAM) {
			return "TEAM:" + validation.getSubjectId() + ":" + validation.getSubjectType();
		}
		if (subject.getCategory() == PermissionSubject.SubjectCategory.GRANTEE) {
			return "GRANTEE:" + validation.getSubjectType() + ":" + validation.getSubjectId();
		}
		return "USER:" + validation.getSubjectId() + ":" + validation.getSubjectType();
	}

	/**
	 * Whether the target is a custom group's members or managers rather than a
	 * project, an engine or an insight.
	 *
	 * @param target what a batch changes
	 * @return whether the target is a custom group's members or managers, whose
	 *         people have a login type and no access level
	 */
	private static boolean isTeamTarget(PermissionTargetResource target) {
		return target.getResourceType() == PermissionTargetResource.TargetResourceType.TEAM
				|| target.getResourceType() == PermissionTargetResource.TargetResourceType.TEAM_MANAGERS;
	}

	/**
	 * What to call a target in a message, such as "project" or "team".
	 *
	 * @param target what a batch changes, or null
	 * @return the word for its type, or "resource" when it has none
	 */
	private static String nounFor(PermissionTargetResource target) {
		if (target == null || target.getResourceType() == null) {
			return "resource";
		}
		return isTeamTarget(target) ? "team" : target.getResourceType().name().toLowerCase(Locale.ROOT);
	}

	/**
	 * Whether the subject of a change is a model's public use or its total, rather
	 * than a person or a team.
	 *
	 * @param subject the subject of a change, or null
	 * @return whether the subject is a model's public use or total, whose changes
	 *         set only a usage limit
	 */
	private static boolean isModelLimitSubject(PermissionSubject subject) {
		return subject != null && (subject.getCategory() == PermissionSubject.SubjectCategory.PUBLIC
				|| subject.getCategory() == PermissionSubject.SubjectCategory.MODEL);
	}

	/**
	 * Whether an engine's type in the security database is a model, so its grants
	 * can have usage limits.
	 *
	 * @param engineId an engine
	 * @return whether it is a model; false for an engine that does not exist
	 */
	static boolean isModelEngine(String engineId) {
		try {
			return SecurityEngineUtils.getEngineType(engineId) == IEngine.CATALOG_TYPE.MODEL;
		} catch (IllegalArgumentException e) {
			return false;
		}
	}

	/**
	 * Whether two usage limits are the same, so a change that sends back the
	 * current limit writes nothing.
	 *
	 * @param a a usage limit, or null for no limit defined
	 * @param b another usage limit, or null for no limit defined
	 * @return whether two usage limits say the same: both no limit defined, both
	 *         Unlimited, or the same rules in any order
	 */
	static boolean sameLimit(ModelUsageLimit a, ModelUsageLimit b) {
		if (a == null || b == null) {
			return a == b;
		}
		return a.isUnlimited() == b.isUnlimited() && ruleKeys(a).equals(ruleKeys(b));
	}

	/**
	 * Writes a limit's rules as text, so two limits can be compared whatever the
	 * order of their rules.
	 *
	 * @param limit a usage limit with rules
	 * @return one text for each rule, sorted
	 */
	private static List<String> ruleKeys(ModelUsageLimit limit) {
		List<String> keys = new ArrayList<>();
		for (ModelUsageLimitRule rule : limit.getRules()) {
			keys.add(rule.getMetric() + ":" + rule.getWindow() + ":" + rule.getWindowLength() + ":" + rule.getCounts()
					+ ":" + rule.getAmount());
		}
		// Sorted, so two limits with the same rules in another order compare equal
		Collections.sort(keys);
		return keys;
	}

	/**
	 * What is read once about an engine's usage limits, for a batch or a read:
	 * whether the engine is a model, the limits defined on it now, and, only when a
	 * cost rule needs it, whether it has known prices. A batch reads it before
	 * anything is written, so every change is compared with the limits as they
	 * were.
	 */
	private static final class EngineUsageLimits {
		private final String engineId;
		private final boolean isModel;
		private final Map<ModelUsageLimitKey, ModelUsageLimit> current;
		private Boolean costLimitsAvailable;

		/**
		 * Keeps what was read about an engine's usage limits; {@link #read} reads it.
		 *
		 * @param engineId the engine
		 * @param isModel  whether the engine is a model
		 * @param current  the usage limits defined on it now, by key
		 */
		private EngineUsageLimits(String engineId, boolean isModel, Map<ModelUsageLimitKey, ModelUsageLimit> current) {
			this.engineId = engineId;
			this.isModel = isModel;
			this.current = current;
		}

		/**
		 * Reads, once for a batch or a read, whether an engine is a model and the usage
		 * limits defined on it now.
		 *
		 * @param engineId the engine
		 * @return what is known about its usage limits; an engine that is not a model,
		 *         or does not exist, has none
		 */
		static EngineUsageLimits read(String engineId) {
			boolean isModel = isModelEngine(engineId);
			return new EngineUsageLimits(engineId, isModel,
					isModel ? SecurityModelUsageLimitUtils.getEngineLimits(engineId) : Map.of());
		}

		/**
		 * Whether the engine is a model, the only engine that has usage limits.
		 *
		 * @return whether it is a model
		 */
		boolean isModel() {
			return isModel;
		}

		/**
		 * The usage limit defined now on the engine for one key: a person's grant, a
		 * team's grant, public use or the total.
		 *
		 * @param key which limit on the engine
		 * @return its limit now, or null for no limit defined. A person's grant is
		 *         matched on its login type as
		 *         {@link SecurityModelUsageLimitUtils#findDirectLimit} matches it.
		 */
		ModelUsageLimit current(ModelUsageLimitKey key) {
			if (key.isDirect()) {
				return SecurityModelUsageLimitUtils.findDirectLimit(current, key.engineId(), key.subjectId(),
						key.subjectType());
			}
			return current.get(key);
		}

		/**
		 * Whether a login has a Direct Limit on the engine: one kept with its login
		 * type.
		 *
		 * @param userId   a person's user id
		 * @param userType the login type, or null to match a limit of the id under any
		 *                 login type
		 * @return whether the login's grant on the engine has a limit defined, which
		 *         goes when the grant does
		 */
		boolean hasDirectLimit(String userId, String userType) {
			for (ModelUsageLimitKey key : current.keySet()) {
				if (key.isDirect() && userId.equals(key.subjectId())
						&& (userType == null || userType.equals(key.subjectType()))) {
					return true;
				}
			}
			return false;
		}

		/**
		 * Cost is worked out from a model's prices, so a cost rule on a model's grant,
		 * public use or total needs them. Limits across all models are not set here;
		 * their cost rules count only the models with known prices.
		 *
		 * @return whether the model has known prices, so its limits can count cost
		 */
		boolean costLimitsAvailable() {
			if (costLimitsAvailable == null) {
				costLimitsAvailable = isModel && ModelUsageCost.hasKnownPrices(engineId);
			}
			return costLimitsAvailable;
		}

		/**
		 * Whether a limit can be defined as far as cost is concerned: only a limit with
		 * a cost rule needs the model's known prices.
		 *
		 * @param limit a limit to check
		 * @return {@link #costLimitsAvailable()} when the limit has a cost rule, so the
		 *         prices are read only then; true otherwise
		 */
		boolean costLimitsAvailableFor(ModelUsageLimit limit) {
			if (limit != null) {
				for (ModelUsageLimitRule rule : limit.getRules()) {
					if (rule != null && rule.getMetric() == ModelUsageLimitRule.Metric.COST) {
						return costLimitsAvailable();
					}
				}
			}
			return true;
		}
	}
}
