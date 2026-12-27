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

import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.AccessPermissionEnum;
import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.auth.access.PermissionTargetResource;
import prerna.auth.access.PermissionTargetResource.TargetResourceType;
import prerna.auth.access.UserAccess;
import prerna.engine.api.IRawSelectWrapper;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.filters.AndQueryFilter;
import prerna.query.querystruct.filters.IQueryFilter;
import prerna.query.querystruct.filters.OrQueryFilter;
import prerna.query.querystruct.filters.SimpleQueryFilter;
import prerna.query.querystruct.joins.SubqueryRelationship;
import prerna.query.querystruct.selectors.QueryColumnSelector;
import prerna.query.querystruct.selectors.QueryFunctionHelper;
import prerna.query.querystruct.selectors.QueryFunctionSelector;
import prerna.rdf.engine.wrappers.WrapperManager;
import prerna.sablecc2.om.PixelDataType;
import prerna.util.SystemEngineRegistry;
import prerna.util.Utility;

/**
 * The one definition of a user's access level on a project, an engine or an
 * insight now: the highest level among the grants in effect, given to them
 * directly or to a team they are in. The permissions of a batch's user, the
 * {@code userCanEdit*} and {@code userIsOwner} checks of
 * {@link SecurityProjectUtils}, {@link SecurityEngineUtils} and
 * {@link SecurityInsightUtils}, the team part of their {@code userCanView*}
 * checks ({@link #teamLevelOf}), the access {@link UserAccess} reports, and the
 * admin reads of another person's access on every project or engine
 * ({@link #currentLevelByResourceId} and {@link #joinCurrentLevels}) all read
 * it, so they always agree. Reading it changes nothing: grants that have ended
 * are left out, not removed.
 */
final class CurrentPermissionLevel {

	private static final Logger classLogger = LogManager.getLogger(CurrentPermissionLevel.class);

	/**
	 * A user's level on a project, an engine or an insight, and the team whose
	 * grant gives it.
	 *
	 * @param levelId  the level's id
	 * @param teamId   the team whose grant gives the level, or null when it is the
	 *                 user's own
	 * @param teamType that team's type, or null
	 */
	record LevelAndTeam(int levelId, String teamId, String teamType) {
	}

	/**
	 * The permission tables of one kind of resource: the grants given to people,
	 * the grants given to teams, and the column both keep the resource's id in.
	 *
	 * @param userTable the grants given to people, such as {@code ENGINEPERMISSION}
	 * @param teamTable the grants given to teams, such as
	 *                  {@code GROUPENGINEPERMISSION}
	 * @param idColumn  the resource's id column in both, such as {@code ENGINEID}
	 */
	private record GrantTables(String userTable, String teamTable, String idColumn) {

		/**
		 * The permission tables of a project, an engine or an insight.
		 *
		 * @param type the kind of resource
		 * @return its tables, or null for a kind that has no level, such as a team
		 */
		private static GrantTables of(TargetResourceType type) {
			return switch (type) {
			case PROJECT -> new GrantTables("PROJECTPERMISSION", "GROUPPROJECTPERMISSION", "PROJECTID");
			case ENGINE -> new GrantTables("ENGINEPERMISSION", "GROUPENGINEPERMISSION", "ENGINEID");
			case INSIGHT -> new GrantTables("USERINSIGHTPERMISSION", "GROUPINSIGHTPERMISSION", "INSIGHTID");
			default -> null;
			};
		}
	}

	private CurrentPermissionLevel() {

	}

	/**
	 * Whether the user's current level on the target, from {@link #levelIdOf}, is
	 * at least editor, as the {@code userCanEdit*} checks read it.
	 *
	 * @param user   the signed in user, or null for none
	 * @param target the project, engine or insight
	 * @return whether the user is an editor or an owner of the target now; false
	 *         when the rows cannot be read
	 */
	static boolean canEdit(User user, PermissionTargetResource target) {
		Integer level = levelIdOfOrNullOnError(user, target);
		return level != null && AccessPermissionEnum.canEdit(level);
	}

	/**
	 * Whether the user's current level on the target, from {@link #levelIdOf}, is
	 * owner, as the {@code userIsOwner} checks read it.
	 *
	 * @param user   the signed in user, or null for none
	 * @param target the project, engine or insight
	 * @return whether the user is an owner of the target now; false when the rows
	 *         cannot be read
	 */
	static boolean isOwner(User user, PermissionTargetResource target) {
		Integer level = levelIdOfOrNullOnError(user, target);
		return level != null && AccessPermissionEnum.isOwner(level);
	}

	/**
	 * Reads the user's current level on the target, treating a failed read as no
	 * access.
	 *
	 * @param user   the signed in user, or null for none
	 * @param target the project, engine or insight
	 * @return {@link #levelIdOf}, or null when the rows cannot be read, which is
	 *         logged
	 */
	static Integer levelIdOfOrNullOnError(User user, PermissionTargetResource target) {
		try {
			return levelIdOf(user, target);
		} catch (IllegalArgumentException e) {
			return null;
		}
	}

	/**
	 * Reads the user's current level on the target and the team whose grant gives
	 * it, treating a failed read as no access.
	 *
	 * @param user   the signed in user, or null for none
	 * @param target the project, engine or insight
	 * @return {@link #levelAndTeamOf}, or null when the rows cannot be read, which
	 *         is logged
	 */
	static LevelAndTeam levelAndTeamOfOrNullOnError(User user, PermissionTargetResource target) {
		try {
			return levelAndTeamOf(user, target);
		} catch (IllegalArgumentException e) {
			return null;
		}
	}

	/**
	 * Reads the user's highest level on a project, an engine or an insight from the
	 * grants in effect now: their own, and those of the login provider groups and
	 * custom teams they are in. A grant, or a membership of a custom team, that has
	 * ended does not count, and neither does a row with no level. On an insight, an
	 * owner of its project is an owner of the insight.
	 *
	 * @param user   the signed in user, or null for none
	 * @param target the project, engine or insight
	 * @return the level's id, or null when the user has no access now
	 * @throws IllegalArgumentException when the rows cannot be read
	 */
	static Integer levelIdOf(User user, PermissionTargetResource target) {
		LevelAndTeam level = levelAndTeamOf(user, target);
		return level == null ? null : level.levelId();
	}

	/**
	 * Reads the user's level on the target as {@link #levelIdOf} does, and the team
	 * whose grant gives it when a team's grant is higher than the user's own. On an
	 * insight whose project the user owns, the level is the project's, from the
	 * user or the team that owns the project.
	 *
	 * @param user   the signed in user, or null for none
	 * @param target the project, engine or insight
	 * @return the level and its team, or null when the user has no access now
	 * @throws IllegalArgumentException when the rows cannot be read
	 */
	static LevelAndTeam levelAndTeamOf(User user, PermissionTargetResource target) {
		if (user == null) {
			return null;
		}
		// An owner of an insight's project owns the insight, so the project's level
		// is returned without reading the insight's own rows
		if (target.getResourceType() == TargetResourceType.INSIGHT) {
			LevelAndTeam projectLevel = levelAndTeamOf(user, PermissionTargetResource.project(target.getProjectId()));
			if (projectLevel != null && AccessPermissionEnum.isOwner(projectLevel.levelId())) {
				return projectLevel;
			}
		}
		GrantTables tables = GrantTables.of(target.getResourceType());
		if (tables == null) {
			return null;
		}

		// The user's own grants, on every login they are signed in with.
		// currentLevelsQuery asks for the target's rows that have a level and have not
		// ended, getUserGrantsFilter keeps the user's, and readHighestLevelId gives the
		// highest level among them, or null for none
		SelectQueryStruct ownLevels = currentLevelsQuery(tables.userTable(), target);
		ownLevels.addExplicitFilter(AbstractSecurityUtils.getUserGrantsFilter(user, tables.userTable()));
		Integer own = readHighestLevelId(ownLevels, target);

		// The higher of the user's own level and their teams' counts, and their own
		// when the two are equal
		return levelInEffect(own, teamLevelOf(user, target));
	}

	/**
	 * Reads the highest level the teams a user is in now give them on a project, an
	 * engine or an insight, from the grants in effect given to those teams. The
	 * user's own grants are not counted, and on an insight neither is the level on
	 * its project.
	 *
	 * @param user   the signed in user, or null for none
	 * @param target the project, engine or insight
	 * @return the level and the team that gives it, or null when none of the user's
	 *         teams has access now
	 * @throws IllegalArgumentException when the rows cannot be read
	 */
	static LevelAndTeam teamLevelOf(User user, PermissionTargetResource target) {
		GrantTables tables = GrantTables.of(target.getResourceType());
		if (user == null || tables == null) {
			return null;
		}
		// currentTeamsFilter keeps the rows of the login provider groups and custom
		// teams the user is in, and gives null when they are in none, so there is
		// nothing to read
		IQueryFilter teams = currentTeamsFilter(user, tables.teamTable());
		if (teams == null) {
			return null;
		}
		// currentLevelsQuery asks for the target's rows that have a level and have not
		// ended, and each row is read with the team it belongs to
		SelectQueryStruct teamLevels = currentLevelsQuery(tables.teamTable(), target);
		teamLevels.addSelector(new QueryColumnSelector(tables.teamTable() + "__ID"));
		teamLevels.addSelector(new QueryColumnSelector(tables.teamTable() + "__TYPE"));
		teamLevels.addExplicitFilter(teams);
		return readHighestLevelAndTeam(teamLevels, target);
	}

	/**
	 * Reads the level in effect on a project or an engine for a person who need not
	 * be signed in, by the rules {@link #levelAndTeamOf} reads a signed in user's
	 * with: their own grant, and the grants of the custom teams they are in now.
	 * Login provider groups are known only from a signed in session, so their
	 * grants are not counted.
	 *
	 * @param userId   the person's login id
	 * @param userType the login's type, such as {@code NATIVE}; null matches the id
	 *                 alone
	 * @param target   the project or the engine
	 * @return the level's id, or null when the person has no access now
	 * @throws IllegalArgumentException when the target is neither, or the rows
	 *                                  cannot be read
	 */
	static Integer levelIdOf(String userId, String userType, PermissionTargetResource target) {
		GrantTables tables = requireProjectOrEngineTables(target.getResourceType());
		// The person's own grants on the target that are in effect
		SelectQueryStruct ownLevels = currentLevelsQuery(tables.userTable(), target);
		ownLevels.addExplicitFilter(AbstractSecurityUtils.getLoginGrantsFilter(tables.userTable(), userId, userType));
		Integer own = readHighestLevelId(ownLevels, target);

		// The grants of the custom teams they are
		// in now, with the team each one belongs to
		SelectQueryStruct teamLevels = currentLevelsQuery(tables.teamTable(), target);
		teamLevels.addSelector(new QueryColumnSelector(tables.teamTable() + "__ID"));
		teamLevels.addSelector(new QueryColumnSelector(tables.teamTable() + "__TYPE"));
		teamLevels.addExplicitFilter(customTeamsFilter(tables.teamTable(), userId, userType));
		// The higher of the two counts
		LevelAndTeam level = levelInEffect(own, readHighestLevelAndTeam(teamLevels, target));
		return level == null ? null : level.levelId();
	}

	/**
	 * Reads a person's current level on every project or every engine they hold a
	 * grant on, by the rules {@link #levelAndTeamOf} reads one target with, for a
	 * person who need not be signed in: their own grants, and the grants of the
	 * custom teams they are in now. Login provider groups are known only from a
	 * signed in session, so their grants are not counted. Reads two queries
	 * whatever the number of projects or engines.
	 *
	 * @param type     {@link TargetResourceType#PROJECT} or
	 *                 {@link TargetResourceType#ENGINE}
	 * @param userId   the person's login id
	 * @param userType the login's type, such as {@code NATIVE}; null matches the id
	 *                 alone
	 * @return the level in effect on each project or engine id, with the team that
	 *         gives it
	 * @throws IllegalArgumentException when the type is neither, or the rows cannot
	 *                                  be read
	 */
	static Map<String, LevelAndTeam> currentLevelByResourceId(TargetResourceType type, String userId, String userType) {
		GrantTables tables = requireProjectOrEngineTables(type);
		return currentLevelByResourceId(tables,
				AbstractSecurityUtils.getLoginGrantsFilter(tables.userTable(), userId, userType),
				customTeamsFilter(tables.teamTable(), userId, userType),
				"the access of " + Utility.cleanLogString(userId), "the access of " + userId);
	}

	/**
	 * Reads the signed in user's current level on every project or every engine
	 * they hold a grant on, by the rules {@link #levelAndTeamOf} reads one target
	 * with: the grants of every login they are signed in with, and the grants of
	 * every team they are in now, login provider groups and custom teams alike.
	 * Reads at most two queries whatever the number of projects or engines.
	 *
	 * @param type {@link TargetResourceType#PROJECT} or
	 *             {@link TargetResourceType#ENGINE}
	 * @param user the signed in user
	 * @return the level in effect on each project or engine id, with the team that
	 *         gives it
	 * @throws IllegalArgumentException when the type is neither, or the rows cannot
	 *                                  be read
	 */
	static Map<String, LevelAndTeam> currentLevelByResourceId(TargetResourceType type, User user) {
		GrantTables tables = requireProjectOrEngineTables(type);
		return currentLevelByResourceId(tables, AbstractSecurityUtils.getUserGrantsFilter(user, tables.userTable()),
				currentTeamsFilter(user, tables.teamTable()), "the user's access", "your access");
	}

	/**
	 * Reads the level in effect on every project or engine for the logins and teams
	 * given, for both forms of {@code currentLevelByResourceId}.
	 *
	 * @param tables the permission tables of projects or of engines
	 * @param own    a filter on the person permission table for the logins whose
	 *               own grants count
	 * @param teams  a filter on the team permission table for the teams whose
	 *               grants count, or null for none
	 * @param logged what is read, for the log when it fails
	 * @param shown  what is read, for the error when it fails
	 * @return the level in effect on each project or engine id, with the team that
	 *         gives it
	 */
	private static Map<String, LevelAndTeam> currentLevelByResourceId(GrantTables tables, IQueryFilter own,
			IQueryFilter teams, String logged, String shown) {
		String userTable = tables.userTable();
		SelectQueryStruct ownGrants = new SelectQueryStruct();
		ownGrants.addSelector(new QueryColumnSelector(userTable + "__" + tables.idColumn()));
		ownGrants.addSelector(new QueryColumnSelector(userTable + "__PERMISSION"));
		ownGrants.addExplicitFilter(own);
		filterToGrantsInEffect(ownGrants, userTable);

		// Each resource keeps the highest level of the person's own grants and,
		// apart, the highest of their teams' grants with the team that holds it
		Map<String, Integer> ownLevels = new HashMap<>();
		readRows(ownGrants, logged, shown, values -> ownLevels.compute(String.valueOf(values[0]),
				(id, best) -> keepHigherLevelId(best, values[1])));
		Map<String, LevelAndTeam> teamLevels = new HashMap<>();
		if (teams != null) {
			String teamTable = tables.teamTable();
			SelectQueryStruct teamGrants = new SelectQueryStruct();
			teamGrants.addSelector(new QueryColumnSelector(teamTable + "__" + tables.idColumn()));
			teamGrants.addSelector(new QueryColumnSelector(teamTable + "__PERMISSION"));
			teamGrants.addSelector(new QueryColumnSelector(teamTable + "__ID"));
			teamGrants.addSelector(new QueryColumnSelector(teamTable + "__TYPE"));
			teamGrants.addExplicitFilter(teams);
			filterToGrantsInEffect(teamGrants, teamTable);
			readRows(teamGrants, logged, shown, values -> teamLevels.compute(String.valueOf(values[0]),
					(id, best) -> keepHigherLevelAndTeam(best, values[1], values[2], values[3])));
		}

		// Every resource with a grant of either kind gets the higher of the two
		Set<String> ids = new HashSet<>(ownLevels.keySet());
		ids.addAll(teamLevels.keySet());
		Map<String, LevelAndTeam> levels = new HashMap<>();
		for (String id : ids) {
			LevelAndTeam level = levelInEffect(ownLevels.get(id), teamLevels.get(id));
			if (level != null) {
				levels.put(id, level);
			}
		}
		return levels;
	}

	/**
	 * Builds a query for the ids of every project or every engine the teams a user
	 * is in now give them access to, from the grants in effect given to those
	 * teams, for a list that leaves them out. The user's own grants are not
	 * counted.
	 *
	 * @param type {@link TargetResourceType#PROJECT} or
	 *             {@link TargetResourceType#ENGINE}
	 * @param user the signed in user
	 * @return the query, to use as a subquery on the list's id column; or null when
	 *         the user is in no team
	 * @throws IllegalArgumentException when the type is neither
	 */
	static SelectQueryStruct teamResourceIdsQuery(TargetResourceType type, User user) {
		GrantTables tables = requireProjectOrEngineTables(type);
		// currentTeamsFilter keeps the rows of the login provider groups and custom
		// teams the user is in, and gives null when they are in none
		IQueryFilter teams = currentTeamsFilter(user, tables.teamTable());
		if (teams == null) {
			return null;
		}
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector(tables.teamTable() + "__" + tables.idColumn()));
		qs.addExplicitFilter(teams);
		filterToGrantsInEffect(qs, tables.teamTable());
		return qs;
	}

	/**
	 * Left joins a person's current levels onto a query of projects or engines, by
	 * the rules {@link #currentLevelByResourceId} reads them with: the highest
	 * level of their own grants as {@code <ownAlias>__PERMISSION}, and the highest
	 * level of the custom teams they are in now as {@code <teamAlias>__PERMISSION}.
	 * Either is null on a project or engine they hold no such grant on. With
	 * {@link AbstractSecurityUtils#getEffectivePermissionFilter} they give the
	 * level in effect inside the query, so a list can be filtered and paged on it.
	 *
	 * @param qs            the query of projects or engines
	 * @param type          {@link TargetResourceType#PROJECT} or
	 *                      {@link TargetResourceType#ENGINE}
	 * @param resourceIdCol the query's project or engine id column, such as
	 *                      {@code PROJECT__PROJECTID}
	 * @param userId        the person's login id
	 * @param userType      the login's type, such as {@code NATIVE}; null matches
	 *                      the id alone
	 * @param ownAlias      the alias of the joined own grants
	 * @param teamAlias     the alias of the joined team grants
	 * @throws IllegalArgumentException when the type is neither
	 */
	static void joinCurrentLevels(SelectQueryStruct qs, TargetResourceType type, String resourceIdCol, String userId,
			String userType, String ownAlias, String teamAlias) {
		GrantTables tables = requireProjectOrEngineTables(type);
		String idColumn = tables.idColumn();

		SelectQueryStruct own = highestLevelPerResourceQuery(tables.userTable(), idColumn);
		own.addExplicitFilter(AbstractSecurityUtils.getLoginGrantsFilter(tables.userTable(), userId, userType));
		qs.addRelation(new SubqueryRelationship(own, ownAlias, "left.outer.join",
				new String[] { ownAlias + "__" + idColumn, resourceIdCol, "=" }));

		SelectQueryStruct team = highestLevelPerResourceQuery(tables.teamTable(), idColumn);
		team.addExplicitFilter(customTeamsFilter(tables.teamTable(), userId, userType));
		qs.addRelation(new SubqueryRelationship(team, teamAlias, "left.outer.join",
				new String[] { teamAlias + "__" + idColumn, resourceIdCol, "=" }));
	}

	/**
	 * The access a level in effect gives a person, and where it comes from: their
	 * own grant, a team's grant, or read only on a public project or engine they
	 * hold no grant on. Every grant gives at least read only, so a grant is
	 * reported over the resource being public. A level that is not 1, 2 or 3 counts
	 * as no grant, as {@link #canEdit} and {@link #isOwner} read it.
	 *
	 * @param levelAndTeam the level in effect and the team that gives it, or null
	 *                     for none
	 * @param isPublic     whether the resource is public, read only when there is
	 *                     no level
	 * @return the access, or null when the person has none
	 */
	static UserAccess toUserAccess(LevelAndTeam levelAndTeam, BooleanSupplier isPublic) {
		// A grant gives the access: a team's when the level
		// came with a team, otherwise the person's own
		if (levelAndTeam != null) {
			AccessPermissionEnum level = AccessPermissionEnum.getLevelByIdOrNull(levelAndTeam.levelId());
			if (level != null) {
				return levelAndTeam.teamId() == null ? UserAccess.direct(level)
						: UserAccess.team(level, levelAndTeam.teamId(), levelAndTeam.teamType());
			}
		}
		// No grant, so only a public resource gives access, and only to read. isPublic
		// is asked here and not before, since a grant makes the answer unneeded
		return isPublic.getAsBoolean() ? UserAccess.publicRead() : null;
	}

	/**
	 * The permission tables of the kinds of resource whose levels are read for
	 * every resource at once.
	 *
	 * @param type the kind of resource
	 * @return the tables of a project or an engine
	 * @throws IllegalArgumentException for any other kind, such as an insight,
	 *                                  whose level depends on its project
	 */
	private static GrantTables requireProjectOrEngineTables(TargetResourceType type) {
		if (type != TargetResourceType.PROJECT && type != TargetResourceType.ENGINE) {
			throw new IllegalArgumentException("Levels are read for every project or every engine, not every " + type);
		}
		return GrantTables.of(type);
	}

	/**
	 * The higher of a person's own level and their best team's. The team's wins
	 * only when it is higher, so the person's own grant wins a tie.
	 *
	 * @param own  the highest level of the person's own grants, or null for none
	 * @param team the highest team level and its team, or null for none
	 * @return the level in effect and the team that gives it, or null for neither
	 */
	private static LevelAndTeam levelInEffect(Integer own, LevelAndTeam team) {
		// The lower id is the higher level, so the team wins only with a lower one
		if (team != null && (own == null || team.levelId() < own)) {
			return team;
		}
		return own == null ? null : new LevelAndTeam(own, null, null);
	}

	/**
	 * Builds a query for the {@code PERMISSION} column of the target's rows in a
	 * user or group permission table.
	 *
	 * @param table  the permission table to read, of people or of teams
	 * @param target the project, engine or insight
	 * @return a query for the levels on the target in a permission table, leaving
	 *         out rows with no level and grants that have ended
	 */
	private static SelectQueryStruct currentLevelsQuery(String table, PermissionTargetResource target) {
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector(table + "__PERMISSION"));
		filterToTarget(qs, table, target);
		filterToGrantsInEffect(qs, table);
		return qs;
	}

	/**
	 * Builds a query for the highest level in a user or group permission table on
	 * each resource, from the grants in effect: the resource's id as
	 * {@code idColumn} and its highest level, the lowest id, as {@code PERMISSION}.
	 *
	 * @param table    the permission table
	 * @param idColumn its resource id column
	 * @return the query, to filter to a person or their teams
	 */
	private static SelectQueryStruct highestLevelPerResourceQuery(String table, String idColumn) {
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector(table + "__" + idColumn, idColumn));
		qs.addSelector(QueryFunctionSelector.makeFunctionSelector(QueryFunctionHelper.MIN, table + "__PERMISSION",
				"PERMISSION"));
		qs.addGroupBy(new QueryColumnSelector(table + "__" + idColumn, idColumn));
		filterToGrantsInEffect(qs, table);
		return qs;
	}

	/**
	 * Keeps a query on a user or group permission table to the grants in effect
	 * now: rows with a level whose grant has not ended. The filters that pick a
	 * person's rows, such as {@link AbstractSecurityUtils#getUserGrantsFilter},
	 * leave out ended grants too. The ones that pick their teams' rows here,
	 * {@link #currentTeamsFilter} and {@link #customTeamsFilter}, do not.
	 *
	 * @param qs    the query
	 * @param table the permission table it reads
	 */
	private static void filterToGrantsInEffect(SelectQueryStruct qs, String table) {
		qs.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter(table + "__PERMISSION", "!=", null, PixelDataType.NULL_VALUE));
		qs.addExplicitFilter(AbstractSecurityUtils.getUnexpiredFilter(table + "__ENDDATE"));
	}

	/**
	 * Keeps a query on a permission table to the target's rows: the project, the
	 * engine, or the insight in its project.
	 *
	 * @param qs     the query, which the filters are added to
	 * @param table  the permission table it reads
	 * @param target the project, engine or insight
	 */
	static void filterToTarget(SelectQueryStruct qs, String table, PermissionTargetResource target) {
		if (target.getResourceType() == PermissionTargetResource.TargetResourceType.ENGINE) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(table + "__ENGINEID", "==", target.getId()));
		} else if (target.getResourceType() == PermissionTargetResource.TargetResourceType.INSIGHT) {
			qs.addExplicitFilter(
					SimpleQueryFilter.makeColToValFilter(table + "__PROJECTID", "==", target.getProjectId()));
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(table + "__INSIGHTID", "==", target.getId()));
		} else {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(table + "__PROJECTID", "==", target.getId()));
		}
	}

	/**
	 * Builds a filter on a group permission table for the user's teams, matching
	 * each login's groups by that login's group type, and the user's custom teams
	 * by the custom group type.
	 *
	 * @param user       the signed in user
	 * @param groupTable the group permission table the filter is for
	 * @return a filter for the rows of the teams the user is in now: the groups
	 *         their logins carry, and the custom teams whose membership has not
	 *         ended; or null when they are in none
	 */
	private static IQueryFilter currentTeamsFilter(User user, String groupTable) {
		OrQueryFilter teams = new OrQueryFilter();
		boolean inAny = false;
		for (AuthProvider login : user.getLogins()) {
			AccessToken token = user.getAccessToken(login);
			Collection<String> loginGroups = token.getUserGroups();
			// A login provider group is matched with the group type of the login
			// that carries it, so a group with the same id of another type does not
			// count
			if (loginGroups != null && !loginGroups.isEmpty()) {
				AndQueryFilter loginGroup = new AndQueryFilter();
				loginGroup.addFilter(
						SimpleQueryFilter.makeColToValFilter(groupTable + "__TYPE", "==", token.getUserGroupType()));
				loginGroup.addFilter(SimpleQueryFilter.makeColToValFilter(groupTable + "__ID", "==", loginGroups));
				teams.addFilter(loginGroup);
				inAny = true;
			}
			// The custom teams this login is in now, by its id and login type, with
			// ended memberships left out
			List<String> customTeams = AdminSecurityGroupUtils.getUserCustomGroups(token);
			if (!customTeams.isEmpty()) {
				AndQueryFilter customTeam = new AndQueryFilter();
				customTeam.addFilter(SimpleQueryFilter.makeColToValFilter(groupTable + "__TYPE", "==",
						SecurityGroupManagerUtils.CUSTOM_GROUP_TYPE));
				customTeam.addFilter(SimpleQueryFilter.makeColToValFilter(groupTable + "__ID", "==", customTeams));
				teams.addFilter(customTeam);
				inAny = true;
			}
		}
		return inAny ? teams : null;
	}

	/**
	 * Builds a filter on a group permission table for the custom teams a login is
	 * in now, as {@link #currentMembershipsQuery} reads them.
	 *
	 * @param teamTable the group permission table
	 * @param userId    the login's id
	 * @param userType  the login's type; null matches the id alone
	 * @return a filter for the rows of those custom teams
	 */
	private static IQueryFilter customTeamsFilter(String teamTable, String userId, String userType) {
		AndQueryFilter customTeams = new AndQueryFilter();
		customTeams.addFilter(SimpleQueryFilter.makeColToValFilter(teamTable + "__TYPE", "==",
				SecurityGroupManagerUtils.CUSTOM_GROUP_TYPE));
		customTeams.addFilter(SimpleQueryFilter.makeColToSubQuery(teamTable + "__ID", "==",
				currentMembershipsQuery(userId, userType)));
		return customTeams;
	}

	/**
	 * Builds a query for the custom teams a login is in now: its memberships, by
	 * the login's id and type, that have not ended.
	 *
	 * @param userId   the login's id
	 * @param userType the login's type, such as {@code NATIVE}; null matches the id
	 *                 alone
	 * @return a query selecting each team's id,
	 *         {@code CUSTOMGROUPASSIGNMENT__GROUPID}
	 */
	static SelectQueryStruct currentMembershipsQuery(String userId, String userType) {
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("CUSTOMGROUPASSIGNMENT__GROUPID"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("CUSTOMGROUPASSIGNMENT__USERID", "==", userId));
		if (userType != null) {
			qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("CUSTOMGROUPASSIGNMENT__TYPE", "==", userType));
		}
		qs.addExplicitFilter(AbstractSecurityUtils.getUnexpiredFilter("CUSTOMGROUPASSIGNMENT__ENDDATE"));
		return qs;
	}

	/**
	 * Whether the user can open at least one insight of a project now: a public
	 * insight, or one given to them directly or to a login provider group or custom
	 * team they are in. A grant, or a membership of a custom team, that has ended
	 * does not count, and neither does a row with no level.
	 *
	 * @param user      the user
	 * @param projectId the project
	 * @return whether the project has an insight the user can open
	 * @throws IllegalArgumentException when the rows cannot be read
	 */
	static boolean canOpenAnInsightOf(User user, String projectId) {
		if (user == null) {
			return false;
		}
		PermissionTargetResource project = PermissionTargetResource.project(projectId);
		// Checked one source at a time, stopping at the first that gives an
		// insight: a public insight, then the user's own grants, then their teams'
		SelectQueryStruct publicInsights = new SelectQueryStruct();
		publicInsights.addSelector(new QueryColumnSelector("INSIGHT__INSIGHTID"));
		publicInsights.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("INSIGHT__PROJECTID", "==", projectId));
		publicInsights.addExplicitFilter(
				SimpleQueryFilter.makeColToValFilter("INSIGHT__GLOBAL", "==", true, PixelDataType.BOOLEAN));
		if (hasRow(publicInsights, project)) {
			return true;
		}

		SelectQueryStruct ownInsights = insightGrantsQuery("USERINSIGHTPERMISSION", projectId);
		ownInsights.addExplicitFilter(AbstractSecurityUtils.getUserGrantsFilter(user, "USERINSIGHTPERMISSION"));
		if (hasRow(ownInsights, project)) {
			return true;
		}

		IQueryFilter teams = currentTeamsFilter(user, "GROUPINSIGHTPERMISSION");
		if (teams == null) {
			return false;
		}
		SelectQueryStruct teamInsights = insightGrantsQuery("GROUPINSIGHTPERMISSION", projectId);
		teamInsights.addExplicitFilter(teams);
		return hasRow(teamInsights, project);
	}

	/**
	 * Builds a query for the insight grants in effect on any insight of a project,
	 * in a user or group insight permission table.
	 *
	 * @param table     the insight permission table to read, of people or of teams
	 * @param projectId the project
	 * @return a query for the grants, leaving out rows with no level and grants
	 *         that have ended
	 */
	private static SelectQueryStruct insightGrantsQuery(String table, String projectId) {
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector(table + "__INSIGHTID"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(table + "__PROJECTID", "==", projectId));
		filterToGrantsInEffect(qs, table);
		return qs;
	}

	/**
	 * Whether anyone has been given access to the target: a row of any level in its
	 * user or team permission table, ended or not. A project, an engine or an
	 * insight that was just created has none until its creator is made its owner.
	 *
	 * @param target the project, engine or insight
	 * @return whether the target has any permission row
	 * @throws IllegalArgumentException when the rows cannot be read
	 */
	static boolean hasAnyGrant(PermissionTargetResource target) {
		GrantTables tables = GrantTables.of(target.getResourceType());
		if (tables == null) {
			return false;
		}
		for (String table : List.of(tables.userTable(), tables.teamTable())) {
			SelectQueryStruct qs = new SelectQueryStruct();
			qs.addSelector(new QueryColumnSelector(table + "__PERMISSION"));
			filterToTarget(qs, table, target);
			if (hasRow(qs, target)) {
				return true;
			}
		}
		return false;
	}

	/**
	 * Whether a query of the user's grants finds any row.
	 *
	 * @param qs     the query, which is limited to one row
	 * @param target what the grants are on, for the message when they cannot be
	 *               read
	 * @return whether there is a row
	 */
	private static boolean hasRow(SelectQueryStruct qs, PermissionTargetResource target) {
		qs.setLimit(1);
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance()
				.getRawWrapper(SystemEngineRegistry.getSecurityDb(), qs)) {
			return wrapper.hasNext();
		} catch (Exception e) {
			classLogger.error("Could not read the user's access to {}", target.describe(), e);
			throw new IllegalArgumentException("Could not read your access to " + target.describe());
		}
	}

	/**
	 * Reads the highest level among a team permission query's rows, with the team
	 * that holds it: the first such team when several hold the same level.
	 *
	 * @param qs     a query selecting the level, the team's id and its type
	 * @param target the target, for the error
	 * @return the level and its team, or null when there are no rows
	 * @throws IllegalArgumentException when the rows cannot be read
	 */
	private static LevelAndTeam readHighestLevelAndTeam(SelectQueryStruct qs, PermissionTargetResource target) {
		LevelAndTeam[] best = new LevelAndTeam[1];
		readRows(qs, "the user's access to " + target.describe(), "your access to " + target.describe(),
				values -> best[0] = keepHigherLevelAndTeam(best[0], values[0], values[1], values[2]));
		return best[0];
	}

	/**
	 * Runs the query on the security database and keeps the highest level it reads.
	 *
	 * @param qs     a query selecting the level
	 * @param target the target, for the error
	 * @return the highest level the query reads, where a lower id is a higher
	 *         level, or null when it reads none
	 * @throws IllegalArgumentException when the rows cannot be read
	 */
	private static Integer readHighestLevelId(SelectQueryStruct qs, PermissionTargetResource target) {
		Integer[] best = new Integer[1];
		readRows(qs, "the user's access to " + target.describe(), "your access to " + target.describe(),
				values -> best[0] = keepHigherLevelId(best[0], values[0]));
		return best[0];
	}

	/**
	 * Runs a query on the security database and hands each row's values on.
	 *
	 * @param qs     the query
	 * @param logged what the query reads, for the log when it fails
	 * @param shown  what the query reads, for the error when it fails
	 * @param row    takes each row's values, in the order the query selects them
	 * @throws IllegalArgumentException when the rows cannot be read
	 */
	private static void readRows(SelectQueryStruct qs, String logged, String shown, Consumer<Object[]> row) {
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance()
				.getRawWrapper(SystemEngineRegistry.getSecurityDb(), qs)) {
			while (wrapper.hasNext()) {
				row.accept(wrapper.next().getValues());
			}
		} catch (Exception e) {
			classLogger.error("Could not read {}", logged, e);
			throw new IllegalArgumentException("Could not read " + shown);
		}
	}

	/**
	 * The higher of the best level read so far and a row's level, where a lower id
	 * is a higher level. A row with no level changes nothing.
	 *
	 * @param best  the best level so far, or null
	 * @param level the row's level
	 * @return the higher level
	 */
	private static Integer keepHigherLevelId(Integer best, Object level) {
		if (level instanceof Number number && (best == null || number.intValue() < best)) {
			return number.intValue();
		}
		return best;
	}

	/**
	 * The higher of the best team level read so far and a team row's level, with
	 * the team that holds it. The team read first keeps a tie.
	 *
	 * @param best     the best team level so far, or null
	 * @param level    the row's level
	 * @param teamId   the row's team
	 * @param teamType that team's type
	 * @return the higher team level
	 */
	private static LevelAndTeam keepHigherLevelAndTeam(LevelAndTeam best, Object level, Object teamId,
			Object teamType) {
		if (level instanceof Number number && (best == null || number.intValue() < best.levelId())) {
			return new LevelAndTeam(number.intValue(), String.valueOf(teamId), String.valueOf(teamType));
		}
		return best;
	}
}
