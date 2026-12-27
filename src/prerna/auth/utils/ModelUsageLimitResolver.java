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

import java.sql.Timestamp;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import org.javatuples.Pair;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.auth.access.EngineGrantee;
import prerna.auth.access.ModelUsageLimit;
import prerna.auth.access.ModelUsageLimitKey;
import prerna.auth.access.ModelUsageLimitPath;
import prerna.auth.access.ModelUsageLimitPath.Layer;
import prerna.auth.access.ModelUsageLimitPath.Reason;
import prerna.auth.access.ModelUsageLimitPath.State;
import prerna.auth.access.ModelUsageLimitPath.Step;
import prerna.auth.access.ModelUsageLimitPath.StepLimitType;
import prerna.engine.api.IRDBMSEngine;
import prerna.util.QueryExecutionUtility;
import prerna.util.SystemEngineRegistry;
import prerna.util.Utility;
import prerna.util.ValueUtils;

/**
 * Works out how model usage limits apply to one person on one model, without
 * looking at what is used: which ceilings there are, which sources have a limit
 * defined, and which source a call is billed to first.
 *
 * <p>
 * A person is looked up by their primary login, and their other logins' grants
 * and teams count as theirs too, the primary login's first, because access is
 * checked across all of them. The order of the sources is: the person's own
 * grant, their teams' grants (Unlimited teams first, then by when the person
 * got access through each team), the model's public use when the model is
 * public, the person's all-models default and the platform default. The first
 * one with a limit defined is billed. A grant with no limit defined passes the
 * decision on; Unlimited ends it.
 * </p>
 *
 * <p>
 * A call an app's custom reactors or another engine's own code make, when the
 * model gives that app or engine a permission, has one more source, the App
 * Limit or the Engine Limit, after the person's teams and before public use. It
 * applies to a person whose only way to the model is the app or engine, one
 * with no grant of their own and no team's grant; for anyone else the step is
 * skipped.
 * </p>
 *
 * <ul>
 * <li><b>Ceilings.</b> The model's total is the path's ceiling, and each team
 * step carries the team's total; both are checked on every call, whatever is
 * billed, Unlimited included.</li>
 * <li><b>Teams.</b> The resolver only puts the teams with a limit defined in
 * billing order. At call time the guard bills the first one with usage left and
 * moves on to the next when one has none; only when none has usage left is the
 * call refused.</li>
 * <li><b>Who.</b> {@link #personOf} is the signed in user, with every login's
 * custom teams and the login provider teams from their sign-in.
 * {@link #storedPerson} is someone looked up by id and type, with custom teams
 * only, since provider teams are known only from the person's own sign-in; a
 * path read for someone else can miss a provider team's limit.</li>
 * <li><b>Once per model.</b> {@link #resolveStored} reads the model's grants
 * and limits once for many people, as Effective Permissions needs.</li>
 * </ul>
 */
public final class ModelUsageLimitResolver {

	private static final String CUSTOM = SecurityGroupManagerUtils.CUSTOM_GROUP_TYPE;

	private ModelUsageLimitResolver() {

	}

	/**
	 * A team the person is in.
	 *
	 * @param teamId   the team id
	 * @param teamType the team's type, {@code CUSTOM} or the login provider's group
	 *                 type
	 * @param joined   when the person joined it, or null for a team from a login
	 *                 provider, whose members are not stored
	 */
	public record TeamMembership(String teamId, String teamType, Timestamp joined) {
	}

	/**
	 * Someone a limit can apply to.
	 *
	 * @param userId the primary login's id
	 * @param type   the primary login's type
	 * @param logins every login, as id and type, the primary login first
	 * @param teams  the teams of every login
	 */
	public record Person(String userId, String type, List<Pair<String, String>> logins, List<TeamMembership> teams) {

		/**
		 * Checks that the person has a primary login, listed first in their logins, so
		 * every step of their path has a login to read its limit for.
		 *
		 * @throws IllegalArgumentException when the user id is blank, or the logins do
		 *                                  not start with the primary login
		 */
		public Person {
			ValueUtils.requireNonBlank(userId, "Must define the user");
			if (logins == null || logins.isEmpty() || !Pair.with(userId, type).equals(logins.get(0))) {
				throw new IllegalArgumentException("A person's logins must start with their primary login");
			}
			logins = List.copyOf(logins);
			teams = teams == null ? List.of() : List.copyOf(teams);
		}
	}

	/**
	 * Builds the person limits apply to from the signed in user: every login, the
	 * primary login first, with each login's custom teams and the login provider
	 * teams from its sign-in.
	 *
	 * @param user the signed in user
	 * @return the user as a person limits apply to, with every login's teams
	 * @throws IllegalArgumentException for a missing user or one with no login, who
	 *                                  cannot use models
	 */
	public static Person personOf(User user) {
		if (user == null) {
			throw new IllegalArgumentException("Sign in to use models");
		}
		// Every login once, the primary one first. The order decides whose limit counts
		// when several logins have one
		Pair<String, String> primary = User.getPrimaryUserIdAndTypePair(user);
		List<Pair<String, String>> logins = new ArrayList<>();
		logins.add(primary);
		for (Pair<String, String> login : User.getUserIdAndType(user)) {
			if (!logins.contains(login)) {
				logins.add(login);
			}
		}
		List<TeamMembership> teams = new ArrayList<>();
		Set<String> seen = new HashSet<>();
		// The primary login's teams come first, then the other logins' in turn
		AuthProvider primaryLogin = user.getPrimaryLogin();
		List<AuthProvider> ordered = new ArrayList<>();
		ordered.add(primaryLogin);
		for (AuthProvider login : user.getLogins()) {
			if (login != primaryLogin) {
				ordered.add(login);
			}
		}
		for (AuthProvider login : ordered) {
			AccessToken token = user.getAccessToken(login);
			if (token == null) {
				continue;
			}
			// A login's custom teams come from the security database and its login
			// provider teams from its sign-in; a team two logins share counts once
			for (TeamMembership membership : readCustomMemberships(token.getId(), login.getLabel())) {
				if (seen.add(membership.teamType() + ":" + membership.teamId())) {
					teams.add(membership);
				}
			}
			Collection<String> providerGroups = token.getUserGroups();
			String providerGroupType = token.getUserGroupType();
			if (providerGroups != null && providerGroupType != null) {
				for (String groupId : providerGroups) {
					if (seen.add(providerGroupType + ":" + groupId)) {
						teams.add(new TeamMembership(groupId, providerGroupType, null));
					}
				}
			}
		}
		return new Person(primary.getValue0(), primary.getValue1(), logins, teams);
	}

	/**
	 * Builds the person limits apply to from a stored user id and login type, for
	 * reading the path of someone other than the signed in user.
	 *
	 * @param userId the person's user id
	 * @param type   the person's login type
	 * @return the person as stored, with their custom teams only, since the teams
	 *         from a login provider are known only from the person's own sign-in
	 */
	public static Person storedPerson(String userId, String type) {
		ValueUtils.requireNonBlank(userId, "Must define the user");
		return new Person(userId, type, List.of(Pair.with(userId, type)), readCustomMemberships(userId, type));
	}

	/**
	 * Resolves how limits apply to a person on a model: the ceilings, which sources
	 * have a limit defined, and the source billed.
	 *
	 * @param person   the person
	 * @param engineId the model
	 * @return how limits apply to the person on the model
	 */
	public static ModelUsageLimitPath resolve(Person person, String engineId) {
		return resolve(person, engineId, null);
	}

	/**
	 * Resolves how limits apply to a person on a model for a call the custom
	 * reactors of an app, or the own code of another engine, make, when the model
	 * gives that app or engine a permission. The path has one more source, the App
	 * Limit or the Engine Limit, after the person's teams and before public use. It
	 * applies to a person whose only way to the model is the app or engine: one
	 * with no grant of their own and no team's grant. For anyone else the step is
	 * skipped.
	 *
	 * @param person   the person the call runs for
	 * @param engineId the model
	 * @param grantee  the app or engine making the call, which the model gives a
	 *                 permission, or null for a call no such app or engine makes
	 * @return how limits apply to the call
	 * @throws IllegalArgumentException when the app or engine does not exist
	 */
	public static ModelUsageLimitPath resolve(Person person, String engineId, EngineGrantee grantee) {
		if (grantee != null) {
			if (grantee.isProject() && !SecurityProjectUtils.projectExists(grantee.engineId())) {
				throw new IllegalArgumentException("App " + grantee.engineId() + " does not exist");
			}
			if (!grantee.isProject() && !SecurityEngineUtils.engineExists(grantee.engineId())) {
				throw new IllegalArgumentException("Engine " + grantee.engineId() + " does not exist");
			}
		}
		return resolve(person, EngineContext.load(engineId), grantee);
	}

	/**
	 * Resolves many stored people on one model, reading the model's grants and
	 * limits once.
	 *
	 * @param engineId the model
	 * @param people   the people, as user id and login type
	 * @return each person's path, by user id and login type
	 */
	public static Map<Pair<String, String>, ModelUsageLimitPath> resolveStored(String engineId,
			Collection<Pair<String, String>> people) {
		EngineContext context = EngineContext.load(engineId);
		Map<Pair<String, String>, ModelUsageLimitPath> paths = new LinkedHashMap<>();
		for (Pair<String, String> person : people) {
			paths.put(person, resolve(storedPerson(person.getValue0(), person.getValue1()), context, null));
		}
		return paths;
	}

	/**
	 * Works out how limits apply to a person on a model from the model's grants and
	 * limits: the ceilings, each source a call could be billed to in the order they
	 * apply, and the first of them with a limit defined, which is billed.
	 *
	 * @param person  the person, with every login and team
	 * @param context the model's grants and limits
	 * @param grantee the app, agent or engine making the call with the permission
	 *                the model gives it, or null
	 * @return how limits apply to the person on the model
	 */
	private static ModelUsageLimitPath resolve(Person person, EngineContext context, EngineGrantee grantee) {
		String engineId = context.engineId;
		ModelUsageLimitPath path = new ModelUsageLimitPath(engineId, person.userId(), person.type());

		// The ceilings, which hold for every call
		// whichever source is billed: the model's total
		ModelUsageLimitKey modelTotal = ModelUsageLimitKey.modelTotal(engineId);
		Step modelTotalStep = new Step(Layer.CEILING, StepLimitType.MODEL_TOTAL, modelTotal,
				context.engineLimits.get(modelTotal));
		if (modelTotalStep.isDefined()) {
			modelTotalStep.setState(State.CHECKED);
		}
		path.addCeiling(modelTotalStep);

		// Of the person's teams, the ones the model gives access to. A team without a
		// grant on the model has no part in its limits
		List<TeamMembership> teamsWithGrant = new ArrayList<>();
		for (TeamMembership membership : person.teams()) {
			if (context.teamGrants.containsKey(teamKey(membership.teamId(), membership.teamType()))) {
				teamsWithGrant.add(membership);
			}
		}
		// The limits that are not on this model, read together in one query: the User's
		// General Limit of each login, each team's Team Total, and the General Platform
		// Limit. The model's own limits are already in context
		List<ModelUsageLimitKey> personal = new ArrayList<>();
		for (Pair<String, String> login : person.logins()) {
			personal.add(ModelUsageLimitKey.allModels(login.getValue0(), login.getValue1()));
		}
		for (TeamMembership membership : teamsWithGrant) {
			personal.add(ModelUsageLimitKey.teamTotal(membership.teamId(), membership.teamType()));
		}
		personal.add(ModelUsageLimitKey.platform());
		Map<ModelUsageLimitKey, ModelUsageLimit> personalLimits = SecurityModelUsageLimitUtils.getLimits(personal);

		// From here on, the sources a call can be billed to, in the order they apply.
		// 1. The Direct Limit: the first login, primary first, whose grant has a limit
		// defined, or else the first login with a grant
		Step direct = null;
		for (Pair<String, String> login : person.logins()) {
			if (!context.directGrants.contains(login)) {
				continue;
			}
			ModelUsageLimitKey key = ModelUsageLimitKey.direct(engineId, login.getValue0(), login.getValue1());
			Step step = new Step(Layer.SOURCE, StepLimitType.DIRECT, key, SecurityModelUsageLimitUtils
					.findDirectLimit(context.engineLimits, engineId, login.getValue0(), login.getValue1()));
			if (direct == null || (!direct.isDefined() && step.isDefined())) {
				direct = step;
			}
		}
		// No login has a grant: the step is skipped, under the primary login
		if (direct == null) {
			direct = new Step(Layer.SOURCE, StepLimitType.DIRECT,
					ModelUsageLimitKey.direct(engineId, person.userId(), person.type()), null).skipped(Reason.NO_GRANT);
		}
		path.addStep(direct);

		// 2. Team Limits: the teams with a limit
		// defined in billing order, then the rest
		List<Step> definedTeams = new ArrayList<>();
		List<Step> otherTeams = new ArrayList<>();
		Map<Step, Timestamp> accessSince = new HashMap<>();
		for (TeamMembership membership : teamsWithGrant) {
			ModelUsageLimitKey key = ModelUsageLimitKey.team(engineId, membership.teamId(), membership.teamType());
			ModelUsageLimitKey totalKey = ModelUsageLimitKey.teamTotal(membership.teamId(), membership.teamType());
			Timestamp granted = context.teamGrants.get(teamKey(membership.teamId(), membership.teamType()));
			Step step = new Step(Layer.SOURCE, StepLimitType.TEAM, key, context.engineLimits.get(key))
					.withTeamTotal(totalKey, personalLimits.get(totalKey))
					// the person could use the model through the team only once both had
					// happened: they joined the team and the team got its grant
					.withAccessSince(isoUtc(later(membership.joined(), granted)));
			accessSince.put(step, later(membership.joined(), granted));
			(step.isDefined() ? definedTeams : otherTeams).add(step);
		}
		// Unlimited teams first, then by when the person got access through each
		// team, then by team id
		definedTeams.sort(Comparator.comparing((Step step) -> step.isUnlimited() ? 0 : 1)
				.thenComparing(accessSince::get, Comparator.nullsLast(Comparator.<Timestamp>naturalOrder()))
				.thenComparing(step -> step.getKey().subjectId()));
		definedTeams.forEach(path::addStep);
		otherTeams.forEach(path::addStep);

		// 3. The App Limit or Engine Limit, only on a call made with the permission the
		// model gives an app, an agent or an engine. limitKeyOn names that limit
		Step granted = null;
		boolean grantApplies = false;
		if (grantee != null) {
			ModelUsageLimitKey granteeKey = grantee.limitKeyOn(engineId);
			granted = new Step(Layer.SOURCE, StepLimitType.ofGrantee(granteeKey), granteeKey,
					context.engineLimits.get(granteeKey));
			// The app's or engine's limit applies only to a person whose one way to the
			// model is that app or engine: no grant of their own and no team's grant
			grantApplies = direct.getReason() == Reason.NO_GRANT && teamsWithGrant.isEmpty();
			if (!grantApplies) {
				granted.skipped(Reason.HAS_GRANT);
			}
			path.addStep(granted);
		}

		// 4. The Public Use Limit, only on a public model
		ModelUsageLimitKey publicUseKey = ModelUsageLimitKey.publicUse(engineId);
		Step publicUse = new Step(Layer.SOURCE, StepLimitType.PUBLIC, publicUseKey,
				context.engineLimits.get(publicUseKey));
		if (!context.isPublic) {
			publicUse.skipped(Reason.NOT_PUBLIC);
		}
		path.addStep(publicUse);

		// 5. The User's General Limit: the first login with one defined, primary first,
		// or else the primary login's
		ModelUsageLimitKey primaryAllModels = ModelUsageLimitKey.allModels(person.userId(), person.type());
		Step allModels = new Step(Layer.SOURCE, StepLimitType.ALL_MODELS, primaryAllModels,
				personalLimits.get(primaryAllModels));
		for (Pair<String, String> login : person.logins()) {
			if (allModels.isDefined()) {
				break;
			}
			ModelUsageLimitKey key = ModelUsageLimitKey.allModels(login.getValue0(), login.getValue1());
			ModelUsageLimit limit = personalLimits.get(key);
			if (limit != null) {
				allModels = new Step(Layer.SOURCE, StepLimitType.ALL_MODELS, key, limit);
			}
		}
		path.addStep(allModels);

		// 6. The General Platform Limit, for everyone no limit above applies to
		Step platform = new Step(Layer.SOURCE, StepLimitType.PLATFORM, ModelUsageLimitKey.platform(),
				personalLimits.get(ModelUsageLimitKey.platform()));
		path.addStep(platform);

		// The first of the six with a limit defined is billed, and the ones after it do
		// not apply. Only teams can have several steps in order, since a team with no
		// usage left passes the call on to the next
		StepLimitType billed = null;
		List<Step> order = new ArrayList<>();
		if (direct.isDefined()) {
			billed = StepLimitType.DIRECT;
			order.add(direct);
		} else if (!definedTeams.isEmpty()) {
			billed = StepLimitType.TEAM;
			// Every team with a limit defined, in billing order, since the guard moves
			// on to the next team when one has no usage left
			order.addAll(definedTeams);
		} else if (grantApplies && granted.isDefined()) {
			billed = granted.getLimitType();
			order.add(granted);
		} else if (context.isPublic && publicUse.isDefined()) {
			billed = StepLimitType.PUBLIC;
			order.add(publicUse);
		} else if (allModels.isDefined()) {
			billed = StepLimitType.ALL_MODELS;
			order.add(allModels);
		} else if (platform.isDefined()) {
			billed = StepLimitType.PLATFORM;
			order.add(platform);
		}
		path.setBilled(billed, order);
		// A source after the billed ones that has a limit defined, and was not
		// skipped, is marked as having an earlier limit that applies
		boolean passed = false;
		for (Step step : path.getSteps()) {
			if (order.contains(step)) {
				passed = true;
			} else if (passed && step.isDefined() && step.getState() == State.DEFINED) {
				step.setState(State.EARLIER_LIMIT_APPLIES);
			}
		}
		return path;
	}

	/**
	 * The later of two times, which is when a person could first use a model
	 * through a team.
	 *
	 * @param a a time, or null when it is not known
	 * @param b another time, or null when it is not known
	 * @return the later one, the known one when the other is null, or null for
	 *         neither
	 */
	private static Timestamp later(Timestamp a, Timestamp b) {
		if (a == null) {
			return b;
		}
		if (b == null) {
			return a;
		}
		return a.after(b) ? a : b;
	}

	/**
	 * Writes a time read from the security database, which keeps UTC, as an ISO
	 * date and time.
	 *
	 * @param timestamp the time, or null
	 * @return the time as text, or null
	 */
	private static String isoUtc(Timestamp timestamp) {
		return timestamp == null ? null : timestamp.toLocalDateTime().toInstant(ZoneOffset.UTC).toString();
	}

	/**
	 * The key a team's grant on the model is kept under, so two teams with the same
	 * id and different types stay apart.
	 *
	 * @param teamId   the team's id
	 * @param teamType the team's type
	 * @return the key
	 */
	private static String teamKey(String teamId, String teamType) {
		return teamType + ":" + teamId;
	}

	/**
	 * Whether a grant or a team membership is over.
	 *
	 * @param endDate when it ends, or null when it never does
	 * @param now     the current time in UTC
	 * @return whether the end date has passed
	 */
	private static boolean hasEnded(Timestamp endDate, Timestamp now) {
		return endDate != null && endDate.before(now);
	}

	/**
	 * Reads the custom teams a login is a member of now, with when it joined each
	 * one. Login provider teams are not here, since only a sign-in names them.
	 *
	 * @param userId the login's id
	 * @param type   the login's type
	 * @return the memberships that have not ended; empty when the login has no id
	 *         or type
	 */
	private static List<TeamMembership> readCustomMemberships(String userId, String type) {
		if (userId == null || type == null) {
			return Collections.emptyList();
		}
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		Timestamp now = Utility.getCurrentSqlTimestampUTC();
		// A team assignment whose end date has passed does not count
		try {
			List<TeamMembership> memberships = QueryExecutionUtility.queryList(securityDb,
					"SELECT GROUPID, DATEADDED, ENDDATE FROM CUSTOMGROUPASSIGNMENT WHERE USERID = ? AND TYPE = ?",
					ps -> {
						ps.setString(1, userId);
						ps.setString(2, type);
					}, rs -> hasEnded(rs.getTimestamp("ENDDATE"), now) ? null
							: new TeamMembership(rs.getString("GROUPID"), CUSTOM, rs.getTimestamp("DATEADDED")));
			memberships.removeIf(Objects::isNull);
			return memberships;
		} catch (Exception e) {
			throw new IllegalStateException("Unable to read the person's teams", e);
		}
	}

	/**
	 * What is read once for a model: who has a grant on it, whether it is public,
	 * and the limits defined on it.
	 */
	private static final class EngineContext {
		private final String engineId;
		private boolean isPublic;
		/** The logins with a grant in effect, each an id and a login type */
		private final Set<Pair<String, String>> directGrants = new HashSet<>();
		private final Map<String, Timestamp> teamGrants = new HashMap<>();
		private Map<ModelUsageLimitKey, ModelUsageLimit> engineLimits;

		/**
		 * Starts with no grants and no limits; {@link #load} fills them in.
		 *
		 * @param engineId the model
		 */
		private EngineContext(String engineId) {
			this.engineId = engineId;
		}

		/**
		 * Reads what limits on a model depend on, whoever the person is: whether the
		 * model is public, the people and teams with a grant in effect, and the limits
		 * defined on the model.
		 *
		 * @param engineId the model
		 * @return the model's grants and limits
		 */
		private static EngineContext load(String engineId) {
			ValueUtils.requireNonBlank(engineId, "Must define the model");
			IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
			EngineContext context = new EngineContext(engineId);
			Timestamp now = Utility.getCurrentSqlTimestampUTC();
			try {
				Boolean global = QueryExecutionUtility.queryOne(securityDb,
						"SELECT GLOBAL FROM ENGINE WHERE ENGINEID = ?", ps -> ps.setString(1, engineId),
						rs -> rs.getBoolean(1));
				context.isPublic = Boolean.TRUE.equals(global);
				// The grants in effect: a person's and a team's rows with a permission,
				// whose end date has not passed
				QueryExecutionUtility.queryList(securityDb,
						"SELECT USERID, TYPE, ENDDATE FROM ENGINEPERMISSION WHERE ENGINEID = ? "
								+ "AND PERMISSION IS NOT NULL",
						ps -> ps.setString(1, engineId), rs -> {
							if (!hasEnded(rs.getTimestamp("ENDDATE"), now)) {
								context.directGrants.add(Pair.with(rs.getString("USERID"), rs.getString("TYPE")));
							}
							return null;
						});
				QueryExecutionUtility.queryList(securityDb,
						"SELECT ID, TYPE, DATEADDED, ENDDATE FROM GROUPENGINEPERMISSION WHERE ENGINEID = ? "
								+ "AND PERMISSION IS NOT NULL",
						ps -> ps.setString(1, engineId), rs -> {
							if (!hasEnded(rs.getTimestamp("ENDDATE"), now)) {
								context.teamGrants.put(teamKey(rs.getString("ID"), rs.getString("TYPE")),
										rs.getTimestamp("DATEADDED"));
							}
							return null;
						});
			} catch (Exception e) {
				throw new IllegalStateException("Unable to read the model's grants", e);
			}
			context.engineLimits = SecurityModelUsageLimitUtils.getEngineLimits(engineId);
			return context;
		}
	}
}
