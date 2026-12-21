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

import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;

import prerna.auth.AccessPermissionEnum;
import prerna.auth.User;
import prerna.auth.access.EngineGrantee;
import prerna.auth.access.UserAccess;
import prerna.util.SystemEngineRegistry;

/**
 * What the engine proxy asks the security database before it lets a call to an
 * engine or project method through: the signed in user's permission, whether
 * they are an admin, whether an engine is public, and the permission an engine
 * gives an app for its custom reactors or another engine for its own code.
 *
 * <p>
 * The proxy asks on every call, so the answers are kept for a short time. They
 * are read again as soon as a permission is saved on this server
 * ({@link SecurityModelUsageLimitUtils#version()}), and no later than
 * {@link #KEPT_FOR} after a change saved on another server of a cluster.
 */
public final class SecurityEngineAccessUtils {

	private static final Logger classLogger = LogManager.getLogger(SecurityEngineAccessUtils.class);

	/**
	 * How long an answer is kept before it is read from the security database
	 * again. It is also the longest a permission saved on another server of a
	 * cluster takes to count here.
	 */
	private static final Duration KEPT_FOR = Duration.ofSeconds(30);

	/**
	 * The answers kept for each signed in user, by the {@link User} object of their
	 * session. The keys are weak: they are matched by identity, not by
	 * {@code equals}, and an entry goes once nothing else refers to its user
	 * object, such as after the session ends. An entry also goes {@link #KEPT_FOR}
	 * after it was made, with every answer in it.
	 */
	private static final Cache<User, UserAnswers> USER_ANSWERS = Caffeine.newBuilder().weakKeys()
			.expireAfterWrite(KEPT_FOR).build();
	/**
	 * Whether the security database lists an engine or project, by {@link #key}:
	 * {@code E:<engine id>} or {@code P:<project id>}. It holds at most 10,000
	 * entries; past that, the ones least likely to be asked for again go first.
	 */
	private static final Cache<String, Boolean> LISTED = Caffeine.newBuilder().expireAfterWrite(KEPT_FOR)
			.maximumSize(10_000).build();
	/**
	 * Whether an engine is public, by engine id. It holds at most 10,000 entries;
	 * past that, the ones least likely to be asked for again go first.
	 */
	private static final Cache<String, Boolean> PUBLIC = Caffeine.newBuilder().expireAfterWrite(KEPT_FOR)
			.maximumSize(10_000).build();
	/**
	 * Whether an engine or project is discoverable, by {@link #key}:
	 * {@code E:<engine id>} or {@code P:<project id>}. It holds at most 10,000
	 * entries; past that, the ones least likely to be asked for again go first.
	 */
	private static final Cache<String, Boolean> DISCOVERABLE = Caffeine.newBuilder().expireAfterWrite(KEPT_FOR)
			.maximumSize(10_000).build();
	/**
	 * Held while the kept answers are cleared, or the permissions given to apps and
	 * engines are read again, so only one thread does either at a time.
	 */
	private static final Object RELOAD_LOCK = new Object();

	/**
	 * The {@link SecurityModelUsageLimitUtils#version()} the kept answers were read
	 * under. When the version has moved on, a permission was saved on this server,
	 * and every kept answer is cleared before the next one is read.
	 */
	private static volatile long answersVersion = Long.MIN_VALUE;
	/**
	 * Every permission an engine or a project gives an app or an engine, as last
	 * read; null until the first read. It is replaced as a whole and never changed
	 * in place, so a reader always sees one complete read.
	 */
	private static volatile GranteePermissions granteePermissions;

	/**
	 * The answers kept for one signed in user, until they are read again.
	 */
	private static final class UserAnswers {
		/**
		 * The user's access to each engine or project asked about, by {@link #key}:
		 * {@code E:<engine id>} or {@code P:<project id>}. An empty {@link Optional}
		 * records that they have none, so that answer is kept too.
		 */
		private final Map<String, Optional<UserAccess>> levels = new ConcurrentHashMap<>();
		/**
		 * Whether the platform may read each engine or project asked about for the user
		 * ({@link #isReadableThroughPlatform}), by {@link #key}.
		 */
		private final Map<String, Boolean> platformReads = new ConcurrentHashMap<>();
		/** Whether the user is an admin; null until it is first asked. */
		private volatile Boolean admin;
	}

	/**
	 * Every permission an engine or a project gives an app or an engine, as read at
	 * one time, by target ({@link SecurityEngine2EngineUtils#targetKey}).
	 */
	private static final class GranteePermissions {
		/** The {@link SecurityModelUsageLimitUtils#version()} they were read under. */
		private final long version;
		/** When they were read, as {@link System#nanoTime()}. */
		private final long readAt;
		/**
		 * The permissions in effect, first by the engine or project that gives them and
		 * then by the app or engine that receives them. The outer key is
		 * {@link SecurityEngine2EngineUtils#targetKey}: {@code E:<engine id>} for an
		 * engine or {@code P:<project id>} for a project, so an engine and a project
		 * with the same id stay apart. The inner key is the grantee: its id and its
		 * catalog type, {@code PROJECT} for an app or an agent. When the model
		 * {@code m1} gives the agent {@code a1} Read-Only,
		 * {@code byTarget.get("E:m1").get(EngineGrantee.ofApp("a1"))} is
		 * {@code READ_ONLY}. A target that gives nothing has no entry.
		 */
		private final Map<String, Map<EngineGrantee, AccessPermissionEnum>> byTarget;

		private GranteePermissions(long version, long readAt,
				Map<String, Map<EngineGrantee, AccessPermissionEnum>> byTarget) {
			this.version = version;
			this.readAt = readAt;
			this.byTarget = byTarget;
		}
	}

	private SecurityEngineAccessUtils() {
	}

	/**
	 * Whether this JVM holds the security database. The server always does. The
	 * Java worker does not: an engine it holds is a stand-in that sends each call
	 * back to the server, which checks the call there.
	 *
	 * @return whether permissions can be read here
	 */
	public static boolean isSecurityDatabaseLoaded() {
		return SystemEngineRegistry.isSecurityDbLoaded();
	}

	/**
	 * The permission the user holds on an engine or project now: the highest level
	 * among the grants in effect, given to them directly or to a team they are in,
	 * or read-only on a public one.
	 *
	 * @param user    the signed in user
	 * @param id      the engine or project id
	 * @param project true when the id is a project's
	 * @return the level, or null when the user has no access
	 */
	public static AccessPermissionEnum getUserPermission(User user, String id, boolean project) {
		UserAccess access = getUserAccess(user, id, project);
		return access == null ? null : access.level();
	}

	/**
	 * The access the user holds on an engine or project now, as
	 * {@link #getUserPermission} reads it, and where it comes from: their own
	 * grant, a team's grant, or the engine or project being public.
	 *
	 * @param user    the signed in user
	 * @param id      the engine or project id
	 * @param project true when the id is a project's
	 * @return the access, or null when the user has no access
	 */
	public static UserAccess getUserAccess(User user, String id, boolean project) {
		if (user == null || id == null) {
			return null;
		}
		// No access is kept as an empty Optional, since computeIfAbsent keeps
		// nothing for a null answer and would read it again on every call
		return answersOf(user).levels.computeIfAbsent(key(id, project),
				key -> Optional.ofNullable(project ? SecurityProjectUtils.getCurrentUserProjectAccess(user, id)
						: SecurityEngineUtils.getCurrentUserEngineAccess(user, id)))
				.orElse(null);
	}

	/**
	 * Whether the platform's own code may read an engine or project for a user who
	 * holds no permission on it: a discoverable one, whose details anyone can look
	 * at before asking for access, and a project one of whose insights the user can
	 * open. It never counts for a project's custom reactors.
	 *
	 * @param user    the signed in user
	 * @param id      the engine or project id
	 * @param project true when the id is a project's
	 * @return whether the platform may read it for the user
	 */
	public static boolean isReadableThroughPlatform(User user, String id, boolean project) {
		if (user == null || id == null) {
			return false;
		}
		return answersOf(user).platformReads.computeIfAbsent(key(id, project), key -> {
			if (!project) {
				return SecurityEngineUtils.engineIsDiscoverable(id);
			}
			// canOpenAnInsightOf throws when the rows cannot be read, which counts
			// as not readable and is kept like any other answer
			try {
				return SecurityProjectUtils.projectIsDiscoverable(id)
						|| CurrentPermissionLevel.canOpenAnInsightOf(user, id);
			} catch (IllegalArgumentException e) {
				return false;
			}
		});
	}

	/**
	 * Whether the user is an admin.
	 *
	 * @param user the signed in user
	 * @return true for an admin
	 */
	public static boolean isAdmin(User user) {
		if (user == null) {
			return false;
		}
		UserAnswers answers = answersOf(user);
		Boolean admin = answers.admin;
		if (admin == null) {
			admin = SecurityAdminUtils.storedAsAdmin(user);
			answers.admin = admin;
		}
		return admin;
	}

	/**
	 * Whether the security database lists an engine or project. One that is being
	 * created is not listed yet, and one that is being deleted is no longer.
	 *
	 * @param id      the engine or project id
	 * @param project true when the id is a project's
	 * @return whether it is listed
	 */
	public static boolean isListed(String id, boolean project) {
		if (id == null) {
			return false;
		}
		clearAnswersIfPermissionsChanged();
		return LISTED.get(key(id, project),
				key -> project ? SecurityProjectUtils.projectExists(id) : SecurityEngineUtils.engineExists(id));
	}

	/**
	 * Whether an engine is public, so everyone may read it.
	 *
	 * @param engineId the engine
	 * @return whether the engine is public
	 */
	public static boolean isPublic(String engineId) {
		if (engineId == null) {
			return false;
		}
		clearAnswersIfPermissionsChanged();
		return PUBLIC.get(engineId, SecurityEngineUtils::engineIsGlobal);
	}

	/**
	 * Whether an engine or project is discoverable, which tells a read the platform
	 * made for a user with no permission on it apart from a project read through
	 * one of its insights.
	 *
	 * @param id      the engine or project id
	 * @param project true when the id is a project's
	 * @return whether it is discoverable
	 */
	public static boolean isDiscoverable(String id, boolean project) {
		if (id == null) {
			return false;
		}
		clearAnswersIfPermissionsChanged();
		return DISCOVERABLE.get(key(id, project), key -> project ? SecurityProjectUtils.projectIsDiscoverable(id)
				: SecurityEngineUtils.engineIsDiscoverable(id));
	}

	/**
	 * The permission an engine gives an app or another engine now, which the app's
	 * custom reactors, or the other engine's own code, use in place of the signed
	 * in user's own. One that has ended does not count.
	 *
	 * @param grantee  the app whose custom code is calling, or the engine whose own
	 *                 code is
	 * @param engineId the engine
	 * @return the level, or null when the engine gives the grantee none
	 */
	public static AccessPermissionEnum getGranteePermission(EngineGrantee grantee, String engineId) {
		return getGranteePermission(grantee, engineId, false);
	}

	/**
	 * The permission an engine or a project gives an app or an engine now, which
	 * the app's custom reactors, its agent runs, or the engine's own code, use in
	 * place of the signed in user's own. One that has ended does not count.
	 *
	 * @param grantee  the app or agent, or the engine whose own code is calling
	 * @param targetId the engine or project
	 * @param project  whether the target is a project
	 * @return the level, or null when the target gives the grantee none
	 */
	public static AccessPermissionEnum getGranteePermission(EngineGrantee grantee, String targetId, boolean project) {
		if (grantee == null || grantee.engineId() == null || grantee.engineType() == null || targetId == null) {
			return null;
		}
		Map<EngineGrantee, AccessPermissionEnum> ofTarget;
		try {
			ofTarget = granteePermissions().byTarget.get(SecurityEngine2EngineUtils.targetKey(targetId, project));
		} catch (IllegalStateException e) {
			classLogger.error(
					"The permissions engines and projects give to apps and engines could not be read, so "
							+ "{} {} is given none on {} {}",
					grantee.engineType(), grantee.engineId(), project ? "project" : "engine", targetId, e);
			return null;
		}
		return ofTarget == null ? null : ofTarget.get(grantee);
	}

	/**
	 * Whether an engine gives any app or other engine a permission now. Most
	 * engines give none, and the engine proxy looks for the app or engine making a
	 * call only on one that does.
	 *
	 * @param engineId the engine
	 * @return whether some app or engine holds a permission on the engine that is
	 *         in effect
	 */
	public static boolean givesAGranteePermission(String engineId) {
		return givesAGranteePermission(engineId, false);
	}

	/**
	 * Whether an engine or a project gives any app or engine a permission now.
	 *
	 * @param targetId the engine or project
	 * @param project  whether it is a project
	 * @return whether some app or engine holds a permission on it that is in effect
	 */
	public static boolean givesAGranteePermission(String targetId, boolean project) {
		if (targetId == null) {
			return false;
		}
		try {
			Map<EngineGrantee, AccessPermissionEnum> ofTarget = granteePermissions().byTarget
					.get(SecurityEngine2EngineUtils.targetKey(targetId, project));
			return ofTarget != null && !ofTarget.isEmpty();
		} catch (IllegalStateException e) {
			classLogger.error("The permissions engines and projects give to apps and engines could not be read, so "
					+ "{} {} is taken to give none", project ? "project" : "engine", targetId, e);
			return false;
		}
	}

	/**
	 * The key of an engine or project in the kept answers, so an engine and a
	 * project with the same id stay apart.
	 *
	 * @param id      the engine or project id
	 * @param project true when the id is a project's
	 * @return {@code E:<engine id>} or {@code P:<project id>}
	 */
	private static String key(String id, boolean project) {
		return (project ? "P:" : "E:") + id;
	}

	/**
	 * The answers kept for a user, made empty the first time they are asked for.
	 * Every kept answer is cleared first when a permission was saved on this server
	 * since it was read.
	 *
	 * @param user the signed in user
	 * @return their kept answers
	 */
	private static UserAnswers answersOf(User user) {
		clearAnswersIfPermissionsChanged();
		return USER_ANSWERS.get(user, key -> new UserAnswers());
	}

	/**
	 * Clears every kept answer when {@link SecurityModelUsageLimitUtils#version()}
	 * has moved on since they were read, which it does after each permission saved
	 * on this server. The version is checked again under {@link #RELOAD_LOCK}, so
	 * threads that see the change together clear the answers once.
	 */
	private static void clearAnswersIfPermissionsChanged() {
		long version = SecurityModelUsageLimitUtils.version();
		if (version != answersVersion) {
			synchronized (RELOAD_LOCK) {
				if (version != answersVersion) {
					USER_ANSWERS.invalidateAll();
					LISTED.invalidateAll();
					PUBLIC.invalidateAll();
					DISCOVERABLE.invalidateAll();
					// Set after the caches are cleared, so a thread that reads the new
					// version without the lock never finds the answers just cleared
					answersVersion = version;
				}
			}
		}
	}

	/**
	 * The permissions engines and projects give to apps and engines, read from the
	 * security database when they were never read, a permission was saved on this
	 * server since, or the last read is older than {@link #KEPT_FOR}. Otherwise the
	 * last read is handed back without touching the database.
	 *
	 * @return the permissions in effect
	 * @throws IllegalStateException when they cannot be read
	 */
	private static GranteePermissions granteePermissions() {
		long version = SecurityModelUsageLimitUtils.version();
		long now = System.nanoTime();
		GranteePermissions current = granteePermissions;
		if (current != null && current.version == version && now - current.readAt < KEPT_FOR.toNanos()) {
			return current;
		}
		// Checked again under the lock, so threads that find the last read out of
		// date together read the database once and the others take that read
		synchronized (RELOAD_LOCK) {
			current = granteePermissions;
			if (current == null || current.version != version || now - current.readAt >= KEPT_FOR.toNanos()) {
				// Kept with the version taken before the read, so a permission saved
				// while the read runs makes the next call read again
				current = new GranteePermissions(version, now, SecurityEngine2EngineUtils.getPermissionsInEffect());
				granteePermissions = current;
			}
			return current;
		}
	}

}
