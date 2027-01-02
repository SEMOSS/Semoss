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
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;

import prerna.auth.AccessPermissionEnum;
import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.auth.access.EngineGrantee;
import prerna.auth.access.PermissionTargetResource;
import prerna.auth.access.UserAccess;
import prerna.engine.api.IEngine;
import prerna.project.api.IProject;
import prerna.util.SystemEngineRegistry;

/**
 * Cached answers about who can use what: the signed in user's permission,
 * whether they are an admin, whether an engine is public, and the permission an
 * engine or project gives an app, an agent or another engine.
 *
 * <p>
 * The view, edit and owner checks of {@link SecurityEngineUtils},
 * {@link SecurityProjectUtils} and {@link SecurityInsightUtils} ask here, and
 * so does the engine proxy before it lets a call to an engine or project method
 * through. {@link CurrentPermissionLevel} works out a user's level, this class
 * keeps it, and the caller decides whether what it is about to do is allowed.
 * </p>
 *
 * <p>
 * The engine or project being called is the target. Each method takes its id,
 * and {@code targetIsProject}, which says whether that id is a project's or an
 * engine's.
 * </p>
 *
 * <p>
 * The proxy asks on every call, so what is read from the database is cached,
 * one cache for each question:
 * </p>
 *
 * <ul>
 * <li>{@link #USER_ACCESS_CACHE}: what can this user do with this engine,
 * project or insight, and are they an admin?</li>
 * <li>{@link #ID_EXISTS_CACHE}: does the security database have an engine or
 * project with this id?</li>
 * <li>{@link #PUBLIC_CACHE}: is this engine public?</li>
 * <li>{@link #DISCOVERABLE_CACHE}: is this target discoverable?</li>
 * <li>{@link #cachedDelegatedPermissions}: which apps, agents and engines did
 * each target give a permission to?</li>
 * </ul>
 *
 * <p>
 * The caches are read again as soon as a write on this server changes who can
 * use what ({@link AccessChangeVersion}), and no later than
 * {@link #CACHE_LIFETIME} after a change saved on another server of a cluster.
 * </p>
 */
public final class SecurityCachedAccessUtils {

	private static final Logger classLogger = LogManager.getLogger(SecurityCachedAccessUtils.class);

	/**
	 * How long something read from the security database is used before it is read
	 * again. It is also the longest a permission saved on another server of a
	 * cluster takes to count here.
	 */
	private static final Duration CACHE_LIFETIME = Duration.ofSeconds(30);

	/**
	 * What each signed in user can do, by the {@link User} object of their session.
	 * The keys are weak: they are matched by identity, not by {@code equals}, and
	 * an entry goes once nothing else refers to its user object, such as after the
	 * session ends. An entry also goes {@link #CACHE_LIFETIME} after it was made,
	 * with everything in it.
	 */
	private static final Cache<User, CachedUserAccess> USER_ACCESS_CACHE = Caffeine.newBuilder().weakKeys()
			.expireAfterWrite(CACHE_LIFETIME).build();
	/**
	 * Whether the security database has an engine or project with an id, by
	 * {@link SecurityEngine2EngineUtils#targetKey}: {@code E:<engine id>} or
	 * {@code P:<project id>}. It holds at most 10,000 entries; past that, the ones
	 * least likely to be asked for again go first.
	 */
	private static final Cache<String, Boolean> ID_EXISTS_CACHE = Caffeine.newBuilder().expireAfterWrite(CACHE_LIFETIME)
			.maximumSize(10_000).build();
	/**
	 * Whether an engine is public, by engine id. It holds at most 10,000 entries;
	 * past that, the ones least likely to be asked for again go first.
	 */
	private static final Cache<String, Boolean> PUBLIC_CACHE = Caffeine.newBuilder().expireAfterWrite(CACHE_LIFETIME)
			.maximumSize(10_000).build();
	/**
	 * Whether an engine or project is discoverable, by
	 * {@link SecurityEngine2EngineUtils#targetKey}: {@code E:<engine id>} or
	 * {@code P:<project id>}. It holds at most 10,000 entries; past that, the ones
	 * least likely to be asked for again go first.
	 */
	private static final Cache<String, Boolean> DISCOVERABLE_CACHE = Caffeine.newBuilder()
			.expireAfterWrite(CACHE_LIFETIME).maximumSize(10_000).build();
	/**
	 * Held while the caches are cleared, or the delegated permissions are read
	 * again, so only one thread does either at a time.
	 */
	private static final Object CACHE_LOCK = new Object();

	/**
	 * The {@link AccessChangeVersion#current()} the caches were filled under. When
	 * the version has moved on, access was changed on this server, and every cache
	 * is cleared before it is read again.
	 */
	private static volatile long cachedVersion = Long.MIN_VALUE;
	/**
	 * Every permission an engine or a project gives an app or an engine, as last
	 * read; null until the first read. It is replaced as a whole and never changed
	 * in place, so a reader always sees one complete read. It has its own version
	 * and time, so it is read again on its own.
	 */
	private static volatile CachedDelegatedPermissions cachedDelegatedPermissions;

	/**
	 * What one signed in user can do, as read from the security database so far.
	 * Each map starts empty and gets an entry the first time a target is asked
	 * about.
	 */
	private static final class CachedUserAccess {
		/**
		 * The logins the access was read for. The user's grants and teams are those of
		 * their logins, so the entry no longer counts once the user signs in with
		 * another login, signs out of one, or gets a new token for one.
		 */
		private final List<AccessToken> logins;
		/**
		 * The user's access to each engine, project or insight asked about, by
		 * {@link SecurityCachedAccessUtils#accessKey}. An empty {@link Optional}
		 * records that they have none, so that is cached too.
		 */
		private final Map<String, Optional<UserAccess>> accessByTarget = new ConcurrentHashMap<>();
		/**
		 * Whether the platform may read each engine or project asked about for the user
		 * ({@link #isReadableThroughPlatform}), by
		 * {@link SecurityEngine2EngineUtils#targetKey}.
		 */
		private final Map<String, Boolean> platformMayReadByTarget = new ConcurrentHashMap<>();
		/** Whether the user is an admin; null until it is first asked. */
		private volatile Boolean admin;

		/**
		 * Starts with nothing read.
		 *
		 * @param logins the logins the access will be read for
		 */
		private CachedUserAccess(List<AccessToken> logins) {
			this.logins = logins;
		}

		/**
		 * Whether the access was read for these logins. They are compared as objects,
		 * since a new token can carry other teams under the same id.
		 */
		private boolean isFor(List<AccessToken> currentLogins) {
			if (this.logins.size() != currentLogins.size()) {
				return false;
			}
			for (int i = 0; i < currentLogins.size(); i++) {
				if (this.logins.get(i) != currentLogins.get(i)) {
					return false;
				}
			}
			return true;
		}
	}

	/**
	 * Every permission an engine or a project gives an app or an engine, as read at
	 * one time.
	 */
	private static final class CachedDelegatedPermissions {
		/** The {@link AccessChangeVersion#current()} they were read under. */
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
		 * {@code levelsByTarget.get("E:m1").get(EngineGrantee.ofProject("a1"))} is
		 * {@code READ_ONLY}. A target that gives nothing has no entry.
		 */
		private final Map<String, Map<EngineGrantee, AccessPermissionEnum>> levelsByTarget;

		/**
		 * Keeps one read of every delegated permission.
		 *
		 * @param version        the {@link AccessChangeVersion#current()} they were
		 *                       read under
		 * @param readAt         when they were read, as {@link System#nanoTime()}
		 * @param levelsByTarget the permissions in effect, by target and then by
		 *                       grantee
		 */
		private CachedDelegatedPermissions(long version, long readAt,
				Map<String, Map<EngineGrantee, AccessPermissionEnum>> levelsByTarget) {
			this.version = version;
			this.readAt = readAt;
			this.levelsByTarget = levelsByTarget;
		}
	}

	private SecurityCachedAccessUtils() {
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
	 * @param user            the signed in user
	 * @param targetId        the engine or project id
	 * @param targetIsProject true when the id is a project's
	 * @return the level, or null when the user has no access
	 */
	public static AccessPermissionEnum getUserPermission(User user, String targetId, boolean targetIsProject) {
		UserAccess access = getUserAccess(user, targetId, targetIsProject);
		return access == null ? null : access.level();
	}

	/**
	 * The access the user holds on an engine or project now, as
	 * {@link #getUserPermission} reads it, and where it comes from: their own
	 * grant, a team's grant, or the engine or project being public.
	 *
	 * @param user            the signed in user
	 * @param targetId        the engine or project id
	 * @param targetIsProject true when the id is a project's
	 * @return the access, or null when the user has no access
	 */
	public static UserAccess getUserAccess(User user, String targetId, boolean targetIsProject) {
		if (targetId == null) {
			return null;
		}
		return accessTo(user, targetOf(targetId, targetIsProject));
	}

	/**
	 * Whether the user can view an engine, a project or an insight now: they have a
	 * level on it, or it is public, which also counts with no signed in user.
	 *
	 * @param user   the signed in user, or null for none
	 * @param target the engine, project or insight
	 * @return whether the user can view it
	 */
	static boolean canView(User user, PermissionTargetResource target) {
		return user == null ? isPublic(target) : accessTo(user, target) != null;
	}

	/**
	 * Whether the user can edit an engine, a project or an insight now, as an
	 * editor or an owner.
	 *
	 * @param user   the signed in user, or null for none
	 * @param target the engine, project or insight
	 * @return whether the user can edit it
	 */
	static boolean canEdit(User user, PermissionTargetResource target) {
		UserAccess access = accessTo(user, target);
		return access != null && AccessPermissionEnum.canEdit(access.level().getId());
	}

	/**
	 * Whether the user is an owner of an engine, a project or an insight now. An
	 * owner of an insight's project is an owner of the insight.
	 *
	 * @param user   the signed in user, or null for none
	 * @param target the engine, project or insight
	 * @return whether the user owns it
	 */
	static boolean isOwner(User user, PermissionTargetResource target) {
		UserAccess access = accessTo(user, target);
		return access != null && AccessPermissionEnum.isOwner(access.level().getId());
	}

	/**
	 * Whether the user is an owner of an engine or a project on a grant of their
	 * own. A grant that makes one of their teams an owner does not count.
	 *
	 * @param user   the signed in user, or null for none
	 * @param target the engine or project
	 * @return whether one of the user's own logins owns it
	 */
	static boolean isOwnerOnTheirOwnGrant(User user, PermissionTargetResource target) {
		// The access names a team only when the team's level is higher than the user's
		// own, which it never is for an owner
		UserAccess access = accessTo(user, target);
		return access != null && access.source() == UserAccess.Source.DIRECT
				&& AccessPermissionEnum.isOwner(access.level().getId());
	}

	/**
	 * The access the user holds on an engine, a project or an insight, kept for
	 * {@link #CACHE_LIFETIME} or until access changes on this server.
	 *
	 * @param user   the signed in user, or null for none
	 * @param target the engine, project or insight
	 * @return the access, or null when the user has none
	 */
	private static UserAccess accessTo(User user, PermissionTargetResource target) {
		if (user == null || target.getId() == null) {
			return null;
		}
		try {
			// cachedAccessOf gives what was already read for this user, cleared first when
			// access was changed since. A target not asked about yet is read from the
			// security database: the highest of the user's own grant and their teams'
			// grants, or public access. No access is cached as an empty Optional, since
			// computeIfAbsent stores nothing for null and would read the database again on
			// every call
			return cachedAccessOf(user).accessByTarget
					.computeIfAbsent(accessKey(target),
							key -> Optional.ofNullable(CurrentPermissionLevel.toUserAccess(
									CurrentPermissionLevel.levelAndTeamOf(user, target), () -> isPublic(target))))
					.orElse(null);
		} catch (IllegalArgumentException e) {
			// The grants could not be read, which levelAndTeamOf logs. They give no access
			// this time, and nothing is kept, so the next check reads them again
			return CurrentPermissionLevel.toUserAccess(null, () -> isPublic(target));
		}
	}

	private static PermissionTargetResource targetOf(String targetId, boolean targetIsProject) {
		return targetIsProject ? PermissionTargetResource.project(targetId) : PermissionTargetResource.engine(targetId);
	}

	/**
	 * The key of a user's access to a target: {@code E:<engine id>},
	 * {@code P:<project id>} or {@code I:<project id>/<insight id>}.
	 */
	private static String accessKey(PermissionTargetResource target) {
		return switch (target.getResourceType()) {
		case ENGINE -> SecurityEngine2EngineUtils.targetKey(target.getId(), false);
		case PROJECT -> SecurityEngine2EngineUtils.targetKey(target.getId(), true);
		case INSIGHT -> "I:" + target.getProjectId() + "/" + target.getId();
		default -> throw new IllegalArgumentException("No one is given access to " + target.describe());
		};
	}

	/** Reads whether an engine, a project or an insight is public. */
	private static boolean isPublic(PermissionTargetResource target) {
		return switch (target.getResourceType()) {
		case ENGINE -> SecurityEngineUtils.engineIsGlobal(target.getId());
		case PROJECT -> SecurityProjectUtils.projectIsGlobal(target.getId());
		case INSIGHT -> SecurityInsightUtils.insightIsGlobal(target.getProjectId(), target.getId());
		default -> false;
		};
	}

	/**
	 * Refuses a user who cannot view an engine or project: one with no grant on it,
	 * of their own or a team's, when it is not public.
	 *
	 * @param engine the engine or project
	 * @param user   the user whose access is checked
	 * @throws NullPointerException     when the engine is null
	 * @throws IllegalArgumentException when the user cannot view it
	 */
	public static void checkEngineViewSecurity(IEngine engine, User user) {
		requireUserPermission(engine, user, AccessPermissionEnum.READ_ONLY, "access");
	}

	/**
	 * Refuses a user who cannot edit an engine or project, as an editor or an
	 * owner. Code that changes the files of an engine or project asks for this.
	 *
	 * @param engine the engine or project
	 * @param user   the user whose access is checked
	 * @throws NullPointerException     when the engine is null
	 * @throws IllegalArgumentException when the user cannot edit it
	 */
	public static void checkEngineEditSecurity(IEngine engine, User user) {
		requireUserPermission(engine, user, AccessPermissionEnum.EDIT, "edit access");
	}

	/**
	 * Refuses a user who is not an owner of an engine or project.
	 *
	 * @param engine the engine or project
	 * @param user   the user whose access is checked
	 * @throws NullPointerException     when the engine is null
	 * @throws IllegalArgumentException when the user is not an owner of it
	 */
	public static void checkEngineOwnerSecurity(IEngine engine, User user) {
		requireUserPermission(engine, user, AccessPermissionEnum.OWNER, "owner access");
	}

	/**
	 * Refuses a user whose level on an engine or project, as
	 * {@link #getUserPermission} reads it, is lower than the one needed.
	 *
	 * @param engine   the engine or project
	 * @param user     the user whose access is checked
	 * @param required the level needed
	 * @param missing  what the user does not have, for the error
	 */
	private static void requireUserPermission(IEngine engine, User user, AccessPermissionEnum required,
			String missing) {
		if (engine == null) {
			throw new NullPointerException("Engine/Project is null");
		}

		boolean isProject = engine instanceof IProject;
		String id = engine.getEngineId();
		AccessPermissionEnum held = getUserPermission(user, id, isProject);
		// a lower id is a higher level: an owner is 1, an editor 2 and a reader 3
		if (held == null || held.getId() > required.getId()) {
			throw new IllegalArgumentException(
					(isProject ? "Project " : "Engine ") + id + " does not exist or user does not have " + missing);
		}
	}

	/**
	 * Whether the platform's own code may read an engine or project for a user who
	 * holds no permission on it: a discoverable one, whose details anyone can look
	 * at before asking for access, and a project one of whose insights the user can
	 * open. It never counts for a project's custom reactors.
	 *
	 * @param user            the signed in user
	 * @param targetId        the engine or project id
	 * @param targetIsProject true when the id is a project's
	 * @return whether the platform may read it for the user
	 */
	public static boolean isReadableThroughPlatform(User user, String targetId, boolean targetIsProject) {
		if (user == null || targetId == null) {
			return false;
		}
		return cachedAccessOf(user).platformMayReadByTarget
				.computeIfAbsent(SecurityEngine2EngineUtils.targetKey(targetId, targetIsProject), key -> {
					// An engine is readable this way only when it is discoverable
					if (!targetIsProject) {
						return SecurityEngineUtils.engineIsDiscoverable(targetId);
					}
					// A project is readable this way when it is discoverable or the user can open
					// one of its insights. canOpenAnInsightOf throws when the rows cannot be read,
					// which counts as not readable and is cached too
					try {
						return SecurityProjectUtils.projectIsDiscoverable(targetId)
								|| CurrentPermissionLevel.canOpenAnInsightOf(user, targetId);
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
		CachedUserAccess cached = cachedAccessOf(user);
		Boolean admin = cached.admin;
		if (admin == null) {
			admin = SecurityAdminUtils.storedAsAdmin(user);
			cached.admin = admin;
		}
		return admin;
	}

	/**
	 * Whether the security database has an engine or project with this id. It does
	 * not have one that is still being created, or one that is being deleted.
	 *
	 * @param targetId        the engine or project id
	 * @param targetIsProject true when the id is a project's
	 * @return whether it exists
	 */
	public static boolean idExists(String targetId, boolean targetIsProject) {
		if (targetId == null) {
			return false;
		}
		clearCachesIfAccessChanged();
		return ID_EXISTS_CACHE.get(SecurityEngine2EngineUtils.targetKey(targetId, targetIsProject),
				key -> targetIsProject ? SecurityProjectUtils.projectExists(targetId)
						: SecurityEngineUtils.engineExists(targetId));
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
		clearCachesIfAccessChanged();
		return PUBLIC_CACHE.get(engineId, SecurityEngineUtils::engineIsGlobal);
	}

	/**
	 * Whether an engine or project is discoverable, which tells a read the platform
	 * made for a user with no permission on it apart from a project read through
	 * one of its insights.
	 *
	 * @param targetId        the engine or project id
	 * @param targetIsProject true when the id is a project's
	 * @return whether it is discoverable
	 */
	public static boolean isDiscoverable(String targetId, boolean targetIsProject) {
		if (targetId == null) {
			return false;
		}
		clearCachesIfAccessChanged();
		return DISCOVERABLE_CACHE.get(SecurityEngine2EngineUtils.targetKey(targetId, targetIsProject),
				key -> targetIsProject ? SecurityProjectUtils.projectIsDiscoverable(targetId)
						: SecurityEngineUtils.engineIsDiscoverable(targetId));
	}

	/**
	 * The delegated permission an app or another engine holds on an engine now: the
	 * one the engine gives it, which the app's custom reactors, or the other
	 * engine's own code, use in place of the signed in user's own. One that has
	 * ended does not count.
	 *
	 * @param grantee  the app whose custom code is calling, or the engine whose own
	 *                 code is
	 * @param engineId the engine
	 * @return the level, or null when the engine gives the grantee none
	 */
	public static AccessPermissionEnum getDelegatedPermission(EngineGrantee grantee, String engineId) {
		return getDelegatedPermission(grantee, engineId, false);
	}

	/**
	 * The delegated permission an app or an engine holds on an engine or a project
	 * now: the one the engine or project gives it, which the app's custom reactors,
	 * its agent runs, or the engine's own code, use in place of the signed in
	 * user's own. One that has ended does not count.
	 *
	 * @param grantee         the app or agent, or the engine whose own code is
	 *                        calling
	 * @param targetId        the engine or project
	 * @param targetIsProject whether the target is a project
	 * @return the level, or null when the target gives the grantee none
	 */
	public static AccessPermissionEnum getDelegatedPermission(EngineGrantee grantee, String targetId,
			boolean targetIsProject) {
		if (grantee == null || grantee.engineId() == null || grantee.engineType() == null || targetId == null) {
			return null;
		}
		// currentDelegatedPermissions holds every permission an engine or project
		// gives, read together and kept until access changes or CACHE_LIFETIME passes.
		// The target's entry lists what it gives to each app, agent and engine;
		// targetKey keeps an engine and a project with the same id apart
		Map<EngineGrantee, AccessPermissionEnum> levelsByGrantee;
		try {
			levelsByGrantee = currentDelegatedPermissions().levelsByTarget
					.get(SecurityEngine2EngineUtils.targetKey(targetId, targetIsProject));
		} catch (IllegalStateException e) {
			// A failed read counts as no permission, so it never lets a call through
			classLogger.error(
					"The permissions engines and projects give to apps and engines could not be read, so "
							+ "{} {} is given none on {} {}",
					grantee.engineType(), grantee.engineId(), targetIsProject ? "project" : "engine", targetId, e);
			return null;
		}
		// The target gives nothing at all, or gives
		// nothing to this grantee: both are null
		return levelsByGrantee == null ? null : levelsByGrantee.get(grantee);
	}

	/**
	 * Whether an engine gives any app or other engine a delegated permission now.
	 * Most engines give none, and the engine proxy looks for the app or engine
	 * making a call only on one that does.
	 *
	 * @param engineId the engine
	 * @return whether some app or engine holds a permission on the engine that is
	 *         in effect
	 */
	public static boolean givesADelegatedPermission(String engineId) {
		return givesADelegatedPermission(engineId, false);
	}

	/**
	 * Whether an engine or a project gives any app or engine a delegated permission
	 * now.
	 *
	 * @param targetId        the engine or project
	 * @param targetIsProject whether it is a project
	 * @return whether some app or engine holds a permission on it that is in effect
	 */
	public static boolean givesADelegatedPermission(String targetId, boolean targetIsProject) {
		if (targetId == null) {
			return false;
		}
		try {
			// A target that gives no app, agent or engine a permission has no entry
			Map<EngineGrantee, AccessPermissionEnum> levelsByGrantee = currentDelegatedPermissions().levelsByTarget
					.get(SecurityEngine2EngineUtils.targetKey(targetId, targetIsProject));
			return levelsByGrantee != null && !levelsByGrantee.isEmpty();
		} catch (IllegalStateException e) {
			classLogger.error("The permissions engines and projects give to apps and engines could not be read, so "
					+ "{} {} is taken to give none", targetIsProject ? "project" : "engine", targetId, e);
			return false;
		}
	}

	/**
	 * What is cached for a user, made empty the first time it is asked for and when
	 * their logins are no longer the ones it was read for. Every cache is cleared
	 * first when access was changed on this server since it was filled.
	 *
	 * @param user the signed in user
	 * @return what is cached for them
	 */
	private static CachedUserAccess cachedAccessOf(User user) {
		clearCachesIfAccessChanged();
		// The logins are copied first, since the user can sign in or out meanwhile
		List<AccessToken> logins = new ArrayList<>();
		for (AuthProvider login : new ArrayList<>(user.getLogins())) {
			logins.add(user.getAccessToken(login));
		}
		CachedUserAccess cached = USER_ACCESS_CACHE.get(user, key -> new CachedUserAccess(logins));
		if (!cached.isFor(logins)) {
			// Read for other logins of this user, so it is replaced by an empty entry
			cached = new CachedUserAccess(logins);
			USER_ACCESS_CACHE.put(user, cached);
		}
		return cached;
	}

	/**
	 * Clears the caches when {@link AccessChangeVersion#current()} has moved on
	 * since they were filled, which it does after each change of access on this
	 * server. The version is checked again under {@link #CACHE_LOCK}, so threads
	 * that see the change together clear the caches once.
	 */
	private static void clearCachesIfAccessChanged() {
		long version = AccessChangeVersion.current();
		if (version != cachedVersion) {
			synchronized (CACHE_LOCK) {
				if (version != cachedVersion) {
					USER_ACCESS_CACHE.invalidateAll();
					ID_EXISTS_CACHE.invalidateAll();
					PUBLIC_CACHE.invalidateAll();
					DISCOVERABLE_CACHE.invalidateAll();
					// Set after the caches are cleared, so a thread that reads the new
					// version without the lock never finds what was just cleared
					cachedVersion = version;
				}
			}
		}
	}

	/**
	 * The permissions engines and projects give to apps and engines, read from the
	 * security database when they were never read, access was changed on this
	 * server since, or the last read is older than {@link #CACHE_LIFETIME}.
	 * Otherwise the last read is handed back without touching the database.
	 *
	 * @return the permissions in effect
	 * @throws IllegalStateException when they cannot be read
	 */
	private static CachedDelegatedPermissions currentDelegatedPermissions() {
		long version = AccessChangeVersion.current();
		long now = System.nanoTime();
		CachedDelegatedPermissions cached = cachedDelegatedPermissions;
		if (cached != null && cached.version == version && now - cached.readAt < CACHE_LIFETIME.toNanos()) {
			return cached;
		}
		// Checked again under the lock, so threads that find the last read out of
		// date together read the database once and the others take that read
		synchronized (CACHE_LOCK) {
			cached = cachedDelegatedPermissions;
			if (cached == null || cached.version != version || now - cached.readAt >= CACHE_LIFETIME.toNanos()) {
				// Kept with the version taken before the read, so a permission saved
				// while the read runs makes the next call read again
				cached = new CachedDelegatedPermissions(version, now,
						SecurityEngine2EngineUtils.getPermissionsInEffect());
				cachedDelegatedPermissions = cached;
			}
			return cached;
		}
	}

}
