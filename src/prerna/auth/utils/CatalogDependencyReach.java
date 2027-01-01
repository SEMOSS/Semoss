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

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import prerna.auth.utils.CatalogDependencyReader.DependencyLink;

/**
 * Which dependency links a person gets through, walked the way the engine
 * access check lets their calls through: the one rule for the open-app warning
 * ({@link UserCatalogDependencyAccess}), an item's Ontology tab
 * ({@link UserCatalogDependencyGraph}) and an admin's User Access view
 * ({@link SecurityAdminUtils#getUserCatalogAccess}).
 *
 * <p>
 * A walk starts from catalog items (engines and projects) and follows each link
 * down. A path carries the app or agent whose code is behind the calls it
 * makes: a project starts its own path, and a link whose role lets the catalog
 * item act for an app passes it on to the engines below
 * ({@link CatalogDependencyRole#itemCanHaveDelegatedPermissions()}). A link is
 * got through on a path when the person can use the dependency themselves
 * ({@link UserCatalogPermissions#canUse}), or when the dependency gives a
 * delegated permission to the catalog item, or to the app or agent behind the
 * path ({@link SecurityCatalogDependencyUtils#getGranteeForLink}). What a
 * dependency depends on is walked in turn on each path that gets through to it,
 * and nothing is walked below a link a path does not get through.
 * </p>
 *
 * <p>
 * A catalog item reached on several paths, such as a model an app calls itself
 * and through an agent, is walked on each, since the access check asks again
 * for each call. A link is {@link LinkAccess#DELEGATED} only when delegated
 * permissions cover every path that reaches it, and a {@link LinkAccess#GAP}
 * when one path is not covered.
 * </p>
 *
 * <p>
 * The links come from {@link CatalogDependencyLinks} and the delegated
 * permissions from the ones the engine access check keeps, so a walk reads no
 * database.
 * </p>
 */
final class CatalogDependencyReach {

	/** Each link reached, in the order the walk first reached it. */
	private final List<ReachedLink> links;
	/**
	 * The catalog items reached through a delegated permission that the person
	 * cannot use themselves, in order of id.
	 */
	private final Set<String> reachedThroughDelegatedPermission;

	/** What a link means for the person. */
	enum LinkAccess {
		/** They can use the dependency themselves */
		OWN,
		/**
		 * They cannot use the dependency themselves, and a delegated permission covers
		 * every path of theirs that reaches the link
		 */
		DELEGATED,
		/**
		 * They cannot use the dependency themselves, and a path of theirs reaches the
		 * link with no delegated permission to cover it: a call that may fail for them
		 */
		GAP
	}

	/**
	 * A catalog item a walk starts from.
	 *
	 * @param catalogId the engine id or project id
	 * @param isProject whether it is a project, whose calls its own code makes
	 */
	record Start(String catalogId, boolean isProject) {

		/**
		 * A catalog item to start from, by its type.
		 *
		 * @param catalogId   the engine id or project id
		 * @param catalogType its engine type or project type
		 * @return the start
		 */
		static Start of(String catalogId, String catalogType) {
			return new Start(catalogId, CatalogTypes.isProjectType(catalogType));
		}
	}

	/**
	 * A link the walk reached, and what it means for the person.
	 *
	 * @param link        the link
	 * @param access      what it means for them
	 * @param delegatedTo the catalog items, apps and agents whose delegated
	 *                    permissions cover the link on the paths that are covered,
	 *                    in order of id; empty when they can use the dependency
	 *                    themselves, or no path is covered
	 */
	record ReachedLink(DependencyLink link, LinkAccess access, Set<String> delegatedTo) {
	}

	/**
	 * Where a path stands: a catalog item, and the app or agent whose code is
	 * behind the calls the item makes on that path.
	 *
	 * @param catalogId      the engine id or project id
	 * @param appBehindCalls the project id of the app or agent, or null when the
	 *                       item is called for the person alone
	 */
	private record Step(String catalogId, String appBehindCalls) {
	}

	/**
	 * What the paths that reach one link found, as the walk goes.
	 */
	private static final class LinkPaths {

		/** The link */
		private final DependencyLink link;
		/** Whether the person can use its dependency themselves */
		private final boolean canUseDependency;
		/** Who holds the delegated permission on each path that is covered */
		private final Set<String> delegatedTo = new TreeSet<>();
		/** Whether a path reaches the link with nothing to cover it */
		private boolean hasUncoveredPath;

		/**
		 * Starts with no path followed to the link.
		 *
		 * @param link             the link
		 * @param canUseDependency whether the person can use its dependency themselves
		 */
		private LinkPaths(DependencyLink link, boolean canUseDependency) {
			this.link = link;
			this.canUseDependency = canUseDependency;
		}

		/**
		 * What the link means for the person, from every path that reached it.
		 *
		 * @return the link and its access
		 */
		private ReachedLink toReachedLink() {
			// Their own access comes first; otherwise one path with nothing to cover it
			// makes the link a gap, and it is delegated only when every path was covered
			LinkAccess access = this.canUseDependency ? LinkAccess.OWN
					: this.hasUncoveredPath ? LinkAccess.GAP : LinkAccess.DELEGATED;
			return new ReachedLink(this.link, access, Collections.unmodifiableSet(this.delegatedTo));
		}
	}

	/**
	 * Holds what a finished walk found.
	 *
	 * @param links                             each link reached, in the order the
	 *                                          walk first reached it
	 * @param reachedThroughDelegatedPermission the ids of the catalog items reached
	 *                                          through a delegated permission that
	 *                                          the person cannot use themselves, in
	 *                                          order
	 */
	private CatalogDependencyReach(List<ReachedLink> links, Set<String> reachedThroughDelegatedPermission) {
		this.links = Collections.unmodifiableList(links);
		this.reachedThroughDelegatedPermission = Collections.unmodifiableSet(reachedThroughDelegatedPermission);
	}

	/**
	 * Walks every path from every engine and project the person can use themselves,
	 * as an admin's User Access view shows them.
	 *
	 * @param permissions the person's permissions
	 * @return the links reached, and the catalog items reached through delegated
	 *         permissions
	 * @throws IllegalStateException when the links cannot be read
	 */
	static CatalogDependencyReach fromEverythingUsable(UserCatalogPermissions permissions) {
		// Every engine and every project the person can use themselves is a place
		// their calls can start from
		List<Start> starts = new ArrayList<>();
		permissions.accessByEngineId().keySet().forEach(engineId -> starts.add(new Start(engineId, false)));
		permissions.accessByProjectId().keySet().forEach(projectId -> starts.add(new Start(projectId, true)));
		return walk(permissions, starts);
	}

	/**
	 * Walks every path from a set of catalog items, a level of links at a time.
	 *
	 * @param permissions the person's permissions
	 * @param starts      the catalog items to start from
	 * @return the links reached, and the catalog items reached through delegated
	 *         permissions
	 * @throws IllegalStateException when the links cannot be read
	 */
	static CatalogDependencyReach walk(UserCatalogPermissions permissions, Collection<Start> starts) {
		Map<String, LinkPaths> pathsByEdgeId = new LinkedHashMap<>();
		Set<String> reachedThroughDelegatedPermission = new TreeSet<>();
		Set<Step> walked = new HashSet<>();
		List<Step> level = new ArrayList<>();
		// A project starts a path with its own code behind the calls, and an engine
		// starts one where it is called for the person alone
		for (Start start : starts) {
			Step step = new Step(start.catalogId(), start.isProject() ? start.catalogId() : null);
			if (walked.add(step)) {
				level.add(step);
			}
		}
		while (!level.isEmpty()) {
			// The paths standing at each catalog item of this level, so the links of every
			// item on the level are read together, and each link is tried once for every
			// path that stands at the item that has it
			Map<String, List<Step>> stepsByCatalogId = new LinkedHashMap<>();
			for (Step step : level) {
				stepsByCatalogId.computeIfAbsent(step.catalogId(), id -> new ArrayList<>()).add(step);
			}
			List<Step> nextLevel = new ArrayList<>();
			for (DependencyLink link : CatalogDependencyReader.readDependenciesOf(stepsByCatalogId.keySet())) {
				// Whether the person can use the dependency is the same on every path, so it
				// is read once, by the first path that reaches the link
				LinkPaths paths = pathsByEdgeId.computeIfAbsent(link.edgeId(),
						edgeId -> new LinkPaths(link, permissions.canUse(link.dependencyId(), link.dependencyType())));
				for (Step step : stepsByCatalogId.get(link.catalogId())) {
					// The grantee whose delegated permission lets this path's call through: the
					// catalog item that has the dependency, or the app or agent behind the path's
					// calls. Not asked when the person can use the dependency themselves
					String grantee = paths.canUseDependency ? null
							: SecurityCatalogDependencyUtils.getGranteeForLink(link.catalogId(), link.catalogType(),
									link.dependencyId(), link.dependencyType(), link.role(), step.appBehindCalls());
					// Nothing lets this path's call through: the link is a gap, and this path
					// stops here, so nothing below the dependency is walked on it
					if (!paths.canUseDependency && grantee == null) {
						paths.hasUncoveredPath = true;
						continue;
					}
					// A delegated permission lets this path's call through, so its grantee is
					// one that covers the link, and the dependency is reached through it
					if (grantee != null) {
						paths.delegatedTo.add(grantee);
						reachedThroughDelegatedPermission.add(link.dependencyId());
					}
					// The path goes on below the dependency, with the app or agent behind the
					// calls the dependency makes. A step already walked ends there, which ends a
					// cycle, while the same catalog item reached for another app is a new step
					Step next = new Step(link.dependencyId(), appBehindCallsOf(link, step.appBehindCalls()));
					if (walked.add(next)) {
						nextLevel.add(next);
					}
				}
			}
			level = nextLevel;
		}
		// Each link's access, from every path that reached it
		List<ReachedLink> reachedLinks = new ArrayList<>(pathsByEdgeId.size());
		pathsByEdgeId.values().forEach(paths -> reachedLinks.add(paths.toReachedLink()));
		return new CatalogDependencyReach(reachedLinks, reachedThroughDelegatedPermission);
	}

	/**
	 * Each link reached, and what it means for the person.
	 *
	 * @return the links, in the order the walk first reached them: a level of links
	 *         at a time, and within a level in the order of the catalog item, the
	 *         dependency and the role
	 */
	List<ReachedLink> links() {
		return this.links;
	}

	/**
	 * The catalog items the person reaches only through a delegated permission:
	 * they cannot use them themselves, and a path got through to them.
	 *
	 * @return their ids, in order
	 */
	Set<String> reachedThroughDelegatedPermission() {
		return this.reachedThroughDelegatedPermission;
	}

	/**
	 * The app or agent whose code is behind the calls a dependency makes: the
	 * dependency itself when it is a project, or the one behind the catalog item
	 * that depends on it when the link's role lets that catalog item act for an app
	 * ({@link CatalogDependencyRole#itemCanHaveDelegatedPermissions()}).
	 *
	 * @param link           the link that reaches the dependency
	 * @param appBehindCalls the project id of the app or agent behind the calls of
	 *                       the catalog item that depends on it, or null
	 * @return the project id, or null when the dependency is called for the person
	 *         alone
	 */
	private static String appBehindCallsOf(DependencyLink link, String appBehindCalls) {
		// A project, such as an agent an app calls, makes its calls with its own code
		if (CatalogTypes.isProjectType(link.dependencyType())) {
			return link.dependencyId();
		}
		// An engine called for an app keeps calling for that app, except through a
		// block's engine or an automation's node, which run as the signed in user
		return link.role().itemCanHaveDelegatedPermissions() ? appBehindCalls : null;
	}
}
