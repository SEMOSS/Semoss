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
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import prerna.auth.utils.CatalogDependencyReader.DependencyLink;

/**
 * Every catalog dependency link, read from the security database in one query
 * and cached, so the reads that follow links all the way, such as the graph of
 * the whole platform and the paths a person's calls take
 * ({@link CatalogDependencyReach}), answer from memory.
 *
 * <p>
 * The links are read again as soon as a link is written on this server
 * ({@link #markChanged()}), and no later than {@link #CACHE_LIFETIME} after a
 * link written on another server of a cluster. Each read is one complete,
 * unchangeable snapshot, replaced as a whole, so a reader always sees the links
 * of one moment.
 * </p>
 */
final class CatalogDependencyLinks {

	/**
	 * How long a read is used before the links are read again. It is also the
	 * longest a link written on another server of a cluster takes to show here.
	 */
	private static final Duration CACHE_LIFETIME = Duration.ofSeconds(30);
	/** Held while the links are read again, so only one thread reads them. */
	private static final Object CACHE_LOCK = new Object();
	/**
	 * Moved on after every write to the links on this server has committed, so a
	 * read made before it is read again.
	 */
	private static final AtomicLong VERSION = new AtomicLong();

	/** The last read; null until the first. */
	private static volatile CatalogDependencyLinks current;

	/** The {@link #VERSION} this read was made under. */
	private final long version;
	/** When this read was made, as {@link System#nanoTime()}. */
	private final long readAt;
	/**
	 * Every link, in the order of the catalog item that has the dependency, the
	 * dependency and the role, as the security database sorts them.
	 */
	private final List<DependencyLink> links;
	/**
	 * Where each catalog item's links to what it depends on are in {@link #links}.
	 */
	private final Map<String, List<Integer>> positionsByCatalogId;
	/** Where the links to each dependency are in {@link #links}. */
	private final Map<String, List<Integer>> positionsByDependencyId;

	/**
	 * Holds one read of the links, with the places each catalog item and each
	 * dependency has in it.
	 *
	 * @param version the {@link #VERSION} the links were read under
	 * @param readAt  when they were read, as {@link System#nanoTime()}
	 * @param links   every link, in the order the security database sorts them
	 */
	private CatalogDependencyLinks(long version, long readAt, List<DependencyLink> links) {
		this.version = version;
		this.readAt = readAt;
		this.links = Collections.unmodifiableList(new ArrayList<>(links));
		// Each link's position under both of its ids, so a walk down or up finds a
		// catalog item's links without scanning every link
		Map<String, List<Integer>> byCatalogId = new HashMap<>();
		Map<String, List<Integer>> byDependencyId = new HashMap<>();
		for (int position = 0; position < this.links.size(); position++) {
			DependencyLink link = this.links.get(position);
			byCatalogId.computeIfAbsent(link.catalogId(), id -> new ArrayList<>()).add(position);
			byDependencyId.computeIfAbsent(link.dependencyId(), id -> new ArrayList<>()).add(position);
		}
		this.positionsByCatalogId = byCatalogId;
		this.positionsByDependencyId = byDependencyId;
	}

	/**
	 * The links as last read, read again first when they were never read, a link
	 * was written on this server since, or the last read is older than
	 * {@link #CACHE_LIFETIME}.
	 *
	 * @return the links
	 * @throws IllegalStateException when they cannot be read
	 */
	static CatalogDependencyLinks current() {
		// The last read is still current: handed back without taking the lock
		CatalogDependencyLinks read = current;
		if (isCurrent(read, VERSION.get(), System.nanoTime())) {
			return read;
		}
		synchronized (CACHE_LOCK) {
			// The version is taken before the links are read, so a write that commits
			// while they are read moves the version past this read, and the next call
			// reads them again
			long version = VERSION.get();
			long now = System.nanoTime();
			// Another thread may have read the links while this one waited for the lock
			read = current;
			if (!isCurrent(read, version, now)) {
				read = new CatalogDependencyLinks(version, now, CatalogDependencyReader.queryAllLinks());
				current = read;
			}
			return read;
		}
	}

	/**
	 * Marks the links as changed, so the next read reads them again. Every write to
	 * CATALOGDEPENDENCIES calls it once its transaction has committed: a read made
	 * while the transaction was open is then not kept under the new version.
	 */
	static void markChanged() {
		VERSION.incrementAndGet();
	}

	/**
	 * Every link.
	 *
	 * @return the links, in the order of the catalog item that has the dependency,
	 *         the dependency and the role
	 */
	List<DependencyLink> all() {
		return this.links;
	}

	/**
	 * What a set of catalog items depend on: the links whose catalog item is one of
	 * them.
	 *
	 * @param catalogIds the engine ids and project ids
	 * @return the links, in the order {@link #all()} has them
	 */
	List<DependencyLink> dependenciesOf(Collection<String> catalogIds) {
		return linksAt(this.positionsByCatalogId, catalogIds);
	}

	/**
	 * What depends on a set of catalog items: the links whose dependency is one of
	 * them.
	 *
	 * @param catalogIds the engine ids and project ids
	 * @return the links, in the order {@link #all()} has them
	 */
	List<DependencyLink> dependentsOf(Collection<String> catalogIds) {
		return linksAt(this.positionsByDependencyId, catalogIds);
	}

	/**
	 * The links of a set of catalog items from one of the two indexes.
	 *
	 * @param positionsById where each catalog item's links are in {@link #links}
	 * @param catalogIds    the engine ids and project ids; one given twice counts
	 *                      once
	 * @return the links, in the order {@link #all()} has them
	 */
	private List<DependencyLink> linksAt(Map<String, List<Integer>> positionsById, Collection<String> catalogIds) {
		// An id given twice is looked up once, so no link is listed twice
		List<Integer> positions = new ArrayList<>();
		for (String catalogId : new LinkedHashSet<>(catalogIds)) {
			positions.addAll(positionsById.getOrDefault(catalogId, List.of()));
		}
		// Positions in order give the links in the order the security database sorted
		// them, whatever order the ids came in
		Collections.sort(positions);
		List<DependencyLink> found = new ArrayList<>(positions.size());
		for (int position : positions) {
			found.add(this.links.get(position));
		}
		return found;
	}

	/**
	 * Whether a read can be handed back as it is.
	 *
	 * @param read    the read, or null when there is none
	 * @param version the {@link #VERSION} now
	 * @param now     the time now, as {@link System#nanoTime()}
	 * @return whether it was made under the version now and less than
	 *         {@link #CACHE_LIFETIME} ago
	 */
	private static boolean isCurrent(CatalogDependencyLinks read, long version, long now) {
		// No link was written on this server since the read, and a link written on
		// another server has had no more than CACHE_LIFETIME to show
		return read != null && read.version == version && now - read.readAt < CACHE_LIFETIME.toNanos();
	}
}
