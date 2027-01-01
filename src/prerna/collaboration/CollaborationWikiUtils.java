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
package prerna.collaboration;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.ToLongFunction;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.api.Status;
import org.javatuples.Pair;

import prerna.auth.AccessToken;
import prerna.auth.User;
import prerna.cluster.util.ClusterUtil;
import prerna.util.AssetUtility;
import prerna.util.Constants;
import prerna.util.Utility;
import prerna.util.git.GitRepoGuard;

/**
 * Helpers for the owner's persistent OKF v0.2 Markdown knowledge wiki stored at
 * {@code USER_ROOT/version/assets/llm-wiki}. Provides safe Java CRUD for
 * reactors, prompt index injection, and git snapshots without escaping user
 * assets.
 */
public final class CollaborationWikiUtils {

	private static final Logger classLogger = LogManager.getLogger(CollaborationWikiUtils.class);

	public static final String WIKI_DIR = "llm-wiki";
	private static final String SOURCES_PREFIX = "references/sources/";
	private static final String ARCHIVE_PREFIX = "_archive/";
	private static final int WIKI_VERSION = 2;
	private static final List<String> FOLDERS = List.of("concepts", "analyses", "references", "references/sources");
	private static final Set<String> SYSTEM_FILES = Set.of("index.md", "log.md", "schema.md");
	private static final Pattern ARCHIVE_LOG = Pattern.compile("^log-\\d{4}\\.md$");
	private static final Pattern INLINE_AT = Pattern.compile("\\bat\\s*:\\s*([^,}\\r\\n]+)");
	// "- [Title](/concepts/page.md) - summary"
	private static final Pattern INDEX_ENTRY = Pattern.compile("^\\s*[-*] .*?\\]\\(/?([^)]+\\.md)\\)");
	private static final int MAX_PROMPT_INDEX_CHARS = 2_500;
	// a burst of wiki writes becomes one push this long after the first
	private static final long PUSH_DELAY_SECONDS = 10;
	private static final ScheduledExecutorService PUSHER = Executors.newSingleThreadScheduledExecutor(r -> {
		Thread t = new Thread(r, "wiki-cluster-push");
		t.setDaemon(true);
		return t;
	});
	// asset projects with a push waiting, and what
	// the wiki looked like at each one's last push
	private static final Set<String> PUSH_PENDING = ConcurrentHashMap.newKeySet();
	private static final Map<String, Long> PUSHED = new ConcurrentHashMap<>();
	private static final int MAX_RECENT_LOG_LINES = 25;
	private static final int MAX_SUMMARY_CHARS = 180;
	private static final String GENERATOR = "semoss-agent/llm-wiki";

	private CollaborationWikiUtils() {
	}

	/**
	 * Resolves {@code USER_ROOT/version/assets/llm-wiki} for the signed-in owner,
	 * or null if unavailable.
	 */
	public static Path wikiDir(User user) {
		if (user == null || user.getPrimaryLogin() == null) {
			return null;
		}
		String projectId = user.getAssetProjectId(user.getPrimaryLogin());
		if (projectId == null || projectId.isBlank()) {
			return null;
		}
		String assetsFolder = AssetUtility.getUserAssetFolder("Asset", projectId);
		if (assetsFolder == null || assetsFolder.isBlank()) {
			return null;
		}
		return Path.of(assetsFolder, WIKI_DIR).toAbsolutePath().normalize();
	}

	/**
	 * Commits what changed under the wiki to the owner's asset repository
	 * (version/), so any edit, by the agent or by hand, can be reverted. A problem
	 * is logged and no more. Only the wiki folder is committed.
	 */
	public static void snapshot(User user, String message) {
		commit(user, message);
		schedulePush(user);
	}

	private static void commit(User user, String message) {
		Path root = wikiDir(user);
		if (root == null || !Files.isRegularFile(root.resolve("index.md"), LinkOption.NOFOLLOW_LINKS)) {
			return;
		}
		Path repo = root.getParent() == null ? null : root.getParent().getParent();
		if (repo == null || !Files.isDirectory(repo.resolve(".git"), LinkOption.NOFOLLOW_LINKS)) {
			return;
		}
		String pattern = repo.relativize(root).toString().replace('\\', '/');
		synchronized (wikiLock(user)) {
			try (Git git = GitRepoGuard.open(repo.toFile())) {
				// text pages only: a captured PDF or Office file
				// would stay in the repository's history for good
				try (Stream<Path> walk = Files.walk(root)) {
					for (Path file : walk.filter(p -> Files.isRegularFile(p, LinkOption.NOFOLLOW_LINKS))
							.filter(p -> !isHiddenRel(root, p)).filter(CollaborationWikiUtils::isTextFile).toList()) {
						git.add().addFilepattern(pattern + "/" + root.relativize(file).toString().replace('\\', '/'))
								.call();
					}
				}
				// stages deletions and edits of what the repository already tracks
				git.add().setUpdate(true).addFilepattern(pattern).call();
				Status status = git.status().addPath(pattern).call();
				if (status.getAdded().isEmpty() && status.getChanged().isEmpty() && status.getRemoved().isEmpty()) {
					return;
				}
				AccessToken login = user.getAccessToken(user.getPrimaryLogin());
				String author = login == null || login.getResolvedUsername() == null ? "SEMOSS"
						: login.getResolvedUsername();
				String email = login == null || login.getEmail() == null ? "semoss@semoss.org" : login.getEmail();
				git.commit().setOnly(pattern).setMessage(message).setAuthor(author, email).call();
			} catch (Exception e) {
				classLogger.error("A change to the wiki could not be recorded in git", e);
			}
		}
	}

	/**
	 * On a cluster, queues a push of the owner's asset project when the wiki
	 * differs from what was last pushed, so pages survive a pod restart. Pushes are
	 * delayed and merged, and a failed one is logged and no more.
	 */
	private static void schedulePush(User user) {
		if (!ClusterUtil.IS_CLUSTER) {
			return;
		}
		Path root = wikiDir(user);
		if (root == null || !Files.isDirectory(root, LinkOption.NOFOLLOW_LINKS)) {
			return;
		}
		String projectId = user.getAssetProjectId(user.getPrimaryLogin());
		Long last = PUSHED.get(projectId);
		if (last != null && last == fingerprint(root)) {
			return;
		}
		if (PUSH_PENDING.add(projectId)) {
			PUSHER.schedule(() -> pushNow(projectId, root), PUSH_DELAY_SECONDS, TimeUnit.SECONDS);
		}
	}

	private static void pushNow(String projectId, Path root) {
		// cleared first, so a write during the push queues another
		PUSH_PENDING.remove(projectId);
		try {
			long seen = fingerprint(root);
			ClusterUtil.pushUserAsset(projectId);
			PUSHED.put(projectId, seen);
		} catch (Exception e) {
			classLogger.error("The wiki could not be pushed to cluster storage", e);
		}
	}

	/**
	 * A number that changes when any file under the wiki is added, removed, resized
	 * or touched.
	 */
	private static long fingerprint(Path root) {
		long sum = 0;
		try (Stream<Path> walk = Files.walk(root)) {
			for (Path file : walk.filter(p -> Files.isRegularFile(p, LinkOption.NOFOLLOW_LINKS)).toList()) {
				long size = 0;
				long modified = 0;
				try {
					size = Files.size(file);
					modified = Files.getLastModifiedTime(file, LinkOption.NOFOLLOW_LINKS).toMillis();
				} catch (IOException e) {
					// removed while walking: counts as gone
					continue;
				}
				sum += (root.relativize(file).toString().hashCode() * 31L + size) * 31L + modified;
			}
		} catch (IOException e) {
			classLogger.warn("Could not read the wiki to check for changes", e);
		}
		return sum;
	}

	/** Pages and notes the wiki keeps in git; a binary capture is not. */
	private static boolean isTextFile(Path file) {
		String name = file.getFileName().toString().toLowerCase(Locale.ROOT);
		return name.endsWith(".md") || name.endsWith(".txt") || name.endsWith(".json") || name.endsWith(".yaml")
				|| name.endsWith(".yml") || name.endsWith(".csv");
	}

	/** Whether {@code index.md} exists in the owner's user-asset wiki bundle. */
	public static boolean exists(User user) {
		try {
			Path dir = wikiDir(user);
			return dir != null && Files.isRegularFile(dir.resolve("index.md"), LinkOption.NOFOLLOW_LINKS);
		} catch (RuntimeException e) {
			classLogger.debug("Could not check wiki existence: {}", e.getMessage());
			return false;
		}
	}

	/**
	 * Prompt section injected for interactive Collaboration chats (index +
	 * tool/skill hint).
	 */
	public static String promptBlock(User user) {
		return promptBlock(user, false, null);
	}

	/**
	 * Prompt section for the owner's knowledge wiki. When {@code indexOnly} is true
	 * (for tool-less routines), emits only the compact index when present and omits
	 * skill/tool update instructions. {@code request} is what the chat is about,
	 * for choosing which notes to list when they do not all fit. Never throws.
	 */
	public static String promptBlock(User user, boolean indexOnly, String request) {
		try {
			Path dir = wikiDir(user);
			if (dir == null) {
				return "";
			}
			Path index = dir.resolve("index.md");
			if (!Files.isRegularFile(index, LinkOption.NOFOLLOW_LINKS)) {
				if (indexOnly) {
					return "";
				}
				return "## Your notes (personal knowledge wiki, USER_ROOT/version/assets/llm-wiki)\n"
						+ "Not initialized yet. When the owner asks to save something for later chats or to start a wiki, load "
						+ "collaboration/references/wiki/llm-wiki.md and initialize it with wiki.init(...).";
			}
			String raw = Files.readString(index, StandardCharsets.UTF_8);
			String capped = capIndex(raw, request, path -> dir.resolve(path).toFile().lastModified());
			if (indexOnly) {
				return "## Owner's knowledge wiki index\n" + capped;
			}
			return "## Your notes (personal knowledge wiki, USER_ROOT/version/assets/llm-wiki)\n"
					+ "Read relevant pages alongside live Microsoft 365 tools when they help. When the owner asks to save or "
					+ "update something here, load collaboration/references/wiki/llm-wiki.md first.\n\n" + capped;
		} catch (IOException | RuntimeException e) {
			classLogger.warn("Could not read wiki index for prompt injection: {}", e.getMessage());
			return "";
		}
	}

	/** Lists all Markdown pages and recent log lines in the owner's wiki bundle. */
	public static Map<String, Object> listBundle(User user) {
		Path root = requireWikiDir(user);
		boolean hasIndex = Files.isRegularFile(root.resolve("index.md"), LinkOption.NOFOLLOW_LINKS);
		List<Map<String, Object>> pages = new ArrayList<>();
		if (Files.isDirectory(root, LinkOption.NOFOLLOW_LINKS)) {
			try (Stream<Path> walk = Files.walk(root)) {
				List<Path> mdFiles = walk.filter(p -> Files.isRegularFile(p, LinkOption.NOFOLLOW_LINKS))
						.filter(p -> !isHiddenRel(root, p)).filter(p -> p.getFileName().toString().endsWith(".md"))
						.toList();
				for (Path file : mdFiles) {
					String rel = root.relativize(file).toString().replace('\\', '/');
					String content = Files.readString(file, StandardCharsets.UTF_8);
					pages.add(describePage(rel, content, file));
				}
			} catch (IOException e) {
				throw new IllegalStateException("Could not list wiki bundle: " + e.getMessage(), e);
			}
		}
		pages.sort(Comparator.comparingInt((Map<String, Object> m) -> systemSortOrder(String.valueOf(m.get("path"))))
				.thenComparing(m -> String.valueOf(m.get("path"))));

		List<String> recentLog = readRecentLog(root.resolve("log.md"));
		Map<String, Object> out = new LinkedHashMap<>();
		out.put("exists", hasIndex);
		out.put("pageCount", pages.size());
		int version = wikiVersion(root);
		out.put("wikiVersion", version);
		out.put("latestWikiVersion", WIKI_VERSION);
		out.put("activePageCount", pages.stream().filter(p -> isActiveCompiled((String) p.get("path"))).count());
		out.put("setupState", setupState(root, version));
		out.put("pages", pages);
		out.put("recentLog", recentLog);
		return out;
	}

	/** Reads one Markdown page from the owner's wiki bundle. */
	public static Map<String, Object> readPage(User user, String relPath) {
		Path root = requireWikiDir(user);
		Path target = resolveSafe(root, relPath);
		if (!Files.isRegularFile(target, LinkOption.NOFOLLOW_LINKS)) {
			throw new IllegalArgumentException("Wiki page not found: " + normalizeRel(root, target));
		}
		try {
			String rel = normalizeRel(root, target);
			String content = Files.readString(target, StandardCharsets.UTF_8);
			Map<String, Object> meta = describePage(rel, content, target);
			Map<String, Object> out = new LinkedHashMap<>();
			out.put("path", rel);
			out.put("content", content);
			out.put("title", meta.get("title"));
			out.put("type", meta.get("type"));
			out.put("status", meta.get("status"));
			out.put("updated", meta.get("updated"));
			out.put("readonly", meta.get("readonly"));
			return out;
		} catch (IOException e) {
			throw new IllegalStateException("Could not read wiki page: " + e.getMessage(), e);
		}
	}

	/**
	 * Writes a Markdown page (never overwriting immutable
	 * {@code references/sources/*}).
	 */
	public static Map<String, Object> writePage(User user, String relPath, String content, String logEntry) {
		return writePage(user, relPath, content, logEntry, false);
	}

	static Map<String, Object> writePage(User user, String relPath, String content, String logEntry,
			boolean createOnly) {
		if (content == null) {
			throw new IllegalArgumentException("content is required");
		}
		synchronized (wikiLock(user)) {
			Path root = requireWikiDir(user);
			Path target = resolveSafe(root, relPath);
			String rel = normalizeRel(root, target);
			if (isReadonly(rel)) {
				throw new IllegalArgumentException("Source captures under references/sources/ are immutable: " + rel);
			}
			if (!Files.exists(target, LinkOption.NOFOLLOW_LINKS) && isActiveCompiled(rel)) {
				int cap = maxActivePages();
				int activeCount = cap > 0 ? countActivePagesLocked(root) : 0;
				if (cap > 0 && activeCount >= cap) {
					throw new IllegalArgumentException("Active notes cap reached (" + activeCount + "/" + cap
							+ "); update an existing note or archive an inactive one first.");
				}
			}
			try {
				if (target.getParent() != null) {
					Files.createDirectories(target.getParent());
				}
				if (createOnly) {
					Files.writeString(target, content, StandardCharsets.UTF_8,
							java.nio.file.StandardOpenOption.CREATE_NEW);
				} else {
					Files.writeString(target, content, StandardCharsets.UTF_8);
				}
			} catch (java.nio.file.FileAlreadyExistsException e) {
				throw new IllegalArgumentException("Note already exists: " + rel, e);
			} catch (IOException e) {
				throw new IllegalStateException("Could not write wiki page: " + e.getMessage(), e);
			}
			if (logEntry != null && !logEntry.isBlank() && !"log.md".equals(rel)) {
				prependLogLocked(root, logEntry);
			}
			Map<String, Object> meta = describePage(rel, content, target);
			Map<String, Object> out = new LinkedHashMap<>();
			out.put("saved", true);
			out.put("path", rel);
			out.put("title", meta.get("title"));
			out.put("status", meta.get("status"));
			out.put("updated", meta.get("updated"));
			return out;
		}
	}

	/**
	 * Deletes a non-system, non-source wiki page and optionally records a log
	 * entry.
	 */
	public static boolean deletePage(User user, String relPath, String logEntry) {
		synchronized (wikiLock(user)) {
			Path root = requireWikiDir(user);
			Path target = resolveSafe(root, relPath);
			String rel = normalizeRel(root, target);
			if (isSystemFile(rel)) {
				throw new IllegalArgumentException("System wiki file cannot be deleted: " + rel);
			}
			try {
				// a source the owner deletes takes the file it describes with it; only the
				// owner's own delete gets here
				if (isReadonly(rel) && Files.isRegularFile(target, LinkOption.NOFOLLOW_LINKS)) {
					String resource = parseFrontmatter(Files.readString(target, StandardCharsets.UTF_8))
							.get("resource");
					if (resource != null && resource.startsWith("/")
							&& !resource.toLowerCase(Locale.ROOT).endsWith(".md")) {
						Path binary = resolveSafe(root, resource);
						if (isReadonly(normalizeRel(root, binary))) {
							Files.deleteIfExists(binary);
						}
					}
				}
				boolean deleted = Files.deleteIfExists(target);
				if (deleted) {
					removeIndexEntryLocked(root, rel);
				}
				if (deleted && logEntry != null && !logEntry.isBlank()) {
					prependLogLocked(root, logEntry);
				}
				return deleted;
			} catch (IOException e) {
				throw new IllegalStateException("Could not delete wiki page: " + e.getMessage(), e);
			}
		}
	}

	/**
	 * Moves an active compiled page into {@code _archive/}, removes it from
	 * {@code index.md}, and logs it.
	 */
	public static Map<String, Object> archivePage(User user, String relPath, String reason) {
		synchronized (wikiLock(user)) {
			Path root = requireWikiDir(user);
			Path target = resolveSafe(root, relPath);
			String rel = normalizeRel(root, target);
			if (!Files.isRegularFile(target, LinkOption.NOFOLLOW_LINKS)) {
				throw new IllegalArgumentException("Wiki page not found: " + rel);
			}
			if (isSystemFile(rel) || isReadonly(rel) || isArchived(rel)) {
				throw new IllegalArgumentException("Cannot archive system, source, or already-archived page: " + rel);
			}
			String destRel = ARCHIVE_PREFIX + rel;
			Path dest = resolveSafe(root, destRel);
			try {
				if (dest.getParent() != null) {
					Files.createDirectories(dest.getParent());
				}
				Files.move(target, dest, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
				removeIndexEntryLocked(root, rel);
				String note = reason == null || reason.isBlank() ? "Archived inactive note" : reason.trim();
				prependLogLocked(root, "**Archive**: Moved `" + rel + "` to `" + destRel + "` (" + note + ").");
			} catch (IOException e) {
				throw new IllegalStateException("Could not archive wiki page: " + e.getMessage(), e);
			}
			Map<String, Object> out = new LinkedHashMap<>();
			out.put("archived", true);
			out.put("from", rel);
			out.put("to", destRel);
			return out;
		}
	}

	/**
	 * Surgically replaces or appends one H2 section in a compiled page, preserving
	 * frontmatter and other sections.
	 */
	public static Map<String, Object> patchSection(User user, String relPath, String heading, String sectionContent,
			String mode, String logEntry) {
		String targetHeading = heading == null ? "" : heading.replaceFirst("^#+\\s*", "").trim();
		if (targetHeading.isEmpty()) {
			throw new IllegalArgumentException("heading is required");
		}
		String patchMode = mode == null || mode.isBlank() ? "replace" : mode.trim().toLowerCase(Locale.ROOT);
		if (!"replace".equals(patchMode) && !"append".equals(patchMode)) {
			throw new IllegalArgumentException("mode must be replace or append");
		}
		synchronized (wikiLock(user)) {
			Path root = requireWikiDir(user);
			Path target = resolveSafe(root, relPath);
			String rel = normalizeRel(root, target);
			if (!Files.isRegularFile(target, LinkOption.NOFOLLOW_LINKS)) {
				throw new IllegalArgumentException("Wiki page not found: " + rel);
			}
			if (isReadonly(rel)) {
				throw new IllegalArgumentException("Source captures under references/sources/ are immutable: " + rel);
			}
			try {
				String raw = Files.readString(target, StandardCharsets.UTF_8);
				List<String> lines = new ArrayList<>(List.of(raw.split("\\R", -1)));
				int fmEnd = -1;
				if (!lines.isEmpty() && "---".equals(lines.get(0).trim())) {
					for (int i = 1; i < lines.size(); i++) {
						if ("---".equals(lines.get(i).trim())) {
							fmEnd = i;
							break;
						}
					}
				}
				int bodyStart = fmEnd >= 0 ? fmEnd + 1 : 0;
				int secStart = -1;
				int secEnd = lines.size();
				boolean inFence = false;
				for (int i = bodyStart; i < lines.size(); i++) {
					String line = lines.get(i);
					if (line.startsWith("```")) {
						inFence = !inFence;
					}
					if (!inFence && line.startsWith("## ")) {
						String found = line.substring(3).trim();
						if (secStart < 0 && found.equalsIgnoreCase(targetHeading)) {
							secStart = i;
						} else if (secStart >= 0) {
							secEnd = i;
							break;
						}
					}
				}
				List<String> block = new ArrayList<>();
				if (sectionContent != null && !sectionContent.isBlank()) {
					for (String ln : sectionContent.trim().split("\\R")) {
						block.add(ln.stripTrailing());
					}
				}
				List<String> next = new ArrayList<>();
				if (secStart >= 0) {
					// footnote definitions that close the page stay after the new section text
					int bodyEnd = secEnd == lines.size() ? footnotesStart(lines, secStart + 1, secEnd) : secEnd;
					next.addAll(lines.subList(0, secStart));
					next.add(lines.get(secStart));
					next.add("");
					if ("append".equals(patchMode)) {
						List<String> existing = new ArrayList<>(lines.subList(secStart + 1, bodyEnd));
						while (!existing.isEmpty() && existing.get(0).isBlank()) {
							existing.remove(0);
						}
						while (!existing.isEmpty() && existing.get(existing.size() - 1).isBlank()) {
							existing.remove(existing.size() - 1);
						}
						if (existing.size() == 1 && "_None recorded yet._".equals(existing.get(0).trim())) {
							existing.clear();
						}
						next.addAll(existing);
						// a new bullet joins the list above it without a blank line
						boolean joinsList = !existing.isEmpty() && !block.isEmpty()
								&& existing.get(existing.size() - 1).trim().startsWith("- ")
								&& block.get(0).trim().startsWith("- ");
						if (!existing.isEmpty() && !block.isEmpty() && !joinsList) {
							next.add("");
						}
					}
					next.addAll(block);
					next.add("");
					next.addAll(lines.subList(bodyEnd, lines.size()));
				} else {
					next.addAll(lines);
					while (!next.isEmpty() && next.get(next.size() - 1).isBlank()) {
						next.remove(next.size() - 1);
					}
					next.add("");
					next.add("## " + targetHeading);
					next.add("");
					next.addAll(block);
				}
				String now = DateTimeFormatter.ISO_INSTANT
						.format(Instant.now().truncatedTo(java.time.temporal.ChronoUnit.SECONDS));
				if (fmEnd > 0) {
					for (int i = 1; i < fmEnd && i < next.size(); i++) {
						if (next.get(i).startsWith("generated:")) {
							next.set(i, INLINE_AT.matcher(next.get(i)).replaceFirst("at: " + now));
							break;
						}
					}
				}
				String updated = String.join("\n", next).stripTrailing() + "\n";
				Files.writeString(target, updated, StandardCharsets.UTF_8);
				String note = logEntry != null && !logEntry.isBlank() ? logEntry
						: "**Update**: Patched `## " + targetHeading + "` in `" + rel + "` (" + patchMode + ").";
				prependLogLocked(root, note);
				Map<String, Object> out = new LinkedHashMap<>();
				out.put("saved", true);
				out.put("path", rel);
				out.put("heading", targetHeading);
				out.put("mode", patchMode);
				return out;
			} catch (IOException e) {
				throw new IllegalStateException("Could not patch wiki page: " + e.getMessage(), e);
			}
		}
	}

	/**
	 * The administrator's limit on compiled pages (COLLAB_WIKI_MAX_PAGES); 0 when
	 * there is none, as by default.
	 */
	public static int maxActivePages() {
		String raw = Utility.getDIHelperProperty(Constants.COLLAB_WIKI_MAX_PAGES);
		if (raw != null && !raw.isBlank()) {
			try {
				return Math.max(5, Integer.parseInt(raw.trim()));
			} catch (NumberFormatException ignored) {
			}
		}
		return 0;
	}

	private static boolean isArchived(String rel) {
		return rel.startsWith(ARCHIVE_PREFIX) || "_archive".equals(rel);
	}

	private static boolean isActiveCompiled(String rel) {
		return rel.endsWith(".md") && !isSystemFile(rel) && !isReadonly(rel) && !isArchived(rel);
	}

	private static int countActivePagesLocked(Path root) {
		if (!Files.isDirectory(root, LinkOption.NOFOLLOW_LINKS)) {
			return 0;
		}
		try (Stream<Path> walk = Files.walk(root)) {
			return (int) walk.filter(p -> Files.isRegularFile(p, LinkOption.NOFOLLOW_LINKS))
					.filter(p -> !isHiddenRel(root, p)).map(p -> normalizeRel(root, p))
					.filter(CollaborationWikiUtils::isActiveCompiled).count();
		} catch (IOException e) {
			return 0;
		}
	}

	private static void removeIndexEntryLocked(Path root, String rel) throws IOException {
		Path indexPath = root.resolve("index.md");
		if (!Files.isRegularFile(indexPath, LinkOption.NOFOLLOW_LINKS)) {
			return;
		}
		List<String> kept = new ArrayList<>();
		for (String line : Files.readString(indexPath, StandardCharsets.UTF_8).split("\\R", -1)) {
			if (!line.contains("(/" + rel + ")") && !line.contains("(" + rel + ")")) {
				kept.add(line);
			}
		}
		Files.writeString(indexPath, String.join("\n", kept).stripTrailing() + "\n", StandardCharsets.UTF_8);
	}

	/**
	 * Initializes minimal OKF v0.2 skeleton files if {@code index.md} does not
	 * exist yet.
	 */
	public static void ensureInitialized(User user, String title, String domain) {
		synchronized (wikiLock(user)) {
			Path root = requireWikiDir(user);
			ensureInitializedLocked(root, title, domain);
		}
	}

	private static int wikiVersion(Path root) {
		Path index = root.resolve("index.md");
		if (!Files.isRegularFile(index, LinkOption.NOFOLLOW_LINKS)) {
			return 0;
		}
		try {
			String raw = Files.readString(index);
			return Integer.parseInt(parseFrontmatter(raw).getOrDefault("llm_wiki_version", "1"));
		} catch (NumberFormatException e) {
			return -1;
		} catch (IOException e) {
			throw new IllegalStateException("Could not read Notes version", e);
		}
	}

	private static String setupState(Path root, int version) {
		if (version < 0 || version > WIKI_VERSION) {
			return "unsupported";
		}
		if (!Files.exists(root, LinkOption.NOFOLLOW_LINKS)) {
			return "initialize";
		}
		try (var entries = Files.list(root)) {
			if (entries.findAny().isEmpty()) {
				return "initialize";
			}
			for (String file : SYSTEM_FILES) {
				Path path = root.resolve(file);
				if (!Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS) || Files.size(path) == 0) {
					return "repair";
				}
			}
		} catch (IOException e) {
			throw new IllegalStateException("Could not inspect Notes", e);
		}
		if (FOLDERS.stream().anyMatch(f -> !Files.isDirectory(root.resolve(f), LinkOption.NOFOLLOW_LINKS))) {
			return "repair";
		}
		return version < WIKI_VERSION ? "upgrade" : "ready";
	}

	/** Onboarding is best effort. Manual setup reports failures to the caller. */
	public static void startNotes(User user) {
		try {
			if (user != null) {
				setupNotes(user, "initialize");
			}
		} catch (RuntimeException e) {
			classLogger.warn("Could not start the owner's notes", e);
		}
	}

	public static Map<String, Object> setupNotes(User user, String action) {
		synchronized (wikiLock(user)) {
			Path root = requireWikiDir(user);
			validateStructure(root);
			String state = setupState(root, wikiVersion(root));
			if ("unsupported".equals(state)) {
				throw new IllegalArgumentException("This Notes version cannot be updated by this server.");
			}
			if ("build".equals(action)) {
				if (!"ready".equals(state)) {
					throw new IllegalArgumentException("Finish setting up Notes first.");
				}
				if (countActivePagesLocked(root) > 0) {
					return Map.of("changed", false);
				}
				String page = CollaborationStarterNotes.overview(user);
				String path = "concepts/work-overview.md";
				writePage(user, path, page, "**Create**: Created a starter work overview.", true);
				ensureIndexEntry(user, path, "Work overview",
						"A place to track current work, important people and decisions.");
			} else {
				if (!"initialize".equals(action) && !"repair".equals(action) && !"upgrade".equals(action)) {
					throw new IllegalArgumentException("Unknown Notes action");
				}
				if ("ready".equals(state) || ("initialize".equals(action) && !state.equals(action))) {
					return Map.of("changed", false);
				}
				if (!state.equals(action)) {
					throw new IllegalArgumentException("Notes changed. Refresh before continuing.");
				}
				initializeFromProfile(user, root);
				if ("repair".equals(action)) {
					try (var files = Files.walk(root)) {
						files.filter(p -> Files.isRegularFile(p, LinkOption.NOFOLLOW_LINKS) && !isHiddenRel(root, p))
								.map(p -> normalizeRel(root, p)).filter(CollaborationWikiUtils::isActiveCompiled)
								.sorted().forEach(path -> ensureIndexEntry(user, path, titleFromPath(path), ""));
					} catch (IOException e) {
						throw new IllegalStateException("Could not rebuild the Notes index", e);
					}
				}
			}
			snapshot(user, "notes: " + action);
			return Map.of("changed", true);
		}
	}

	private static void initializeFromProfile(User user, Path root) {
		Map<String, Object> profile = BrainProfileUtils.getProfile(user);
		String name = profile == null || profile.get("name") == null ? "" : String.valueOf(profile.get("name")).trim();
		int comma = name.indexOf(',');
		if (comma > 0) {
			name = name.substring(comma + 1).strip();
		}
		String first = name.isEmpty() ? "" : name.split("\\s+")[0];
		Object role = profile == null || !(profile.get("role") instanceof Map<?, ?> r) ? null : r.get("value");
		String title = first.isEmpty() ? "My notes" : first + "'s notes";
		String domain = role == null || String.valueOf(role).isBlank()
				? "What the owner has asked " + CollaborationBrand.name() + " to keep for later chats."
				: "What the owner has asked " + CollaborationBrand.name() + " to keep for later chats, as a " + role
						+ ".";
		initializeLocked(root, title, domain);
	}

	/**
	 * Adds {@code relPath} to root {@code index.md} under its matching section if
	 * not already linked.
	 */
	public static void ensureIndexEntry(User user, String relPath, String title, String summary) {
		synchronized (wikiLock(user)) {
			Path root = requireWikiDir(user);
			Path target = resolveSafe(root, relPath);
			String rel = normalizeRel(root, target);
			if (isSystemFile(rel) || isReadonly(rel)) {
				return;
			}
			ensureInitializedLocked(root, "Personal Work Wiki", "Compiled personal knowledge wiki.");
			Path indexPath = root.resolve("index.md");
			try {
				String raw = Files.readString(indexPath, StandardCharsets.UTF_8);
				if (raw.contains("(/" + rel + ")") || raw.contains("(" + rel + ")")) {
					return;
				}
				String cleanTitle = (title == null || title.isBlank()) ? titleFromPath(rel) : cleanSingleLine(title);
				String cleanSummary = cleanSingleLine(summary);
				String entry = "- [" + cleanTitle + "](/" + rel + ")"
						+ (cleanSummary.isEmpty() ? "" : " - " + cleanSummary);
				String heading = sectionHeadingFor(rel);

				List<String> lines = new ArrayList<>(List.of(raw.split("\\R", -1)));
				while (!lines.isEmpty() && lines.get(lines.size() - 1).isEmpty()) {
					lines.remove(lines.size() - 1);
				}
				int headingIdx = findHeadingIndex(lines, heading);
				if (headingIdx >= 0) {
					int insertAt = headingIdx + 1;
					while (insertAt < lines.size() && lines.get(insertAt).trim().isEmpty()) {
						insertAt++;
					}
					if (insertAt < lines.size() && isEmptySectionPlaceholder(lines.get(insertAt))) {
						lines.set(insertAt, entry);
					} else {
						while (insertAt < lines.size() && !lines.get(insertAt).startsWith("## ")) {
							insertAt++;
						}
						while (insertAt > headingIdx + 1 && lines.get(insertAt - 1).trim().isEmpty()) {
							insertAt--;
						}
						lines.add(insertAt, entry);
					}
				} else {
					lines.add("");
					lines.add(heading);
					lines.add("");
					lines.add(entry);
				}
				Files.writeString(indexPath, String.join("\n", lines) + "\n", StandardCharsets.UTF_8);
			} catch (IOException e) {
				throw new IllegalStateException("Could not update wiki index.md: " + e.getMessage(), e);
			}
		}
	}

	/**
	 * The owner's compiled pages, described as {@link #listBundle} does; without
	 * system files, sources and archives.
	 */
	static List<Map<String, Object>> notes(User user) {
		@SuppressWarnings("unchecked")
		List<Map<String, Object>> pages = (List<Map<String, Object>>) listBundle(user).get("pages");
		return pages.stream().filter(page -> isActiveCompiled(String.valueOf(page.get("path")))).toList();
	}

	/**
	 * Starts a note about one subject with its first fact, sets the owner's notes
	 * up first when they have none, and returns its path. An existing page of that
	 * name gets the fact instead.
	 */
	static String createNote(User user, String title, String heading, String fact) {
		synchronized (wikiLock(user)) {
			if (!exists(user)) {
				setupNotes(user, "initialize");
			}
			String clean = cleanSingleLine(title);
			String slug = clean.toLowerCase(Locale.ROOT).replaceAll("[^\\p{L}\\p{N}]+", "-").replaceAll("^-|-$", "");
			String path = "concepts/" + (slug.isEmpty() ? "note" : slug) + ".md";
			Path target = resolveSafe(requireWikiDir(user), path);
			if (Files.isRegularFile(target, LinkOption.NOFOLLOW_LINKS)) {
				patchSection(user, path, heading, "- " + fact, "append",
						"**Update**: `" + path + "` learned from a chat");
			} else {
				String summary = "What the owner has said about " + clean + ".";
				writePage(user, path,
						"""
								---
								type: note
								title: %s
								description: %s
								tags: []
								sources: []
								generated: { by: %s, at: %s }
								---

								# %s

								## %s

								- %s
								""".formatted(clean, summary, GENERATOR,
								Instant.now().truncatedTo(java.time.temporal.ChronoUnit.SECONDS), clean, heading, fact),
						"**Create**: `" + path + "` learned from a chat", true);
				ensureIndexEntry(user, path, clean, clip(fact, MAX_SUMMARY_CHARS));
			}
			snapshot(user, "wiki: learned about " + clean);
			return path;
		}
	}

	/**
	 * Prepends a bullet entry under today's UTC {@code ## YYYY-MM-DD} heading in
	 * {@code log.md}.
	 */
	public static void prependLog(User user, String entry) {
		if (entry == null || entry.isBlank()) {
			return;
		}
		synchronized (wikiLock(user)) {
			Path root = requireWikiDir(user);
			prependLogLocked(root, entry);
		}
	}

	// ---- internal helpers ----

	private static void ensureInitializedLocked(Path root, String title, String domain) {
		Path indexPath = root.resolve("index.md");
		if (Files.isRegularFile(indexPath, LinkOption.NOFOLLOW_LINKS)) {
			return;
		}
		initializeLocked(root, title, domain);
	}

	private static void validateStructure(Path root) {
		if (Files.isSymbolicLink(root) || FOLDERS.stream().anyMatch(f -> Files.isSymbolicLink(root.resolve(f)))
				|| SYSTEM_FILES.stream().anyMatch(f -> Files.isSymbolicLink(root.resolve(f)))) {
			throw new IllegalArgumentException("Notes setup requires regular files and folders.");
		}
	}

	private static void replaceText(Path path, String content) throws IOException {
		Path tmp = Files.createTempFile(path.getParent(), ".setup-", ".tmp");
		try {
			Files.writeString(tmp, content);
			Files.move(tmp, path, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
		} finally {
			Files.deleteIfExists(tmp);
		}
	}

	private static String upgradeIndex(String raw) {
		String marker = "llm_wiki_version: " + WIKI_VERSION;
		Matcher header = Pattern.compile("(?s)\\A---\\R(.*?)(?m:^---[ \\t]*$)").matcher(raw);
		if (!header.find()) {
			if (raw.startsWith("---")) {
				throw new IllegalArgumentException("Check the front matter in index.md before upgrading.");
			}
			return "---\nokf_version: \"0.2\"\n" + marker + "\n---\n\n" + raw;
		}
		String fields = header.group(1);
		Matcher version = Pattern.compile("(?m)^llm_wiki_version[ \\t]*:.*$").matcher(fields);
		String updated = version.find() ? version.replaceFirst(marker) : fields + marker + "\n";
		return raw.substring(0, header.start(1)) + updated + raw.substring(header.end(1));
	}

	private static void initializeLocked(Path root, String title, String domain) {
		validateStructure(root);
		Path indexPath = root.resolve("index.md");
		String safeTitle = (title == null || title.isBlank()) ? "Personal Work Wiki" : cleanSingleLine(title);
		String safeDomain = (domain == null || domain.isBlank()) ? "Compiled personal knowledge wiki."
				: cleanSingleLine(domain);
		String now = DateTimeFormatter.ISO_INSTANT
				.format(Instant.now().truncatedTo(java.time.temporal.ChronoUnit.SECONDS));
		try {
			Files.createDirectories(root.resolve("concepts"));
			Files.createDirectories(root.resolve("analyses"));
			Files.createDirectories(root.resolve("references/sources"));

			String schema = String.join("\n", "---", "type: Wiki Schema", "title: Wiki Schema",
					"description: Scope, page templates, budgets, and maintenance rules for " + safeTitle + ".",
					"tags: [governance]", "generated: { by: " + GENERATOR + ", at: " + now + " }", "---", "",
					"# Wiki Schema", "", "## Domain", "", safeDomain, "", "## Templates & Folders", "",
					"- `concepts/` -> `workstream` (Overview, Key People & Sources, Decisions, Open Questions; max 150 lines) "
							+ "or `reference` (Summary, Key Rules / Terms, Sources; max 150 lines).",
					"- `analyses/` -> `decision` (Decision, Context & Options, Rationale, Date & Owner; max 120 lines) "
							+ "or `analysis` (Takeaway, Findings, Comparison / Evidence; max 200 lines).",
					"- Fallback: `note` (`concepts/`, max 150 lines) with custom headings only when no default or custom template fits.",
					"- `references/sources/` -> immutable source captures (`source`).",
					"- `_archive/` -> inactive pages older than 90 days moved out of `index.md`.", "",
					"## Custom Templates", "",
					"Add user-defined templates here (or via `wiki.define_template(...)`) as `- `<type>` (`<folder>/`, max <N> lines): Heading 1, Heading 2, ...`.",
					"", "## Governance", "",
					"- Always prefer `wiki.create_from_template(...)` for new pages and `wiki.patch_section(...)` for updates "
							+ "instead of rewriting whole files.",
					"- Omit empty sections rather than writing placeholder filler.",
					"- Check `wiki.find_collisions(title, slug)` before creating a new page; patch existing pages rather than duplicating.",
					"- People bios, aliases, and agent behavior do not get standalone pages here.", "", "## Naming", "",
					"Lowercase kebab-case filenames. Standard Markdown links rooted at `/`.", "");
			Path schemaPath = root.resolve("schema.md");
			Path logPath = root.resolve("log.md");
			String previous = Files.exists(indexPath) ? Files.readString(indexPath) : "";
			String upgraded = previous.isBlank() ? "" : upgradeIndex(previous);
			if (!Files.exists(schemaPath) || Files.size(schemaPath) == 0) {
				replaceText(schemaPath, schema);
			} else if (wikiVersion(root) < 2) {
				// v1 -> v2. Preserve owner-defined templates and domain text.
				String old = Files.readString(schemaPath);
				StringBuilder additions = new StringBuilder();
				if (!old.contains("## Custom Templates")) {
					additions.append("\n\n## Custom Templates\n\nAdd templates with `wiki.define_template(...)`.\n");
				}
				if (!old.contains("Fallback: `note`") || !old.contains("Omit empty sections")) {
					additions.append(
							"\n\n## Notes conventions\n\n- Fallback: `note` in `concepts/` when no template fits.\n")
							.append("- Omit empty sections.\n");
				}
				if (!additions.isEmpty()) {
					replaceText(schemaPath, old + additions);
				}
			}

			String index = String.join("\n", "---", "okf_version: \"0.2\"", "llm_wiki_version: " + WIKI_VERSION, "---",
					"", "# " + safeTitle, "", safeDomain, "", "## Governance", "",
					"- [Wiki Schema](/schema.md) - Scope, page types, naming, and maintenance conventions.", "",
					"## Concepts", "", "No concept pages have been added yet.", "", "## Analyses", "",
					"No analysis pages have been added yet.", "");
			if (!Files.exists(logPath)) {
				Files.writeString(logPath, "# Wiki Log\n", StandardOpenOption.CREATE_NEW);
			}
			if (Files.size(logPath) == 0) {
				replaceText(logPath, "# Wiki Log\n");
			}
			prependLogLocked(root, "**Setup**: Prepared Notes version " + WIKI_VERSION + ".");
			if (previous.isBlank() || !previous.equals(upgraded)) {
				replaceText(indexPath, previous.isBlank() ? index : upgraded);
			}
		} catch (IOException e) {
			throw new IllegalStateException("Could not initialize wiki bundle: " + e.getMessage(), e);
		}
	}

	private static void prependLogLocked(Path root, String entry) {
		try {
			Files.createDirectories(root);
			Path logPath = root.resolve("log.md");
			String raw = Files.isRegularFile(logPath, LinkOption.NOFOLLOW_LINKS)
					? Files.readString(logPath, StandardCharsets.UTF_8)
					: "# Wiki Log\n";
			String normalizedEntry = entry.trim();
			if (!normalizedEntry.startsWith("- ")) {
				normalizedEntry = "- " + normalizedEntry;
			}
			String heading = "## " + LocalDate.now(ZoneOffset.UTC);
			List<String> lines = new ArrayList<>(List.of(raw.split("\\R", -1)));
			while (!lines.isEmpty() && lines.get(lines.size() - 1).isEmpty()) {
				lines.remove(lines.size() - 1);
			}
			int headingIdx = lines.indexOf(heading);
			if (headingIdx >= 0) {
				int insertAt = headingIdx + 1;
				while (insertAt < lines.size() && lines.get(insertAt).trim().isEmpty()) {
					insertAt++;
				}
				lines.add(insertAt, normalizedEntry);
			} else {
				int titleIdx = lines.indexOf("# Wiki Log");
				int insertAt = titleIdx >= 0 ? titleIdx + 1 : 0;
				lines.addAll(insertAt, List.of("", heading, "", normalizedEntry));
			}
			Files.writeString(logPath, String.join("\n", lines) + "\n", StandardCharsets.UTF_8);
		} catch (IOException e) {
			throw new IllegalStateException("Could not prepend wiki log: " + e.getMessage(), e);
		}
	}

	private static Path requireWikiDir(User user) {
		Path dir = wikiDir(user);
		if (dir == null) {
			throw new IllegalStateException("User asset folder is unavailable for this account");
		}
		return dir;
	}

	private static Object wikiLock(User user) {
		try {
			Pair<String, String> owner = CollaborationDbUtils.ownerOf(user);
			return CollaborationDbUtils.ownerLock(WIKI_DIR, owner.getValue0(), owner.getValue1());
		} catch (RuntimeException e) {
			return CollaborationWikiUtils.class;
		}
	}

	private static Path resolveSafe(Path root, String relPath) {
		if (relPath == null || relPath.isBlank()) {
			throw new IllegalArgumentException("Wiki path is required");
		}
		String cleaned = relPath.trim().replace('\\', '/');
		while (cleaned.startsWith("/")) {
			cleaned = cleaned.substring(1);
		}
		if (cleaned.isEmpty() || !cleaned.endsWith(".md")) {
			throw new IllegalArgumentException("Wiki path must name a .md file inside the wiki: " + relPath);
		}
		Path target = root.resolve(cleaned).normalize();
		if (!target.startsWith(root) || target.equals(root)) {
			throw new IllegalArgumentException("Wiki path escapes the wiki bundle: " + relPath);
		}
		if (Files.isSymbolicLink(target)) {
			throw new IllegalArgumentException("Symbolic links are not allowed in the wiki bundle: " + relPath);
		}
		return target;
	}

	private static String normalizeRel(Path root, Path target) {
		return root.relativize(target).toString().replace('\\', '/');
	}

	private static boolean isReadonly(String rel) {
		return rel.startsWith(SOURCES_PREFIX) || "references/sources".equals(rel);
	}

	/**
	 * Whether text looks like a key, token, or password, so it is kept out of
	 * automatic note edits.
	 */
	public static boolean looksSecret(String text) {
		return BrainMemoryUtils.looksSecret(text);
	}

	private static final Pattern FOOTNOTE_DEF = Pattern.compile("^\\[\\^[^\\]]+\\]:.*");
	private static final int MAX_AUTO_SECTION_CHARS = 1200;

	/**
	 * Index of the first footnote definition in the closing run of footnotes, or
	 * end when there are none.
	 */
	static int footnotesStart(List<String> lines, int from, int end) {
		int i = end;
		while (i > from && (lines.get(i - 1).isBlank() || FOOTNOTE_DEF.matcher(lines.get(i - 1)).matches())) {
			i--;
		}
		for (int j = i; j < end; j++) {
			if (FOOTNOTE_DEF.matcher(lines.get(j)).matches()) {
				return j;
			}
		}
		return end;
	}

	/**
	 * Characters in the named level-2 section outside code fences, or -1 when the
	 * page has no such section.
	 */
	static int sectionChars(List<String> lines, String heading) {
		int start = 0;
		if (!lines.isEmpty() && "---".equals(lines.get(0).trim())) {
			for (int i = 1; i < lines.size(); i++) {
				if ("---".equals(lines.get(i).trim())) {
					start = i + 1;
					break;
				}
			}
		}
		boolean inFence = false;
		boolean inSection = false;
		int size = -1;
		for (int i = start; i < lines.size(); i++) {
			String line = lines.get(i);
			if (line.startsWith("```")) {
				inFence = !inFence;
			}
			if (!inFence && line.startsWith("## ")) {
				if (inSection) {
					break;
				}
				if (line.substring(3).trim().equalsIgnoreCase(heading)) {
					inSection = true;
					size = 0;
				}
			} else if (inSection) {
				size += line.length() + 1;
			}
		}
		return size;
	}

	/**
	 * A small edit to a section that already exists on an active note page, for
	 * unattended runs. It is refused for system pages, archives and sources, for
	 * text that looks like a secret, for a replace that would drop most of the
	 * section, and for an append the section already holds.
	 */
	public static Map<String, Object> patchExistingSection(User user, String relPath, String heading,
			String sectionContent, String mode, String reason) {
		String targetHeading = heading == null ? "" : heading.replaceFirst("^#+\\s*", "").trim();
		String patchMode = mode == null || mode.isBlank() ? "append" : mode.trim().toLowerCase(Locale.ROOT);
		String text = sectionContent == null ? "" : sectionContent.strip();
		if (targetHeading.isEmpty() || text.isEmpty() || text.length() > MAX_AUTO_SECTION_CHARS) {
			throw new IllegalArgumentException(
					"A section heading and 1 to " + MAX_AUTO_SECTION_CHARS + " characters of text are required");
		}
		if (looksSecret(text)) {
			throw new IllegalArgumentException("Section text looks like it holds a secret");
		}
		String why = reason == null ? "" : reason.replaceAll("\\s+", " ").strip();
		if (why.length() > 160) {
			why = why.substring(0, 160);
		}
		if (why.isEmpty() || looksSecret(why)) {
			why = "weekly maintenance";
		}
		synchronized (wikiLock(user)) {
			Path root = requireWikiDir(user);
			Path target = resolveSafe(root, relPath);
			String rel = normalizeRel(root, target);
			if (!isActiveCompiled(rel) || !Files.isRegularFile(target, LinkOption.NOFOLLOW_LINKS)) {
				throw new IllegalArgumentException("This page cannot be edited automatically: " + rel);
			}
			try {
				String raw = Files.readString(target, StandardCharsets.UTF_8);
				List<String> lines = List.of(raw.split("\\R", -1));
				int size = sectionChars(lines, targetHeading);
				if (size < 0) {
					throw new IllegalArgumentException("Section not found on " + rel + ": " + targetHeading);
				}
				if ("replace".equals(patchMode) && text.length() < size * 0.5) {
					throw new IllegalArgumentException("The new text would drop most of the section");
				}
				if ("append".equals(patchMode) && raw.contains(text)) {
					throw new IllegalArgumentException("The page already says this");
				}
			} catch (java.io.IOException e) {
				throw new IllegalStateException("Could not read " + rel, e);
			}
			Map<String, Object> out = patchSection(user, rel, targetHeading, text, patchMode,
					"Weekly maintenance: " + why);
			out.put("path", rel);
			return out;
		}
	}

	private static boolean isSystemFile(String rel) {
		return SYSTEM_FILES.contains(rel) || ARCHIVE_LOG.matcher(rel).matches();
	}

	private static boolean isHiddenRel(Path root, Path file) {
		Path rel = root.relativize(file);
		for (Path part : rel) {
			if (part.toString().startsWith(".")) {
				return true;
			}
		}
		return false;
	}

	/**
	 * The index as the prompt shows it. One that does not fit keeps its headings
	 * and the entries that match the request best, then the ones changed last, in
	 * the index's own order, and says how many more there are.
	 */
	static String capIndex(String raw, String request, ToLongFunction<String> changedAt) {
		String normalized = raw == null ? "" : raw.replace("\r\n", "\n").trim();
		if (normalized.length() <= MAX_PROMPT_INDEX_CHARS) {
			return normalized;
		}
		String[] lines = normalized.split("\n");
		int used = 0;
		List<Integer> entries = new ArrayList<>();
		Set<Integer> shown = new HashSet<>();
		for (int i = 0; i < lines.length; i++) {
			if (INDEX_ENTRY.matcher(lines[i]).find()) {
				entries.add(i);
			} else if (used + lines[i].length() < MAX_PROMPT_INDEX_CHARS / 2) {
				shown.add(i);
				used += lines[i].length() + 1;
			}
		}
		Set<String> wanted = BrainMemoryUtils.terms(request);
		Map<Integer, Double> scores = new HashMap<>();
		Map<Integer, Long> changed = new HashMap<>();
		for (int i : entries) {
			scores.put(i, BrainMemoryUtils.score(wanted, lines[i], List.of()));
			Matcher link = INDEX_ENTRY.matcher(lines[i]);
			changed.put(i, link.find() ? changedAt.applyAsLong(link.group(1)) : 0L);
		}
		entries.sort(Comparator.<Integer, Double>comparing(scores::get).reversed().thenComparing(changed::get,
				Comparator.reverseOrder()));
		int hidden = 0;
		for (int i : entries) {
			if (used + lines[i].length() + 1 <= MAX_PROMPT_INDEX_CHARS) {
				shown.add(i);
				used += lines[i].length() + 1;
			} else {
				hidden++;
			}
		}
		StringBuilder out = new StringBuilder();
		for (int i = 0; i < lines.length; i++) {
			if (shown.contains(i)) {
				out.append(lines[i]).append('\n');
			}
		}
		return out + "(" + hidden + (hidden == 1 ? " more note is" : " more notes are")
				+ " not shown here. When these do not cover the subject, search all of them with wiki.search(\"<word>\").)";
	}

	private static Map<String, Object> describePage(String rel, String content, Path file) {
		Map<String, String> fm = parseFrontmatter(content);
		String body = stripFrontmatter(content);
		String title = fm.get("title");
		if (title == null || title.isBlank()) {
			title = firstHeading(body);
		}
		if (title == null || title.isBlank()) {
			title = titleFromPath(rel);
		}
		String type = fm.get("type");
		if (type == null || type.isBlank()) {
			type = "index.md".equals(rel) || rel.endsWith("/index.md") ? "Index"
					: ("log.md".equals(rel) || ARCHIVE_LOG.matcher(rel).matches()) ? "Log" : "Page";
		}
		String status = fm.getOrDefault("status", "");
		String updated = firstNonBlank(fm.get("updated"), fm.get("generated.at"), fm.get("captured_at"));
		if (updated == null) {
			updated = fileDateIso(file);
		}
		int slash = rel.lastIndexOf('/');
		String folder = slash > 0 ? rel.substring(0, slash) : "";
		String summary = fm.get("description");
		if (summary == null || summary.isBlank()) {
			summary = firstSummaryLine(body);
		}
		summary = clip(cleanSingleLine(summary), MAX_SUMMARY_CHARS);

		Map<String, Object> out = new LinkedHashMap<>();
		out.put("path", rel);
		out.put("title", title);
		out.put("type", type);
		out.put("status", status);
		out.put("updated", updated);
		out.put("folder", folder);
		out.put("summary", summary);
		out.put("readonly", isReadonly(rel));
		return out;
	}

	private static Map<String, String> parseFrontmatter(String content) {
		Map<String, String> out = new LinkedHashMap<>();
		if (content == null) {
			return out;
		}
		String[] lines = content.replace("\r\n", "\n").split("\n", -1);
		if (lines.length < 3 || !"---".equals(lines[0].trim())) {
			return out;
		}
		String currentSection = null;
		for (int i = 1; i < lines.length; i++) {
			String line = lines[i];
			if ("---".equals(line.trim())) {
				break;
			}
			if (line.trim().isEmpty()) {
				continue;
			}
			if (!Character.isWhitespace(line.charAt(0))) {
				int colon = line.indexOf(':');
				if (colon <= 0) {
					currentSection = null;
					continue;
				}
				String key = line.substring(0, colon).trim();
				String val = line.substring(colon + 1).trim();
				if ("generated".equals(key)) {
					currentSection = "generated";
					Matcher m = INLINE_AT.matcher(val);
					if (m.find()) {
						out.put("generated.at", unquote(m.group(1)));
					}
				} else {
					currentSection = null;
					out.put(key, unquote(val));
				}
			} else if ("generated".equals(currentSection)) {
				String trimmed = line.trim();
				if (trimmed.startsWith("at:")) {
					out.put("generated.at", unquote(trimmed.substring(3)));
				}
			}
		}
		return out;
	}

	private static String stripFrontmatter(String content) {
		if (content == null) {
			return "";
		}
		String[] lines = content.replace("\r\n", "\n").split("\n", -1);
		if (lines.length >= 3 && "---".equals(lines[0].trim())) {
			for (int i = 1; i < lines.length; i++) {
				if ("---".equals(lines[i].trim())) {
					return String.join("\n", List.of(lines).subList(i + 1, lines.length));
				}
			}
		}
		return content;
	}

	private static String firstHeading(String body) {
		for (String line : body.split("\n")) {
			String trimmed = line.trim();
			if (trimmed.startsWith("# ")) {
				return trimmed.substring(2).trim();
			}
		}
		return null;
	}

	private static String firstSummaryLine(String body) {
		for (String line : body.split("\n")) {
			String trimmed = line.trim();
			if (trimmed.isEmpty() || trimmed.startsWith("#") || trimmed.startsWith("---")) {
				continue;
			}
			return trimmed;
		}
		return "";
	}

	private static String fileDateIso(Path file) {
		try {
			if (Files.exists(file, LinkOption.NOFOLLOW_LINKS)) {
				Instant at = Files.getLastModifiedTime(file, LinkOption.NOFOLLOW_LINKS).toInstant();
				return LocalDate.ofInstant(at, ZoneOffset.UTC).toString();
			}
		} catch (IOException ignored) {
			// best-effort fallback
		}
		return "";
	}

	private static List<String> readRecentLog(Path logPath) {
		List<String> out = new ArrayList<>();
		if (!Files.isRegularFile(logPath, LinkOption.NOFOLLOW_LINKS)) {
			return out;
		}
		try {
			String raw = Files.readString(logPath, StandardCharsets.UTF_8);
			for (String line : raw.split("\\R")) {
				String trimmed = line.trim();
				if (trimmed.isEmpty() || "# Wiki Log".equals(trimmed)) {
					continue;
				}
				out.add(trimmed);
				if (out.size() >= MAX_RECENT_LOG_LINES) {
					break;
				}
			}
		} catch (IOException ignored) {
			// leave recentLog empty if unreadable
		}
		return out;
	}

	private static int systemSortOrder(String rel) {
		if ("index.md".equals(rel)) {
			return 0;
		}
		if ("schema.md".equals(rel)) {
			return 1;
		}
		if ("log.md".equals(rel)) {
			return 2;
		}
		if (ARCHIVE_LOG.matcher(rel).matches()) {
			return 3;
		}
		return 4;
	}

	private static String sectionHeadingFor(String rel) {
		if (rel.startsWith("concepts/")) {
			return "## Concepts";
		}
		if (rel.startsWith("analyses/")) {
			return "## Analyses";
		}
		if (rel.startsWith("people/")) {
			return "## People";
		}
		if (rel.startsWith("profile/")) {
			return "## Profile";
		}
		if (rel.startsWith("projects/")) {
			return "## Projects";
		}
		if (rel.startsWith("comparisons/")) {
			return "## Comparisons";
		}
		return "## Pages";
	}

	private static int findHeadingIndex(List<String> lines, String heading) {
		for (int i = 0; i < lines.size(); i++) {
			if (lines.get(i).trim().equalsIgnoreCase(heading)) {
				return i;
			}
		}
		return -1;
	}

	private static boolean isEmptySectionPlaceholder(String line) {
		String lower = line.trim().toLowerCase(Locale.ROOT);
		return lower.startsWith("no ") && lower.endsWith(" have been added yet.");
	}

	private static String titleFromPath(String rel) {
		String name = Path.of(rel).getFileName().toString();
		if (name.endsWith(".md")) {
			name = name.substring(0, name.length() - 3);
		}
		String[] parts = name.split("[-_]+");
		StringBuilder sb = new StringBuilder();
		for (String part : parts) {
			if (part.isEmpty()) {
				continue;
			}
			if (sb.length() > 0) {
				sb.append(' ');
			}
			sb.append(Character.toUpperCase(part.charAt(0))).append(part.substring(1));
		}
		return sb.length() == 0 ? rel : sb.toString();
	}

	private static String unquote(String value) {
		if (value == null) {
			return null;
		}
		String trimmed = value.trim();
		if ((trimmed.startsWith("\"") && trimmed.endsWith("\"") && trimmed.length() >= 2)
				|| (trimmed.startsWith("'") && trimmed.endsWith("'") && trimmed.length() >= 2)) {
			return trimmed.substring(1, trimmed.length() - 1);
		}
		return trimmed;
	}

	private static String cleanSingleLine(String text) {
		return text == null ? "" : text.replaceAll("\\s+", " ").trim();
	}

	private static String clip(String text, int max) {
		if (text == null || text.length() <= max) {
			return text == null ? "" : text;
		}
		return text.substring(0, Math.max(0, max - 3)).trim() + "...";
	}

	private static String firstNonBlank(String... values) {
		for (String val : values) {
			if (val != null && !val.isBlank()) {
				return val.trim();
			}
		}
		return null;
	}
}
