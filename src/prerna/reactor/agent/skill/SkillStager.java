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
package prerna.reactor.agent.skill;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.function.BiPredicate;
import java.util.stream.Stream;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.json.JSONObject;

import prerna.auth.User;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.engine.impl.pipeline.AgentRunOperation;

/**
 * Materializes attached skills into a working directory so Claude Code's
 * {@code .claude/skills/} discovery picks them up at agent run time.
 *
 * <p>
 * For each skill ref in the merged {@code agentConfig.getSkills()} list, this
 * stager:
 * <ol>
 * <li>Resolves the skill project's identity and content folder via
 * {@link SkillProjects#resolve} (SKILL.md frontmatter under the project's
 * {@code version/assets/public/} or legacy {@code version/assets/skill/}
 * folder).</li>
 * <li>Checks the existing {@code .skill-meta} sidecar at
 * {@code <workingDir>/.claude/skills/<slug>/.skill-meta}. If the source
 * folder's fingerprint (every entry's path and every file's content) matches
 * the one recorded when it was last staged, the cache hits and the copy is
 * skipped.</li>
 * <li>Otherwise: wipes any previously-staged skill folder for this slug, copies
 * the source folder over, then writes the {@code .skill-meta} sidecar.</li>
 * </ol>
 *
 * <p>
 * This is a best-effort step - individual skill failures are logged and the run
 * continues.
 *
 * <p>
 * On-disk layout matches what
 * {@link prerna.reactor.agent.AppBuilderHarnessConfiguration} writes for
 * project-local skills, so Claude Code's skill discovery treats both sources
 * identically. When two attached skills resolve to the same slug, the first one
 * staged wins and the duplicate is skipped with a warning.
 */
public final class SkillStager {

	private static final Logger logger = LogManager.getLogger(SkillStager.class);

	private static final String CLAUDE_DIR = ".claude";
	private static final String SKILLS_DIR = "skills";
	private static final String SKILL_META_FILE = ".skill-meta";
	private static final String FINGERPRINT_ALGORITHM = "SHA-256";
	/** Marks a skill supplied only by the owner's private twin, in a run reference and its staged copy. */
	public static final String MAIN_TWIN_SKILL = "main_twin";
	/**
	 * Why a skill the person cannot open, and the agent was not given, is left out
	 */
	static final String NO_ACCESS = "You cannot open this skill and the agent was not given access to it, so this "
			+ "run does not have it. An owner of the skill can give this agent access on the skill's Access Control "
			+ "tab.";
	/** Why a skill with no SKILL.md is left out */
	static final String NO_CONTENT = "This skill has no SKILL.md to load.";
	/** Why a skill that could not be copied is left out */
	static final String NOT_COPIED = "This skill could not be copied into the run.";

	private SkillStager() {
	}

	/**
	 * A skill attached to the run that staging left out, and why.
	 *
	 * @param skillId the skill
	 * @param reason  why it was left out, for the person running the agent
	 */
	public record SkillNotLoaded(String skillId, String reason) {
	}

	/**
	 * Stage every skill ref in {@code skillRefs} under
	 * {@code <workingDir>/.claude/skills/}. Nothing is staged when
	 * {@code workingDir} is blank or {@code skillRefs} is empty. A skill is staged
	 * only when the person can view it or the agent whose run this is was given it
	 * ({@code AgentRunOperation}); that is checked before the skill is loaded.
	 *
	 * @param workingDir agent's working directory
	 * @param skillRefs  merged skill references: each map should contain
	 *                   {@code skill_id} (required)
	 * @param user       the person the run is for, or null
	 * @return the skills left out, with why, so the run can show them
	 */
	public static List<SkillNotLoaded> stage(String workingDir, List<Map<String, String>> skillRefs, User user) {
		return stage(workingDir, skillRefs, user, false);
	}

	/**
	 * In the root run's own Collaboration room, reconcile private twin copies against every skill the run
	 * staged. Other targets, including projects and shared parent folders, never manage those copies.
	 */
	public static List<SkillNotLoaded> stage(String workingDir, List<Map<String, String>> skillRefs, User user,
			boolean ownCollaborationFolder) {
		List<SkillNotLoaded> notLoaded = new ArrayList<>();
		if (workingDir == null || workingDir.isBlank() || skillRefs == null) {
			return notLoaded;
		}
		Path skillsRoot = Paths.get(workingDir, CLAUDE_DIR, SKILLS_DIR);
		if (Files.isSymbolicLink(skillsRoot.getParent()) || Files.isSymbolicLink(skillsRoot)) {
			logger.warn("SkillStager: refusing linked skills root '{}'", skillsRoot);
			return notLoaded;
		}

		int staged = 0;
		int skipped = 0;
		int duplicates = 0;
		int failed = 0;
		Map<String, String> stagedSlugs = new HashMap<>();
		for (Map<String, String> ref : skillRefs) {
			if (ref == null) {
				continue;
			}
			boolean mainTwin = Boolean.parseBoolean(ref.get(MAIN_TWIN_SKILL));
			if (mainTwin && !ownCollaborationFolder) {
				continue;
			}
			String skillId = ref.get("skill_id");
			if (skillId == null || skillId.isEmpty()) {
				logger.warn("SkillStager: skipping skill ref with no skill_id: {}", ref);
				failed++;
				continue;
			}
			try {
				if (!canOpen(user, skillId)) {
					logger.warn("SkillStager: skill '{}' cannot be opened by the person or the agent; skipping",
							skillId);
					notLoaded.add(new SkillNotLoaded(skillId, NO_ACCESS));
					failed++;
					continue;
				}
				SkillProjects.SkillInfo info = SkillProjects.resolve(skillId);
				if (info.skillDir == null) {
					logger.warn("SkillStager: skill '{}' has no skill content folder; skipping", skillId);
					notLoaded.add(new SkillNotLoaded(skillId, NO_CONTENT));
					failed++;
					continue;
				}
				if (stagedSlugs.containsKey(info.slug)) {
					// two attached skills resolved to the same slug - first one staged wins,
					// otherwise the identity mismatch would wipe-and-copy on every run
					logger.warn("SkillStager: skill '{}' resolves to slug '{}' which is already staged this run; "
							+ "skipping duplicate", skillId, info.slug);
					duplicates++;
					continue;
				}
				StageOutcome outcome = stageFromSource(skillsRoot, info.slug, info.skillDir, skillId, mainTwin);
				if (outcome == StageOutcome.STAGED) {
					staged++;
				} else if (outcome == StageOutcome.CACHED) {
					skipped++;
				} else {
					notLoaded.add(new SkillNotLoaded(skillId, NOT_COPIED));
					failed++;
					continue;
				}
				stagedSlugs.put(info.slug, skillId);
			} catch (Exception e) {
				logger.warn("SkillStager: failed to stage skill '{}': {}", skillId, e.getMessage(), e);
				notLoaded.add(new SkillNotLoaded(skillId, NOT_COPIED));
				failed++;
			}
		}
		// Discovery scans the entire folder, including on a turn with no remaining attachments.
		if (ownCollaborationFolder) {
			removeManaged(skillsRoot, (slug, meta) -> meta.optBoolean(MAIN_TWIN_SKILL)
					&& !meta.optString("source_fingerprint").isBlank()
					&& !meta.optString("skill_id").equals(stagedSlugs.get(slug)));
		}
		logger.info("SkillStager: workingDir='{}' total={} staged={} cached={} duplicates={} failed={}", workingDir,
				skillRefs.size(), staged, skipped, duplicates, failed);
		return notLoaded;
	}

	/**
	 * Whether the run may load a skill: the person can view it, or the agent whose
	 * run this is was given it.
	 *
	 * @param user    the person the run is for, or null
	 * @param skillId the skill
	 * @return whether the skill may be staged
	 */
	private static boolean canOpen(User user, String skillId) {
		return (user != null && SecurityProjectUtils.userCanViewProject(user, skillId))
				|| AgentRunOperation.runningAgentCanUse(skillId, true);
	}

	private enum StageOutcome {
		STAGED, CACHED, FAILED
	}

	/**
	 * Sharing a working directory with a parent run does not attach the parent's private skills.
	 * A child may still have the same skill through its own agent or room configuration.
	 */
	public static boolean availableForRun(Path directory, List<Map<String, String>> skillRefs) {
		JSONObject meta = readMeta(directory);
		if (meta == null || !meta.optBoolean(MAIN_TWIN_SKILL)) {
			return true;
		}
		String id = meta.optString("skill_id");
		return skillRefs.stream().anyMatch(ref -> ref != null && id.equals(ref.get("skill_id")));
	}

	/** Remove only managed copies of a skill that is no longer attached. */
	public static void unstage(String workingDir, String skillId) {
		if (workingDir == null || workingDir.isBlank() || skillId == null || skillId.isBlank()) {
			return;
		}
		removeManaged(Paths.get(workingDir, CLAUDE_DIR, SKILLS_DIR),
				(slug, meta) -> skillId.equals(meta.optString("skill_id", null)));
	}

	private static void removeManaged(Path skillsRoot, BiPredicate<String, JSONObject> remove) {
		if (Files.isSymbolicLink(skillsRoot.getParent()) || Files.isSymbolicLink(skillsRoot)
				|| !Files.isDirectory(skillsRoot)) {
			return;
		}
		try (Stream<Path> children = Files.list(skillsRoot)) {
			for (Path target : children.toList()) {
				if (!Files.isDirectory(target) || Files.isSymbolicLink(target)) {
					continue;
				}
				try {
					JSONObject identity = readMeta(target);
					if (identity != null && remove.test(target.getFileName().toString(), identity)) {
						deleteTree(target);
						logger.info("SkillStager: removed detached skill '{}' from '{}'", identity.optString("skill_id"),
								target);
					}
				} catch (Exception e) {
					logger.warn("SkillStager: could not check/remove detached skill at '{}': {}", target,
							e.getMessage());
				}
			}
		} catch (IOException e) {
			logger.warn("SkillStager: could not inspect staged skills at '{}': {}", skillsRoot, e.getMessage());
		}
	}

	/**
	 * Shared staging core: fingerprint the source, short-circuit on an unchanged
	 * cache, otherwise wipe-and-copy and refresh the {@code .skill-meta} sidecar.
	 * The {@code identity} is the cache key written into (and matched against) the
	 * sidecar - the skill's project id - so different skills never alias on a
	 * shared slug.
	 */
	private static StageOutcome stageFromSource(Path skillsRoot, String slug, Path sourceDir, String identity,
			boolean mainTwin) throws IOException {
		Path targetDir = skillsRoot.resolve(slug);
		if (Files.isSymbolicLink(targetDir) || Files.isSymbolicLink(targetDir.resolve(SKILL_META_FILE))) {
			return StageOutcome.FAILED;
		}
		JSONObject meta = readMeta(targetDir);
		// A personal attachment must never displace a hand-authored skill that happens to share its slug.
		if (mainTwin && Files.exists(targetDir) && (meta == null || meta.optString("source_fingerprint").isBlank())) {
			return StageOutcome.FAILED;
		}
		String sourceFingerprint = computeFingerprint(sourceDir, mainTwin);
		if (meta != null && identity.equals(meta.optString("skill_id"))
				&& sourceFingerprint.equals(meta.optString("source_fingerprint"))) {
			if (mainTwin && !meta.optBoolean(MAIN_TWIN_SKILL)) {
				writeMetaSidecar(targetDir, identity, sourceFingerprint, true);
			}
			return StageOutcome.CACHED;
		}

		if (Files.exists(targetDir)) {
			deleteTree(targetDir);
			logger.info("SkillStager: re-staging skill '{}' (slug='{}') - wiped existing dir", identity, slug);
		}
		Files.createDirectories(targetDir);

		copyTree(sourceDir, targetDir);
		writeMetaSidecar(targetDir, identity, sourceFingerprint, mainTwin);
		logger.info("SkillStager: staged skill '{}' from '{}' into '{}'", identity, sourceDir, targetDir);
		return StageOutcome.STAGED;
	}

	/**
	 * Fingerprint of the source folder: a SHA-256 over every entry
	 * {@link #copyTree} copies, in path order, each recorded as its kind, its path
	 * relative to the folder and, for a file, the SHA-256 of its content. Adding,
	 * removing, renaming or editing any file or folder changes it, whatever the
	 * files' timestamps, so the cache hits only when a fresh copy would come out
	 * the same.
	 *
	 * @param sourceDir the skill's content folder
	 * @param mainTwin whether this is a private twin copy, which cannot include linked files
	 * @return the fingerprint, as lowercase hex
	 * @throws IOException when the folder or one of its files cannot be read
	 */
	private static String computeFingerprint(Path sourceDir, boolean mainTwin) throws IOException {
		List<Path> entries;
		try (Stream<Path> walk = Files.walk(sourceDir)) {
			entries = walk.sorted().toList();
		}
		MessageDigest fingerprint = newDigest();
		for (Path entry : entries) {
			if (mainTwin && Files.isSymbolicLink(entry)) {
				throw new IOException("Cannot stage a symbolic link in a skill");
			}
			boolean directory = Files.isDirectory(entry);
			String line = (directory ? "d" : "f") + '\0' + sourceDir.relativize(entry) + '\0'
					+ (directory ? "" : contentHash(entry)) + '\0';
			fingerprint.update(line.getBytes(StandardCharsets.UTF_8));
		}
		return HexFormat.of().formatHex(fingerprint.digest());
	}

	/**
	 * The SHA-256 of a file's content, read the way {@link #copyTree} reads it.
	 *
	 * @param file the file
	 * @return the hash, as lowercase hex
	 * @throws IOException when the file cannot be read
	 */
	private static String contentHash(Path file) throws IOException {
		MessageDigest digest = newDigest();
		try (InputStream in = new DigestInputStream(Files.newInputStream(file), digest)) {
			in.transferTo(OutputStream.nullOutputStream());
		}
		return HexFormat.of().formatHex(digest.digest());
	}

	/**
	 * A fresh digest for {@link #FINGERPRINT_ALGORITHM}, which every Java platform
	 * provides.
	 *
	 * @return the digest
	 */
	private static MessageDigest newDigest() {
		try {
			return MessageDigest.getInstance(FINGERPRINT_ALGORITHM);
		} catch (NoSuchAlgorithmException e) {
			throw new IllegalStateException("The " + FINGERPRINT_ALGORITHM + " digest is not available", e);
		}
	}

	private static JSONObject readMeta(Path targetDir) {
		Path meta = targetDir.resolve(SKILL_META_FILE);
		if (Files.isSymbolicLink(meta) || !Files.isRegularFile(meta)) {
			return null;
		}
		try {
			JSONObject obj = new JSONObject(Files.readString(meta));
			return obj.optString("skill_id").isBlank() ? null : obj;
		} catch (Exception e) {
			logger.debug("SkillStager: unreadable sidecar '{}': {}", meta, e.getMessage());
			return null;
		}
	}

	private static void writeMetaSidecar(Path targetDir, String skillId, String sourceFingerprint, boolean mainTwin)
			throws IOException {
		JSONObject obj = new JSONObject();
		obj.put("skill_id", skillId);
		obj.put("source_fingerprint", sourceFingerprint);
		if (mainTwin) {
			obj.put(MAIN_TWIN_SKILL, true);
		}
		Files.write(targetDir.resolve(SKILL_META_FILE), obj.toString().getBytes(StandardCharsets.UTF_8));
	}

	private static void copyTree(Path source, Path target) throws IOException {
		try (Stream<Path> walk = Files.walk(source)) {
			walk.forEach(src -> {
				try {
					Path dest = target.resolve(source.relativize(src).toString());
					if (Files.isDirectory(src)) {
						Files.createDirectories(dest);
					} else {
						Files.createDirectories(dest.getParent());
						Files.copy(src, dest, StandardCopyOption.REPLACE_EXISTING);
					}
				} catch (IOException e) {
					throw new RuntimeException(e);
				}
			});
		}
	}

	private static void deleteTree(Path root) throws IOException {
		try (Stream<Path> walk = Files.walk(root)) {
			walk.sorted(Comparator.reverseOrder()).forEach(p -> {
				try {
					Files.deleteIfExists(p);
				} catch (IOException e) {
					logger.warn("SkillStager: failed to delete '{}': {}", p, e.getMessage());
				}
			});
		}
	}
}
