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
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Stream;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.json.JSONObject;

import prerna.auth.User;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.engine.impl.pipeline.AgentRunOperation;

/**
 * Materializes attached skills into {@value #STAGED_SKILLS_DIR} under a working
 * directory, where Claude Code and the SEMOSS harness ({@link SkillScanner})
 * both discover them at agent run time.
 *
 * <p>
 * For each skill ref in the merged {@code agentConfig.getSkills()} list, this
 * stager:
 * <ol>
 * <li>Resolves the skill project's identity and content folder via
 * {@link SkillProjects#resolve} (SKILL.md frontmatter under the project's
 * {@code version/assets/public/} or legacy {@code version/assets/skill/}
 * folder).</li>
 * <li>Checks the existing {@code .skill-meta} sidecar in the skill's own folder
 * under {@link #STAGED_SKILLS_DIR}. If the source folder's fingerprint (every
 * entry's path and every file's content) matches the one recorded when it was
 * last staged, the cache hits and the copy is skipped.</li>
 * <li>Otherwise: wipes any previously-staged skill folder for this slug, copies
 * the source folder over, then writes the {@code .skill-meta} sidecar.</li>
 * </ol>
 *
 * <p>
 * This is a best-effort step - individual skill failures are logged and the run
 * continues.
 *
 * <p>
 * Skills kept in that folder by the project itself are discovered the same way.
 * When two attached skills resolve to the same slug, the first one staged wins
 * and the duplicate is skipped with a warning.
 */
public final class SkillStager {

	private static final Logger logger = LogManager.getLogger(SkillStager.class);

	/**
	 * Folder in the working directory that holds what the platform stages for a
	 * run, such as the attached skills. An agent's own files are kept out of it.
	 * Claude Code looks for a project's skills under this name only.
	 */
	public static final String STAGING_DIR = ".claude";
	/**
	 * Where attached skills are staged, relative to the working directory. The
	 * platform skills under {@code project/} and the agent docs spell this path
	 * out, and {@link SkillScanner#SKILL_HOST_DIRS} lists it, so all of them have
	 * to match it.
	 */
	public static final String STAGED_SKILLS_DIR = STAGING_DIR + "/skills";
	private static final String SKILL_META_FILE = ".skill-meta";
	private static final String FINGERPRINT_ALGORITHM = "SHA-256";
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
	 * Stage every skill ref in {@code skillRefs} under {@link #STAGED_SKILLS_DIR}
	 * in {@code workingDir}. Nothing is staged when {@code workingDir} is blank or
	 * {@code skillRefs} is empty. A skill is staged only when the person can view
	 * it or the agent whose run this is was given it ({@code AgentRunOperation});
	 * that is checked before the skill is loaded.
	 *
	 * @param workingDir agent's working directory
	 * @param skillRefs  merged skill references: each map should contain
	 *                   {@code skill_id} (required)
	 * @param user       the person the run is for, or null
	 * @return the skills left out, with why, so the run can show them
	 */
	public static List<SkillNotLoaded> stage(String workingDir, List<Map<String, String>> skillRefs, User user) {
		List<SkillNotLoaded> notLoaded = new ArrayList<>();
		if (workingDir == null || workingDir.trim().isEmpty()) {
			return notLoaded;
		}
		if (skillRefs == null || skillRefs.isEmpty()) {
			return notLoaded;
		}

		Path skillsRoot = Paths.get(workingDir, STAGED_SKILLS_DIR);
		try {
			Files.createDirectories(skillsRoot);
		} catch (IOException e) {
			logger.warn("SkillStager: failed to create skills root '{}': {}", skillsRoot, e.getMessage());
			return notLoaded;
		}

		int staged = 0;
		int skipped = 0;
		int duplicates = 0;
		int failed = 0;
		Set<String> stagedSlugs = new HashSet<>();
		for (Map<String, String> ref : skillRefs) {
			if (ref == null) {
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
				if (!stagedSlugs.add(info.slug)) {
					// two attached skills resolved to the same slug - first one staged wins,
					// otherwise the identity mismatch would wipe-and-copy on every run
					logger.warn("SkillStager: skill '{}' resolves to slug '{}' which is already staged this run; "
							+ "skipping duplicate", skillId, info.slug);
					duplicates++;
					continue;
				}
				StageOutcome outcome = stageFromSource(skillsRoot, info.slug, info.skillDir, skillId);
				if (outcome == StageOutcome.STAGED) {
					staged++;
				} else if (outcome == StageOutcome.CACHED) {
					skipped++;
				} else {
					notLoaded.add(new SkillNotLoaded(skillId, NOT_COPIED));
					failed++;
				}
			} catch (Exception e) {
				logger.warn("SkillStager: failed to stage skill '{}': {}", skillId, e.getMessage(), e);
				notLoaded.add(new SkillNotLoaded(skillId, NOT_COPIED));
				failed++;
			}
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
	 * Removes the managed copies of skills that are not among these refs and that
	 * {@code gone} says are no longer wanted, such as one deleted since the last
	 * run.
	 */
	public static void unstageOthers(String workingDir, List<Map<String, String>> skillRefs, Predicate<String> gone) {
		if (workingDir == null || workingDir.isBlank()) {
			return;
		}
		Path skillsRoot = Paths.get(workingDir, STAGED_SKILLS_DIR);
		if (!Files.isDirectory(skillsRoot) || Files.isSymbolicLink(skillsRoot)) {
			return;
		}
		Set<String> attached = new HashSet<>();
		if (skillRefs != null) {
			skillRefs.stream().filter(Objects::nonNull).forEach(ref -> attached.add(ref.get("skill_id")));
		}
		Set<String> stale = new HashSet<>();
		try (Stream<Path> children = Files.list(skillsRoot)) {
			for (Path child : children.toList()) {
				Path meta = child.resolve(SKILL_META_FILE);
				if (Files.isRegularFile(meta) && !Files.isSymbolicLink(meta)) {
					String skillId = new JSONObject(Files.readString(meta)).optString("skill_id", null);
					if (skillId != null && !attached.contains(skillId) && gone.test(skillId)) {
						stale.add(skillId);
					}
				}
			}
		} catch (IOException | RuntimeException e) {
			logger.warn("SkillStager: could not check for detached skills at '{}': {}", skillsRoot, e.getMessage());
		}
		stale.forEach(skillId -> unstage(workingDir, skillId));
	}

	/** Remove only managed copies of a skill that is no longer attached. */
	public static void unstage(String workingDir, String skillId) {
		if (workingDir == null || workingDir.isBlank() || skillId == null || skillId.isBlank()) {
			return;
		}
		Path skillsRoot = Paths.get(workingDir, STAGED_SKILLS_DIR);
		if (!Files.isDirectory(skillsRoot) || Files.isSymbolicLink(skillsRoot)) {
			return;
		}
		try (Stream<Path> children = Files.list(skillsRoot)) {
			for (Path target : children.toList()) {
				if (!Files.isDirectory(target) || Files.isSymbolicLink(target)) {
					continue;
				}
				Path meta = target.resolve(SKILL_META_FILE);
				if (!Files.isRegularFile(meta) || Files.isSymbolicLink(meta)) {
					continue;
				}
				try {
					JSONObject identity = new JSONObject(Files.readString(meta));
					if (skillId.equals(identity.optString("skill_id", null))) {
						deleteTree(target);
						logger.info("SkillStager: removed detached skill '{}' from '{}'", skillId, target);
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
	private static StageOutcome stageFromSource(Path skillsRoot, String slug, Path sourceDir, String identity)
			throws IOException {
		String sourceFingerprint = computeFingerprint(sourceDir);
		Path targetDir = skillsRoot.resolve(slug);
		if (cacheHit(targetDir, identity, sourceFingerprint)) {
			return StageOutcome.CACHED;
		}

		if (Files.exists(targetDir)) {
			deleteTree(targetDir);
			logger.info("SkillStager: re-staging skill '{}' (slug='{}') - wiped existing dir", identity, slug);
		}
		Files.createDirectories(targetDir);

		copyTree(sourceDir, targetDir);
		writeMetaSidecar(targetDir, identity, sourceFingerprint);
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
	 * @return the fingerprint, as lowercase hex
	 * @throws IOException when the folder or one of its files cannot be read
	 */
	private static String computeFingerprint(Path sourceDir) throws IOException {
		List<Path> entries;
		try (Stream<Path> walk = Files.walk(sourceDir)) {
			entries = walk.sorted().toList();
		}
		MessageDigest fingerprint = newDigest();
		for (Path entry : entries) {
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

	private static boolean cacheHit(Path targetDir, String skillId, String expectedFingerprint) {
		Path meta = targetDir.resolve(SKILL_META_FILE);
		if (!Files.exists(meta)) {
			return false;
		}
		try {
			String text = new String(Files.readAllBytes(meta), StandardCharsets.UTF_8);
			JSONObject obj = new JSONObject(text);
			String metaSkillId = obj.optString("skill_id", null);
			String metaFingerprint = obj.optString("source_fingerprint", null);
			return skillId.equals(metaSkillId) && expectedFingerprint.equals(metaFingerprint);
		} catch (Exception e) {
			logger.debug("SkillStager: cache miss for skill '{}' - unreadable sidecar: {}", skillId, e.getMessage());
			return false;
		}
	}

	private static void writeMetaSidecar(Path targetDir, String skillId, String sourceFingerprint) throws IOException {
		JSONObject obj = new JSONObject();
		obj.put("skill_id", skillId);
		obj.put("source_fingerprint", sourceFingerprint);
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
