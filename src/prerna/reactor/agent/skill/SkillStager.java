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
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.Paths;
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
import java.util.concurrent.locks.Lock;
import java.util.function.Predicate;
import java.util.stream.Stream;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.json.JSONObject;

import com.google.common.util.concurrent.Striped;

import prerna.auth.User;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.engine.impl.pipeline.AgentRunOperation;
import prerna.util.FileSystemUtil;
import prerna.util.Utility;
import prerna.util.ValueUtils;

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
 * {@code version/assets/public/} folder, or else
 * {@code version/assets/skill/}).</li>
 * <li>Checks the existing {@code .skill-meta} sidecar in the skill's own folder
 * under {@link #STAGED_SKILLS_DIR}. If the source folder's fingerprint (every
 * entry's path and every file's content) matches the one recorded when it was
 * last staged, the cache hits and the copy is skipped.</li>
 * <li>Otherwise: deletes the folder staged for this slug, if any, copies the
 * source folder over, then writes the {@code .skill-meta} sidecar.</li>
 * </ol>
 *
 * <p>
 * This is a best-effort step - individual skill failures are logged and the run
 * continues.
 *
 * <p>
 * Skills kept in that folder by the project itself are discovered the same way
 * and stay as they are, so an attached skill with the same slug is left out of
 * the run, with the reason. When two attached skills resolve to the same slug,
 * the first one staged wins and the other is left out in the same way.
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
	/**
	 * Key in a skill ref, and in the {@code .skill-meta} sidecar of its staged
	 * copy, for what attached the skill. Only a room's own attachments carry it.
	 */
	public static final String ATTACHED_BY = "attached_by";
	/** {@link #ATTACHED_BY} of a skill the room's own options attach. */
	public static final String ATTACHED_BY_ROOM = "room";
	/** The sidecar that marks a folder as a copy the platform staged */
	static final String SKILL_META_FILE = ".skill-meta";
	private static final String FINGERPRINT_ALGORITHM = "SHA-256";
	/**
	 * One lock per staged copy, by its path. A run that starts and a change to the
	 * room's skills can reach the same copy at once, and a copy written by both
	 * could miss files its sidecar says it has.
	 */
	private static final Striped<Lock> COPY_LOCKS = Striped.lock(64);
	/**
	 * Why a skill the person cannot open, and the agent was not given, is left out
	 */
	static final String NO_ACCESS = "You cannot open this skill and the agent was not given access to it, so this "
			+ "run does not have it. An owner of the skill can give this agent access on the skill's Access Control "
			+ "tab.";
	/** Why a skill with no SKILL.md is left out */
	static final String NO_CONTENT = "This skill has no SKILL.md to load.";
	/**
	 * Why a skill is left out when another attached skill, or one the project keeps
	 * itself, has its folder name
	 */
	static final String SAME_NAME = "Another skill in this run has the same name, and a run can load only one of them.";
	/** Why a skill that could not be copied is left out */
	static final String NOT_COPIED = "This skill could not be copied into the run.";

	/** Not created: every method is static. */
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
	 * @param workingDir the directory the agent works in
	 * @param skillRefs  the skills to stage, each a map with a {@code skill_id}
	 *                   and, for a room's own attachment, an {@link #ATTACHED_BY}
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
			// the folder has to be in the working directory itself, links included
			Utility.resolveWithin(Path.of(workingDir), STAGED_SKILLS_DIR);
			Files.createDirectories(skillsRoot);
		} catch (IOException | IllegalArgumentException e) {
			logger.warn("SkillStager: failed to create skills root '{}'", skillsRoot, e);
			skillRefs.stream().filter(Objects::nonNull).map(ref -> ref.get("skill_id"))
					.filter(skillId -> !ValueUtils.isBlank(skillId))
					.forEach(skillId -> notLoaded.add(new SkillNotLoaded(skillId, NOT_COPIED)));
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
				logger.warn("SkillStager: skipping skill ref with no skill_id: {}",
						Utility.cleanLogString(ref.toString()));
				failed++;
				continue;
			}
			try {
				if (!canOpen(user, skillId)) {
					logger.warn("SkillStager: skill '{}' cannot be opened by the person or the agent; skipping",
							Utility.cleanLogString(skillId));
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
					notLoaded.add(new SkillNotLoaded(skillId, SAME_NAME));
					duplicates++;
					continue;
				}
				StageOutcome outcome = stageFromSource(skillsRoot, info.slug, info.skillDir, skillId,
						ref.get(ATTACHED_BY));
				if (outcome == StageOutcome.STAGED) {
					staged++;
				} else if (outcome == StageOutcome.CACHED) {
					skipped++;
				} else {
					logger.warn(
							"SkillStager: skill '{}' resolves to slug '{}' which the project keeps itself; skipping",
							skillId, info.slug);
					notLoaded.add(new SkillNotLoaded(skillId, SAME_NAME));
					duplicates++;
				}
			} catch (Exception e) {
				logger.warn("SkillStager: failed to stage skill '{}'", Utility.cleanLogString(skillId), e);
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

	/** What {@link #stageFromSource} did with one skill. */
	private enum StageOutcome {
		/** The skill's files were copied. */
		STAGED,
		/** The copy already there matches the skill, so nothing was copied. */
		CACHED,
		/** The project keeps a skill of its own in that folder, which stays. */
		NAME_TAKEN
	}

	/**
	 * Removes the managed copies of skills that are not among these refs and that
	 * {@code gone} says to remove, such as the one of a deleted skill.
	 *
	 * @param workingDir the directory the agent works in
	 * @param skillRefs  the skills the run loads, whose copies stay
	 * @param gone       given the id of a skill the run does not load, whether its
	 *                   copy is removed
	 */
	public static void unstageOthers(String workingDir, List<Map<String, String>> skillRefs, Predicate<String> gone) {
		unstageUnattached(workingDir, skillRefs, meta -> gone.test(meta.optString("skill_id", null)));
	}

	/**
	 * Removes the managed copies of skills the room attached and has since
	 * detached. A copy only an agent's own skill needs stays.
	 *
	 * @param workingDir the room's own working directory
	 * @param skillRefs  the skills a run in the room loads, whose copies stay
	 */
	public static void unstageDetachedFromRoom(String workingDir, List<Map<String, String>> skillRefs) {
		unstageUnattached(workingDir, skillRefs, meta -> ATTACHED_BY_ROOM.equals(meta.optString(ATTACHED_BY, null)));
	}

	/**
	 * Removes the managed copies of skills that are not among these refs and whose
	 * {@code .skill-meta} sidecar {@code gone} accepts.
	 *
	 * @param workingDir the directory the agent works in
	 * @param skillRefs  the skills whose copies stay, or null for none
	 * @param gone       given the sidecar of any other skill's copy, whether that
	 *                   copy is removed
	 */
	private static void unstageUnattached(String workingDir, List<Map<String, String>> skillRefs,
			Predicate<JSONObject> gone) {
		Set<String> attached = new HashSet<>();
		if (skillRefs != null) {
			skillRefs.stream().filter(Objects::nonNull).forEach(ref -> attached.add(ref.get("skill_id")));
		}
		unstageWhere(workingDir, meta -> {
			String skillId = meta.optString("skill_id", null);
			return skillId != null && !attached.contains(skillId) && gone.test(meta);
		});
	}

	/**
	 * Removes the managed copies whose {@code .skill-meta} sidecar {@code gone}
	 * accepts. A folder without a sidecar is the project's own skill and stays.
	 * Each copy is read and removed under its own lock, and one that cannot be read
	 * or removed is logged and does not stop the ones after it.
	 *
	 * @param workingDir the directory the agent works in; nothing is removed when
	 *                   it is blank or holds no staged skills
	 * @param gone       given a copy's sidecar, whether that copy is removed
	 */
	private static void unstageWhere(String workingDir, Predicate<JSONObject> gone) {
		if (workingDir == null || workingDir.isBlank()) {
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
				Lock copyLock = copyLock(target);
				copyLock.lock();
				try {
					if (!isStagedCopy(target)) {
						continue;
					}
					JSONObject identity = readMetaSidecar(target);
					if (gone.test(identity)) {
						deleteStagedCopy(target, identity.optString("skill_id", null),
								identity.optString(ATTACHED_BY, null));
						logger.info("SkillStager: removed detached skill '{}' from '{}'",
								identity.optString("skill_id", null), target);
					}
				} catch (Exception e) {
					logger.warn("SkillStager: could not check/remove detached skill at '{}'", target, e);
				} finally {
					copyLock.unlock();
				}
			}
		} catch (IOException e) {
			logger.warn("SkillStager: could not inspect staged skills at '{}'", skillsRoot, e);
		}
	}

	/**
	 * Copies one skill into its folder under the staged skills, unless the copy
	 * there already matches the source or the project keeps a skill of its own in
	 * that folder. A copy that does not match is wiped first. Its
	 * {@code .skill-meta} sidecar is written before the files without the
	 * fingerprint, so a copy that was interrupted is staged again, and is completed
	 * after them.
	 *
	 * <p>
	 * A copy a room attached keeps that mark when a run that brings the skill
	 * itself stages it, as a subagent working in the room's folder can, so the room
	 * can still remove it.
	 *
	 * @param skillsRoot the folder that holds the staged skills
	 * @param slug       the skill's folder name in it
	 * @param sourceDir  the skill's content folder
	 * @param identity   the skill's project id, which the sidecar records, so two
	 *                   skills with one slug are never taken for each other
	 * @param attachedBy what attached the skill to this run, such as
	 *                   {@link #ATTACHED_BY_ROOM}, or null
	 * @return whether the skill was copied, its copy was already current, or the
	 *         project has a skill of its own there
	 * @throws IOException when the source cannot be read or the copy cannot be
	 *                     written
	 */
	private static StageOutcome stageFromSource(Path skillsRoot, String slug, Path sourceDir, String identity,
			String attachedBy) throws IOException {
		String sourceFingerprint = computeFingerprint(sourceDir);
		Path targetDir = skillsRoot.resolve(slug);
		Lock copyLock = copyLock(targetDir);
		copyLock.lock();
		try {
			if (Files.exists(targetDir, LinkOption.NOFOLLOW_LINKS) && !isStagedCopy(targetDir)) {
				return StageOutcome.NAME_TAKEN;
			}
			String markBefore = attachedByMark(targetDir, identity);
			String mark = attachedBy != null ? attachedBy : markBefore;
			if (cacheHit(targetDir, identity, sourceFingerprint)) {
				// The files are current, so at most the mark is written, as when the room
				// attaches a skill its agent had brought
				if (!Objects.equals(mark, markBefore)) {
					writeMetaSidecar(targetDir, identity, sourceFingerprint, mark);
				}
				return StageOutcome.CACHED;
			}

			if (Files.exists(targetDir)) {
				deleteStagedCopy(targetDir, identity, mark);
				logger.info("SkillStager: re-staging skill '{}' (slug='{}') - wiped existing dir", identity, slug);
			}
			Files.createDirectories(targetDir);
			writeMetaSidecar(targetDir, identity, "", mark);

			copyTree(sourceDir, targetDir);
			writeMetaSidecar(targetDir, identity, sourceFingerprint, mark);
			logger.info("SkillStager: staged skill '{}' from '{}' into '{}'", identity, sourceDir, targetDir);
			return StageOutcome.STAGED;
		} finally {
			copyLock.unlock();
		}
	}

	/**
	 * Whether a folder under the staged skills is a copy the platform made. A
	 * folder without a {@code .skill-meta} sidecar is the project's own skill.
	 *
	 * @param targetDir the skill's folder
	 * @return whether it is a folder with a sidecar, neither of them a link
	 */
	private static boolean isStagedCopy(Path targetDir) {
		return Files.isDirectory(targetDir, LinkOption.NOFOLLOW_LINKS)
				&& Files.isRegularFile(targetDir.resolve(SKILL_META_FILE), LinkOption.NOFOLLOW_LINKS);
	}

	/**
	 * The lock that changes to a staged copy are made under.
	 *
	 * @param targetDir the staged skill's folder
	 * @return the lock for that folder, the same one however its path is written
	 */
	private static Lock copyLock(Path targetDir) {
		return COPY_LOCKS.get(targetDir.toAbsolutePath().normalize());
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
			entries = walk.filter(entry -> !Utility.isLinkOutOfFolder(sourceDir, entry)).sorted().toList();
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

	/**
	 * Whether the staged copy at {@code targetDir} is this skill, as its source is
	 * now. A copy whose sidecar is missing or cannot be read is not, so it is
	 * staged again.
	 *
	 * @param targetDir           the staged skill's folder
	 * @param skillId             the skill
	 * @param expectedFingerprint the {@link #computeFingerprint} of the skill's
	 *                            content folder
	 * @return whether the copy can be used as it is
	 */
	private static boolean cacheHit(Path targetDir, String skillId, String expectedFingerprint) {
		Path meta = targetDir.resolve(SKILL_META_FILE);
		if (!Files.exists(meta)) {
			return false;
		}
		try {
			JSONObject obj = readMetaSidecar(targetDir);
			String metaSkillId = obj.optString("skill_id", null);
			String metaFingerprint = obj.optString("source_fingerprint", null);
			return skillId.equals(metaSkillId) && expectedFingerprint.equals(metaFingerprint);
		} catch (Exception e) {
			logger.debug("SkillStager: cache miss for skill '{}' - unreadable sidecar: {}", skillId, e.getMessage());
			return false;
		}
	}

	/**
	 * What the copy at {@code targetDir} says attached the skill.
	 *
	 * @param targetDir the staged skill's folder
	 * @param skillId   the skill the copy has to be of
	 * @return the {@link #ATTACHED_BY} mark, or null when there is no readable copy
	 *         of this skill or it has none
	 */
	private static String attachedByMark(Path targetDir, String skillId) {
		if (!Files.exists(targetDir.resolve(SKILL_META_FILE))) {
			return null;
		}
		try {
			JSONObject meta = readMetaSidecar(targetDir);
			return skillId.equals(meta.optString("skill_id", null)) ? meta.optString(ATTACHED_BY, null) : null;
		} catch (Exception e) {
			logger.debug("SkillStager: no mark for skill '{}' - unreadable sidecar: {}", skillId, e.getMessage());
			return null;
		}
	}

	/**
	 * Reads the {@code .skill-meta} sidecar of a staged skill.
	 *
	 * @param targetDir the staged skill's folder
	 * @return the sidecar, in the shape {@link #writeMetaSidecar} writes
	 * @throws IOException            when the file cannot be read
	 * @throws org.json.JSONException when the file is not a JSON object
	 */
	private static JSONObject readMetaSidecar(Path targetDir) throws IOException {
		return new JSONObject(Files.readString(targetDir.resolve(SKILL_META_FILE)));
	}

	/**
	 * Writes the {@code .skill-meta} sidecar of a staged skill, such as
	 * {@code {"skill_id":"...","source_fingerprint":"...","attached_by":"room"}}.
	 *
	 * @param targetDir         the staged skill's folder
	 * @param skillId           the skill
	 * @param sourceFingerprint the {@link #computeFingerprint} of the folder it was
	 *                          copied from, or empty while the files are copied or
	 *                          deleted
	 * @param attachedBy        what attached the skill; {@code attached_by} is left
	 *                          out when it is null
	 * @throws IOException when the file cannot be written
	 */
	private static void writeMetaSidecar(Path targetDir, String skillId, String sourceFingerprint, String attachedBy)
			throws IOException {
		JSONObject obj = new JSONObject();
		obj.put("skill_id", skillId);
		obj.put("source_fingerprint", sourceFingerprint);
		obj.putOpt(ATTACHED_BY, attachedBy);
		Files.write(targetDir.resolve(SKILL_META_FILE), obj.toString().getBytes(StandardCharsets.UTF_8));
	}

	/**
	 * Copies a folder and everything in it, replacing files that are already there.
	 * A symbolic link that leads out of the folder is left out.
	 *
	 * @param source the folder to copy
	 * @param target the folder the copy goes in, made when it is missing
	 * @throws IOException when an entry cannot be read or copied
	 */
	private static void copyTree(Path source, Path target) throws IOException {
		FileSystemUtil.copyDirectory(source.toFile(), target.toFile(), source.toString(), false);
	}

	/**
	 * Deletes a staged copy and everything in it, deepest entries first. An entry
	 * that cannot be deleted is logged and the rest are still deleted. The
	 * {@code .skill-meta} sidecar loses its fingerprint first and is deleted last,
	 * so what is left of a copy still counts as one and is never taken for a whole
	 * one.
	 *
	 * @param root       the staged skill's folder
	 * @param skillId    the skill, for the sidecar
	 * @param attachedBy what attached the skill, for the sidecar, or null
	 * @throws IOException when the folder cannot be opened or its sidecar written,
	 *                     or something in it could not be deleted
	 */
	private static void deleteStagedCopy(Path root, String skillId, String attachedBy) throws IOException {
		writeMetaSidecar(root, skillId, "", attachedBy);
		Path sidecar = root.resolve(SKILL_META_FILE);
		List<Path> entries;
		try (Stream<Path> walk = Files.walk(root)) {
			entries = walk.filter(p -> !p.equals(root) && !p.equals(sidecar)).sorted(Comparator.reverseOrder())
					.toList();
		}
		int left = 0;
		for (Path p : entries) {
			try {
				Files.deleteIfExists(p);
			} catch (IOException e) {
				logger.warn("SkillStager: failed to delete '{}'", p, e);
				left++;
			}
		}
		if (left > 0) {
			throw new IOException("Could not delete " + left + " files or folders of the staged skill in " + root);
		}
		Files.deleteIfExists(sidecar);
		Files.deleteIfExists(root);
	}
}
