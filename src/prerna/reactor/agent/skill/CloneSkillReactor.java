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

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.HashMap;
import java.util.Map;
import java.util.stream.Stream;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.github.f4b6a3.uuid.alt.GUID;

import prerna.auth.User;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.project.impl.ProjectHelper;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.usertracking.AuditEventType;
import prerna.usertracking.AuditTargetType;
import prerna.usertracking.UserAuditTrailUtils;
import prerna.util.AssetUtility;
import prerna.util.Constants;
import prerna.util.Utility;

/**
 * Clones an existing skill into a new skill-project owned by the calling user.
 * Cloning a built-in platform skill produces a personal copy the caller can
 * edit. The caller becomes the owner of the underlying project.
 *
 * <p>
 * What gets copied:
 * <ul>
 * <li>Every file under the source's skill content folder (SKILL.md + any
 * helpers).</li>
 * <li>The description, re-synthesized into the clone's SKILL.md
 * frontmatter.</li>
 * </ul>
 *
 * <p>
 * What does <em>not</em> carry over:
 * <ul>
 * <li>Git history - the new project starts fresh.</li>
 * <li>Workspace attachments - the cloner can attach the clone wherever they
 * want via {@code AttachSkillToWorkspace}.</li>
 * <li>The source's owner / sharing.</li>
 * </ul>
 *
 * <p>
 * Inputs:
 * <ul>
 * <li>{@code skillId} - source skill identifier (required)</li>
 * <li>{@code name} - name for the new skill. Defaults to the source's name
 * followed by {@code "Copy"} ({@link Utility#defaultCloneName(String)}).</li>
 * </ul>
 *
 * <p>
 * Authorization: caller must be able to view the source skill-project and the
 * project must be explicitly enabled as a template.
 */
public class CloneSkillReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(CloneSkillReactor.class);

	private static final String SKILL_ID = "skillId";

	public CloneSkillReactor() {
		this.keysToGet = new String[] { SKILL_ID,
				ReactorKeysEnum.CATALOG_NAME.getKey() + "," + ReactorKeysEnum.NAME.getKey() };
		this.keyRequired = new int[] { 1, 0 };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();

		String sourceSkillId = this.keyValue.get(SKILL_ID);
		String nameInput = this.keyValue.get(ReactorKeysEnum.CATALOG_NAME.getKey());

		if (sourceSkillId == null || sourceSkillId.isEmpty()) {
			throw new IllegalArgumentException("skillId is required");
		}

		User user = this.insight.getUser();
		if (!SecurityProjectUtils.userCanViewProject(user, sourceSkillId)) {
			throw new IllegalArgumentException(
					"Skill " + sourceSkillId + " does not exist or user does not have permission to view it");
		}
		if (!SecurityProjectUtils.userCanCloneProject(user, sourceSkillId)) {
			throw new IllegalArgumentException("This skill is not a template, so only its owners can clone it.");
		}

		if (!SkillProjects.isSkillProject(sourceSkillId)) {
			throw new IllegalArgumentException("Skill not found: " + sourceSkillId);
		}
		SkillProjects.SkillInfo source = SkillProjects.resolve(sourceSkillId);
		String sourceName = source.name;
		String sourceDescription = source.description;

		// the default name leaves out the characters a name cannot hold, so it always
		// follows the rule for a new skill's name
		String newName = (nameInput != null && !nameInput.isEmpty()) ? nameInput : Utility.defaultCloneName(sourceName);
		if (!Utility.validateName(newName)) {
			throw new IllegalArgumentException(
					"Invalid Name: It must start with a letter and can only contain letters, numbers, and spaces.");
		}
		String newSkillId = GUID.v7().toString();
		String newSlug = Skill.slugify(newName);

		Path sourceSkillDir = source.skillDir;
		if (sourceSkillDir == null || !Files.isDirectory(sourceSkillDir)) {
			throw new IllegalStateException("Source skill content folder does not exist for skill: " + sourceSkillId);
		}

		try {
			// Clones are always personal copies owned by the caller.
			ProjectHelper.createSkillProject(newSkillId, newName, /* global */ false, /* gitProvider */ null,
					/* gitCloneUrl */ null, user, classLogger);

			String newAssetsFolder = AssetUtility.getProjectAssetsFolder(newSkillId);
			File newSkillDir = new File(newAssetsFolder, Skill.SKILL_ASSET_SUBFOLDER);
			if (!newSkillDir.exists() && !newSkillDir.mkdirs()) {
				throw new IllegalStateException(
						"Failed to create skill content folder: " + newSkillDir.getAbsolutePath());
			}

			copyTree(sourceSkillDir, newSkillDir.toPath());

			// Re-synthesize the frontmatter so the file on disk matches the clone's
			// name (which may differ from the source).
			Path newSkillFile = newSkillDir.toPath().resolve(Skill.SKILL_FILE);
			String bodyOnly = Files.exists(newSkillFile)
					? Skill.stripFrontmatter(new String(Files.readAllBytes(newSkillFile), StandardCharsets.UTF_8))
					: "";
			String finalContent = Skill.buildFrontmatter(newName, sourceDescription) + bodyOnly;
			Files.write(newSkillFile, finalContent.getBytes(StandardCharsets.UTF_8));
			SkillProjects.pushContent(newSkillId);
		} catch (Exception e) {
			classLogger.error("Failed to clone skill into '{}' (id {})", newName, newSkillId, e);
			throw new IllegalArgumentException("Failed to clone skill: " + e.getMessage(), e);
		}

		Map<String, Object> response = new HashMap<>();
		response.put("skill_id", newSkillId);
		response.put("project_id", newSkillId);
		response.put("name", newName);
		response.put("slug", newSlug);
		response.put("source_skill_id", sourceSkillId);
		UserAuditTrailUtils.recordResourceEvent(user, AuditEventType.SKILL_CREATE, AuditTargetType.SKILL, newSkillId,
				newName, newSkillId, null, null, Map.of("clonedFrom", sourceSkillId));
		return new NounMetadata(response, PixelDataType.MAP, PixelOperationType.OPERATION);
	}

	private static void copyTree(Path source, Path target) throws java.io.IOException {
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
				} catch (java.io.IOException e) {
					throw new RuntimeException(e);
				}
			});
		}
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description("Clones a skill into a new skill-project owned by the caller")
				.key(SKILL_ID, "Identifier of the source skill to clone")
				.key(ReactorKeysEnum.CATALOG_NAME, "The name of the clone, which starts with a letter and holds only "
						+ "letters, numbers, spaces, _ and -. Defaults to the skill name, without the characters a "
						+ "name cannot hold, followed by \"" + Constants.CLONE_NAME_SUFFIX + "\"");
	}
}
