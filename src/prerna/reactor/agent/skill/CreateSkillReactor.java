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
import java.util.HashMap;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.github.f4b6a3.uuid.alt.GUID;

import prerna.auth.User;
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
import prerna.util.Utility;

/**
 * Creates a new skill.
 *
 * <p>
 * A skill is a Project of type {@code SKILL}. This reactor:
 * <ol>
 * <li>Creates the underlying Project via
 * {@link ProjectHelper#createSkillProject}.</li>
 * <li>Writes {@code SKILL.md} (and helper files, if any) into
 * {@code <project>/version/assets/public/}.</li>
 * </ol>
 *
 * <p>
 * Inputs:
 * <ul>
 * <li>{@code skillContent} - SKILL.md body, with or without a YAML frontmatter
 * block (required)</li>
 * <li>{@code name} - display name. Wins over the frontmatter's {@code name}
 * when supplied; frontmatter is the fallback only when the param is omitted
 * entirely.</li>
 * <li>{@code description} - same rule as {@code name}: wins over the
 * frontmatter's {@code description} when supplied; frontmatter is the fallback
 * only when the param is omitted entirely.</li>
 * </ul>
 *
 * <p>
 * When the supplied {@code skillContent} already starts with a {@code ---}
 * frontmatter block it is written to disk verbatim. When it does not, a
 * frontmatter block is synthesized from {@code name} and {@code description}
 * and prepended before write, so the file on disk is always self-describing.
 *
 * <p>
 * Returns the newly assigned {@code skillId} (== the underlying project id).
 */
public class CreateSkillReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(CreateSkillReactor.class);

	private static final String SKILL_CONTENT = "skillContent";

	public CreateSkillReactor() {
		this.keysToGet = new String[] { SKILL_CONTENT,
				ReactorKeysEnum.CATALOG_NAME.getKey() + "," + ReactorKeysEnum.NAME.getKey(),
				ReactorKeysEnum.DESCRIPTION.getKey(), };
		this.keyRequired = new int[] { 1, 0, 0 };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();

		Map<String, Object> response = create(this.insight.getUser(), this.keyValue.get(SKILL_CONTENT),
				this.keyValue.get(ReactorKeysEnum.CATALOG_NAME.getKey()),
				this.keyValue.get(ReactorKeysEnum.DESCRIPTION.getKey()));
		return new NounMetadata(response, PixelDataType.MAP, PixelOperationType.OPERATION);
	}

	/**
	 * Creates a private skill owned by {@code user}; returns skill_id, project_id,
	 * slug and name.
	 */
	public static Map<String, Object> create(User user, String skillContent, String nameInput, String descInput) {
		if (skillContent == null || skillContent.isEmpty()) {
			throw new IllegalArgumentException("skillContent is required");
		}

		// Explicit name/description params win when supplied; frontmatter is the
		// fallback only when a param is omitted entirely. The file on disk is left
		// alone if it already carries a frontmatter block (even if partial) and
		// gets a synthesized block prepended only when one is entirely absent.
		Skill.Frontmatter fm = Skill.parseFrontmatter(skillContent);
		boolean hasFrontmatter = Skill.hasFrontmatterBlock(skillContent);
		String name = firstNonEmpty(nameInput, fm.name);
		String description = firstNonEmpty(descInput, fm.description);
		if (name == null) {
			throw new IllegalArgumentException(
					"name is required: provide a 'name' input, or include 'name' in the SKILL.md frontmatter");
		}
		// a skill is a project, so its name follows the rule for a new project's name
		if (!Utility.validateName(name)) {
			throw new IllegalArgumentException(
					"Invalid Name: It must start with a letter and can only contain letters, numbers, and spaces.");
		}
		if (description == null) {
			throw new IllegalArgumentException("description is required: provide a 'description' input, "
					+ "or include 'description' in the SKILL.md frontmatter");
		}

		String skillId = GUID.v7().toString();
		String slug = Skill.slugify(name);
		String contentToWrite = hasFrontmatter ? skillContent
				: Skill.buildFrontmatter(name, description) + skillContent;

		try {
			ProjectHelper.createSkillProject(skillId, name, /* global */ false, /* gitProvider */ null,
					/* gitCloneUrl */ null, user, classLogger);

			String assetsFolder = AssetUtility.getProjectAssetsFolder(skillId);
			File skillDir = new File(assetsFolder, Skill.SKILL_ASSET_SUBFOLDER);
			if (!skillDir.exists() && !skillDir.mkdirs()) {
				throw new IllegalStateException("Failed to create skill content folder: " + skillDir.getAbsolutePath());
			}
			Path skillFile = skillDir.toPath().resolve(Skill.SKILL_FILE);
			Files.write(skillFile, contentToWrite.getBytes(StandardCharsets.UTF_8));
			SkillProjects.pushContent(skillId);
		} catch (Exception e) {
			classLogger.error("Failed to create skill '{}' (id {})", name, skillId, e);
			throw new IllegalArgumentException("Failed to create skill: " + e.getMessage(), e);
		}

		Map<String, Object> response = new HashMap<>();
		response.put("skill_id", skillId);
		response.put("project_id", skillId);
		response.put("slug", slug);
		response.put("name", name);
		UserAuditTrailUtils.recordResourceEvent(user, AuditEventType.SKILL_CREATE, AuditTargetType.SKILL, skillId, name,
				skillId, null, null, Map.of("slug", slug));
		return response;
	}

	private static String firstNonEmpty(String a, String b) {
		if (a != null && !a.isEmpty()) {
			return a;
		}
		if (b != null && !b.isEmpty()) {
			return b;
		}
		return null;
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description(
				"Creates a new skill (a SKILL-type Project) and writes its SKILL.md into the project's version/assets/public/ folder")
				.key(SKILL_CONTENT,
						"SKILL.md body, with or without a YAML frontmatter block. "
								+ "A frontmatter block will be synthesized from 'name' and 'description' if absent")
				.key(ReactorKeysEnum.CATALOG_NAME,
						"The skill's name, which starts with a letter and holds only letters, numbers, spaces, _ "
								+ "and -. Wins over the SKILL.md frontmatter's 'name' when supplied; "
								+ "frontmatter is the fallback only when this param is omitted entirely")
				.key(ReactorKeysEnum.DESCRIPTION,
						"Description. Wins over the SKILL.md frontmatter's 'description' when supplied; "
								+ "frontmatter is the fallback only when this param is omitted entirely");
	}
}
