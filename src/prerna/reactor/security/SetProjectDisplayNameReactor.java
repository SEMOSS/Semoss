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
package prerna.reactor.security;

import java.io.IOException;
import java.nio.file.Path;
import java.util.concurrent.locks.ReentrantLock;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.utils.SecurityProjectUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.engine.impl.SmssFile;
import prerna.project.api.IProject;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Constants;
import prerna.util.ProjectSyncUtility;
import prerna.util.UploadInputUtility;
import prerna.util.Utility;

public class SetProjectDisplayNameReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(SetProjectDisplayNameReactor.class);

	public SetProjectDisplayNameReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.PROJECT.getKey(), "name" };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();
		String projectId = UploadInputUtility.getProjectNameOrId(this.store);
		if (!SecurityProjectUtils.userIsOwner(this.insight.getUser(), projectId)) {
			throw new IllegalArgumentException("Project " + projectId
					+ " does not exist or user does not have permissions to set the display name. User must be the owner to perform this function.");
		}
		String displayName = this.keyValue.get("name");
		try {
			SecurityProjectUtils.setProjectDisplayName(this.insight.getUser(), projectId, displayName);
		} catch (IllegalAccessException e) {
			throw new IllegalArgumentException(e.getMessage());
		}

		// update smss file, in-memory project object, and push to cloud, under the lock
		// every save of this smss holds, so two saves at once keep both changes
		ReentrantLock lock = ProjectSyncUtility.getProjectLock(projectId);
		lock.lock();
		try {
			IProject project = Utility.getProject(projectId);
			if (project != null) {
				try {
					SmssFile.update(Path.of(project.getSmssFilePath()), Constants.PROJECT_DISPLAY_NAME, displayName);
				} catch (IOException e) {
					classLogger.error("Failed to write the display name to the smss file of project {}", projectId, e);
				}
				project.setDisplayName(displayName);
				ClusterUtil.pushProjectSmss(projectId);
			}
		} finally {
			lock.unlock();
		}

		NounMetadata noun = new NounMetadata(true, PixelDataType.BOOLEAN);
		noun.addAdditionalReturn(
				NounMetadata.getSuccessNounMessage("Successfully set the display name for the project"));
		return noun;
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description("Set the display name for a project");
	}

}
