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
package prerna.util.git.reactors;

import java.io.File;

import prerna.reactor.AbstractReactor;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Utility;
import prerna.util.git.GitFetchUtils;

/**
 * Clones a git repository into a folder of a space, which is the current
 * insight, the user's own assets or a project. The clone gets a folder named
 * after the last part of the web address.
 *
 * @deprecated kept for the BI client.
 */
@Deprecated
public class GitCloneReactor extends AbstractReactor {

	@Deprecated
	public GitCloneReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.URL.getKey(), ReactorKeysEnum.FILE_PATH.getKey(),
				ReactorKeysEnum.SPACE.getKey() };
		this.keyRequired = new int[] { 1 };
	}

	@Deprecated
	@Override
	public NounMetadata execute() {
		organizeKeys();
		String repoURL = keyValue.get(keysToGet[0]);
		if (!Utility.isWebAddress(repoURL)) {
			SemossPixelException exception = new SemossPixelException(
					NounMetadata.getErrorNounMessage("Not a valid URL - " + repoURL));
			exception.setContinueThreadOfExecution(false);
			throw exception;
		}
		String filePath = this.keyValue.get(this.keysToGet[1]);
		String space = this.keyValue.get(this.keysToGet[2]);
		// also checks that the user may edit the space
		File parentFolder = getSpaceFile(filePath, space, true);

		// clone repo into a folder named after the last part of its address
		String repoName = Utility.requireSafePathSegment(Utility.getInstanceName(repoURL), "repository name");
		String repoPath = Utility.fileInFolder(parentFolder.getPath(), repoName).getPath();
		GitFetchUtils.cloneApp(repoURL, repoPath);

		// check if clone was successful
		File clonePath = new File(repoPath);
		if (!clonePath.exists()) {
			SemossPixelException exception = new SemossPixelException(
					NounMetadata.getErrorNounMessage("Unable to clone " + repoURL));
			exception.setContinueThreadOfExecution(false);
			throw exception;
		}

		return NounMetadata.getSuccessNounMessage("Successfully cloned " + repoURL);
	}

}
