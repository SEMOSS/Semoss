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
package prerna.reactor.codeexec;

import java.io.File;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.User;
import prerna.ds.py.PyTranslator;
import prerna.ds.py.PyUtils;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.AssetUtility;
import prerna.util.Constants;
import prerna.util.SymlinkHelper;
import prerna.util.UploadInputUtility;
import prerna.util.Utility;
import prerna.util.git.ProjectSpace;
import prerna.util.sandbox.ISandbox;
import prerna.util.sandbox.SandboxSettings;
import prerna.util.sandbox.SandboxTransporter;

/**
 * Loads a python file as a module into the user's python process and sets it as
 * a variable there. With a project as the space, the file finds its imports in
 * the project's py folder.
 */
public class LoadPyFromFileReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(LoadPyFromFileReactor.class);

	public LoadPyFromFileReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.FILE_PATH.getKey(), ReactorKeysEnum.ALIAS.getKey(),
				ReactorKeysEnum.SPACE.getKey() };
		this.keyRequired = new int[] { 1, 1, 0 };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();
		// this also validates
		String filePath = UploadInputUtility.getFilePath(this.store, this.insight);

		String appFolder = null;
		if (keyValue.containsKey(keysToGet[2])) {
			String space = keyValue.get(keysToGet[2]);
			if (AssetUtility.isProject(space)) {
				ProjectSpace projectSpace = ProjectSpace.parse(space);
				appFolder = (projectSpace.branch() == null ? AssetUtility.getProjectAssetsFolder(space)
						: projectSpace.assetsFolder()) + "/" + Constants.PY_BASE_FOLDER;
				appFolder = appFolder.replace("\\", "/");
			}
		}

		String alias = keyValue.get(keysToGet[1]);
		if (!PyUtils.isValidPythonVariableName(alias)) {
			throw new IllegalArgumentException("Provided alias " + alias + " is not a valid python variable name");
		}
		try {
			PyTranslator pyTranslator = this.insight.getPyTranslator();
			User user = this.insight.getUser();
			// A user has a symlink helper only with chroot on; with chroot off the file
			// is read from the host as it is
			SymlinkHelper helper = user != null && SandboxSettings.chrootEnabled() ? user.getUserSymlinkHelper() : null;
			if (helper != null) {
				ISandbox sandbox = user.getSandbox();
				if (sandbox != null && sandbox.capabilities().needsSync()) {
					SandboxTransporter transporter = helper.getTransporter();
					if (transporter != null) {
						transporter.refreshFromHost();
					}
					String resolvedFile = sandbox.resolvePath(filePath).replace("\\", "/");
					if (resolvedFile.equals(filePath.replace("\\", "/"))) {
						File parent = new File(filePath).getParentFile();
						if (parent != null && parent.isDirectory()) {
							helper.symlinkFolder(parent.getAbsolutePath());
							resolvedFile = sandbox.resolvePath(filePath).replace("\\", "/");
						}
					}
					filePath = resolvedFile;
					if (appFolder != null) {
						appFolder = sandbox.resolvePath(appFolder).replace("\\", "/");
					}
				}
			}
			// without a project there is no folder to search, which pyQuote writes as None
			String script = alias + " = smssutil.load_module_from_file(module_name='" + alias + "', file_path="
					+ PyUtils.pyQuote(filePath) + ", search=" + PyUtils.pyQuote(appFolder) + ")";
			pyTranslator.runScript(script);

			return new NounMetadata("Variable set " + alias, PixelDataType.CONST_STRING);
		} catch (Exception e) {
			classLogger.error("Unable to load the python file {} as module {}", Utility.cleanLogString(filePath), alias,
					e);
			throw new SemossPixelException("Unable to load python file as module. Error: " + e.getMessage(), e);
		}
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description(
				"Load a python file as a variable (alias input) to reference as a class object into the user's python process")
				.key(ReactorKeysEnum.ALIAS, "A valid string input for a python variable name");
	}
}
