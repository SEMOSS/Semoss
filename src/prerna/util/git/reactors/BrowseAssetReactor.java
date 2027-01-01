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
import java.io.FileInputStream;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.util.Enumeration;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.reactor.AbstractReactor;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.AssetUtility;
import prerna.util.CmdExecUtil;
import prerna.util.Constants;
import prerna.util.Utility;
import prerna.util.git.GitAssetUtils;

/**
 * Lists the files and folders directly inside a folder of a space, which is the
 * current insight, the user's own assets or a project. Hidden folders, whose
 * name starts with a dot, are left out. Listing the top of a project also makes
 * it the context of the insight.
 */
public class BrowseAssetReactor extends AbstractReactor {

	private static Logger classLogger = LogManager.getLogger(BrowseAssetReactor.class);

	public BrowseAssetReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.FILE_PATH.getKey(), ReactorKeysEnum.SPACE.getKey() };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();

		String space = this.keyValue.get(this.keysToGet[1]);
		String assetFolder = AssetUtility.getRootFolderPath(this.insight, space, false);
		String replacer = "";

		// specific folder to browse
		String locFolder = assetFolder;
		if (keyValue.containsKey(keysToGet[0])) {
			locFolder = Utility.fileInFolder(assetFolder, keyValue.get(keysToGet[0])).getPath().replace("\\", "/");
		}

		// the top of a project becomes the context of the insight
		if (!keyValue.containsKey(keysToGet[0]) && space != null) {
			try {
				this.insight.setContext(space);
				// if we have a chroot, mount the project for that user.
				if (Boolean.parseBoolean(Utility.getDIHelperProperty(Constants.CHROOT_ENABLE))) {
					// get the app_root folder for the project
					this.insight.getUser().getSandbox().grantFolder(assetFolder);
				}
			} catch (IllegalArgumentException e) {
				// the folder is still listed when it cannot become the context
			}
		}

		File dirFile = new File(assetFolder + "/" + locFolder);
		if (!dirFile.exists()) {
			// if this file doesn't exist.. it has not been cloned yet. so clone and then go
			// into it
			cloneRepo(locFolder, assetFolder);
		}

		List<Map<String, Object>> output = GitAssetUtils.getAssetMetadata(locFolder, assetFolder, replacer, false);

		// add the files from repository and show it as if those files are there
		if (locFolder.length() == 0) {
			FileInputStream fis = null;
			// try to add all the repository
			try {
				File repoFile = new File(assetFolder + "/version/repoList.txt");
				Properties prop = new Properties();
				fis = new FileInputStream(repoFile);
				prop.load(fis);
				Enumeration<Object> dirs = prop.keys();

				while (dirs.hasMoreElements()) {
					String item = dirs.nextElement() + "";
					// path, name, last modified, type
					Map<String, Object> meta = new HashMap<String, Object>();

					meta.put("path", item + "/");
					meta.put("name", item);
					meta.put("type", "directory");
					meta.put("lastModified", GitAssetUtils.getDate(System.currentTimeMillis()));

					output.add(meta);
				}
			} catch (FileNotFoundException e) {
				classLogger.error("Failed to find repoList file while browsing asset folder {}", assetFolder, e);
			} catch (IOException e) {
				classLogger.error("Failed to load repoList properties while browsing asset folder {}", assetFolder, e);
			} finally {
				if (fis != null) {
					try {
						fis.close();
					} catch (IOException e) {
						classLogger.error("Failed to close repoList input stream while browsing asset folder {}",
								assetFolder, e);
					}
				}
			}
		}

		// let us not show any hidden folders that start with a "."
		Iterator<Map<String, Object>> dirIterator = output.iterator();
		while (dirIterator.hasNext()) {
			Map<String, Object> fileObj = dirIterator.next();
			String name = fileObj.get("name") + "";
			String type = fileObj.get("type") + "";
			if (name.startsWith(".") && type.equalsIgnoreCase("directory")) {
				// we want to remove this
				dirIterator.remove();
			}
		}

		return new NounMetadata(output, PixelDataType.CUSTOM_DATA_STRUCTURE, PixelOperationType.OPERATION);
	}

	/**
	 * Clones a repository that is listed for a folder but not there yet. The
	 * address comes from the list the folder keeps in {@code
	 * version/repoList.txt}, and nothing happens when the repository is not in it.
	 *
	 * @param repoName   the name of the repository in the list
	 * @param workingDir the folder that keeps the list
	 */
	private void cloneRepo(String repoName, String workingDir) {
		String repo = workingDir + "/version/repoList.txt";
		File repoFile = new File(repo);
		if (repoFile.exists() && repoFile.isFile()) {
			Properties prop = Utility.loadProperties(repo);
			String url = prop.getProperty(repoName);
			if (url != null) {
				insight.getCmdUtil().executeCommand("git clone -- " + CmdExecUtil.quoteArgument(url));
			}
		}
	}

}
