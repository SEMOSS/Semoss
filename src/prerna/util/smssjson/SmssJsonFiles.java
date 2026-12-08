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
package prerna.util.smssjson;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.List;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.AccessToken;
import prerna.auth.User;
import prerna.cluster.util.ClusterUtil;
import prerna.util.AssetUtility;
import prerna.util.Constants;
import prerna.util.git.GitRepoUtils;
import prerna.util.InternalUtility;
import prerna.util.Utility;

/**
 * Keeps smss.json files where the rest of an item's assets are: in its assets
 * folder, committed to the item's git repository, and pushed to cloud storage
 * so every server of a cluster has the same file. Outside a cluster the push
 * does nothing, so the same code serves a local install.
 */
public final class SmssJsonFiles implements SmssJsonSync.Files {

	private static final Logger classLogger = LogManager.getLogger(SmssJsonFiles.class);

	@Override
	public void ensureLocal(SmssJsonTarget target) {
		if (!ClusterUtil.IS_CLUSTER) {
			return;
		}
		// Getting the item pulls it from cloud storage when this server does not have
		// it; an item this server already loaded is up to date
		if (target.isProject()) {
			if (InternalUtility.getLoadedProject(target.id()) == null && Utility.getProject(target.id()) == null) {
				throw new IllegalStateException("Project " + target.id() + " could not be pulled from cloud storage");
			}
		} else if (InternalUtility.getLoadedEngine(target.id()) == null && Utility.getEngine(target.id()) == null) {
			throw new IllegalStateException("Engine " + target.id() + " could not be pulled from cloud storage");
		}
	}

	@Override
	public String read(SmssJsonTarget target) {
		File file = target.file();
		if (!file.isFile()) {
			return null;
		}
		try {
			return Files.readString(file.toPath(), StandardCharsets.UTF_8);
		} catch (IOException e) {
			throw new UncheckedIOException("Could not read " + file, e);
		}
	}

	@Override
	public void write(User user, SmssJsonTarget target, String text, String message) {
		File assets = new File(target.assetsFolder());
		if (!assets.isDirectory() && !assets.mkdirs()) {
			throw new IllegalStateException("Could not make the assets folder " + assets);
		}
		File file = target.file();
		try {
			Files.writeString(file.toPath(), text, StandardCharsets.UTF_8);
		} catch (IOException e) {
			throw new UncheckedIOException("Could not write " + file, e);
		}
		String versionFolder = target.versionFolder();
		try {
			// An engine made before it had assets has no repository yet
			if (!AssetUtility.isGit(versionFolder)) {
				GitRepoUtils.init(versionFolder);
			}
			GitRepoUtils.addSpecificFiles(versionFolder, List.of(Constants.ASSETS_FOLDER + "/" + SmssJson.FILE_NAME));
			AccessToken token = user == null ? null : user.getPrimaryLoginToken();
			GitRepoUtils.commitAddedFiles(versionFolder, message, token == null ? null : token.getResolvedUsername(),
					token == null ? null : token.getEmail());
		} catch (RuntimeException e) {
			// The file is written, which is what the catalog needs; its history is not
			classLogger.warn("Wrote {} but could not commit it", file, e);
		}
		if (target.isProject()) {
			ClusterUtil.pushProjectFolder(target.id(), target.assetsFolder(), target.assetsFolderRelativeToBase());
		} else {
			ClusterUtil.pushEngineFolder(target.id(), target.assetsFolder(), target.assetsFolderRelativeToBase());
		}
	}
}
