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

import java.util.ArrayList;
import java.util.List;

import org.apache.commons.io.FilenameUtils;

import prerna.ds.r.RSyntaxHelper;
import prerna.reactor.frame.r.AbstractRFrameReactor;
import prerna.reactor.frame.r.util.AbstractRJavaTranslator;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.AssetUtility;
import prerna.util.Constants;
import prerna.util.Utility;

/**
 * Runs an R file of a space in the environment of the insight's R session.
 * While it runs, the file can use ROOT for the insight's folder, APP_ROOT for
 * the project's folder when the insight is saved and USER_ROOT for the user's
 * own folder. With smart sync on, changes to the insight's frame are picked up
 * afterwards.
 */
public class RSourceReactor extends AbstractRFrameReactor {

	public RSourceReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.FILE_PATH.getKey(), ReactorKeysEnum.SPACE.getKey() };
	}

	@Override
	public NounMetadata execute() {
		this.organizeKeys();
		if (Boolean.parseBoolean(Utility.getDIHelperProperty(Constants.DISABLE_TERMINAL))) {
			throw new IllegalArgumentException("Terminal and user code execution has been disabled.");
		}

		// check if script sourcing terminal is disabled
		if (Boolean.parseBoolean(Utility.getDIHelperProperty(Constants.DISABLE_SCRIPT_SOURCE))) {
			throw new IllegalArgumentException("Script Sourcing has been disabled.");
		}

		AbstractRJavaTranslator rJavaTranslator = this.insight
				.getRJavaTranslator(this.getLogger(this.getClass().getName()));
		rJavaTranslator.startR();

		String space = this.keyValue.get(this.keysToGet[1]);
		String assetFolder = AssetUtility.getRootFolderPath(this.insight, space, false);

		String path = Utility.fileInFolder(assetFolder, this.keyValue.get(this.keysToGet[0])).getPath().replace('\\',
				'/');

		// strict script source, we will check if its .r/.R or .py/.Py
		String strict_script_source = Utility.getDIHelperProperty(Constants.STRICT_SCRIPT_SOURCE);
		if (Boolean.parseBoolean(strict_script_source)) {
			String extension = FilenameUtils.getExtension(path);
			if (!extension.equalsIgnoreCase("r")) {
				throw new IllegalArgumentException(
						"Only user code with extensions .R or .r may be sourced by this reactor");
			}
		}

		// if we have a chroot, mount the project for that user.
		if (Boolean.parseBoolean(Utility.getDIHelperProperty(Constants.CHROOT_ENABLE))) {
			// get the app_root folder for the project
			this.insight.getUser().getSandbox().grantFolder(assetFolder);
		}

		// in case your script is using other files
		// we must load in the ROOT, APP_ROOT, and USER_ROOT
		String removePathVariables = "";
		String insightRootAssignment = "";
		String appRootAssignment = "";
		String userRootAssignment = "";

		String insightRootPath = null;
		String appRootPath = null;
		String userRootPath = null;

		insightRootPath = this.insight.getInsightFolder().replace('\\', '/');
		insightRootAssignment = "ROOT <- " + RSyntaxHelper.quote(insightRootPath) + ";";
		removePathVariables = "ROOT";

		if (this.insight.isSavedInsight()) {
			appRootPath = this.insight.getAppFolder();
			appRootPath = appRootPath.replace('\\', '/');
			appRootAssignment = "APP_ROOT <- " + RSyntaxHelper.quote(appRootPath) + ";";
			removePathVariables += ", APP_ROOT";
		}
		try {
			userRootPath = AssetUtility.getRootFolderPath(this.insight, AssetUtility.USER_SPACE_KEY, false);
			userRootPath = userRootPath.replace('\\', '/');
			userRootAssignment = "USER_ROOT <- " + RSyntaxHelper.quote(userRootPath) + ";";
			removePathVariables += ", USER_ROOT";
		} catch (Exception ignore) {
			// without a folder of their own the user's script gets no USER_ROOT
		}

		String rScript = "with(" + rJavaTranslator.env + ", {" + insightRootAssignment + appRootAssignment
				+ userRootAssignment + "});";
		rJavaTranslator.executeEmptyRDirect(rScript);
		rScript = "source(" + RSyntaxHelper.quote(path) + ", " + rJavaTranslator.env + ");";
		rJavaTranslator.executeEmptyRDirect(rScript);
		rScript = "with(" + rJavaTranslator.env + ", { rm(" + removePathVariables + ") });";
		rJavaTranslator.executeEmptyRDirect(rScript);

		List<NounMetadata> outputs = new ArrayList<>(1);
		outputs.add(new NounMetadata(true, PixelDataType.BOOLEAN));

		NounMetadata smartSyncVar = insight.getVarStore().get("SMART_SYNC");
		boolean smartSync = Boolean.parseBoolean(
				smartSyncVar != null ? smartSyncVar.getValue().toString() : Utility.getDIHelperProperty("SMART_SYNC"));
		if (smartSync) {
			if (smartSync(rJavaTranslator)) {
				outputs.add(new NounMetadata(this.insight.getCurrentFrame(), PixelDataType.FRAME,
						PixelOperationType.FRAME_HEADERS_CHANGE));
			}
		}

		return new NounMetadata(outputs, PixelDataType.CODE, PixelOperationType.CODE_EXECUTION);
	}
}
