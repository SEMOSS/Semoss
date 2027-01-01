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
package prerna.reactor.vector;

import java.io.File;
import java.io.IOException;

import org.apache.commons.io.FileUtils;
import org.apache.commons.io.FilenameUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.utils.SecurityEngineUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.cluster.util.CopyFilesToEngineRunner;
import prerna.engine.api.IVectorDatabaseEngine;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.UploadInputUtility;
import prerna.util.Utility;

/**
 * Saves a file in the documents folder of a vector database, as the document
 * its entries come from. The file is found there by the name of the source,
 * which is the name of the file unless the caller sends another one.
 */
public class VectorAttachFileToSourceReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(VectorAttachFileToSourceReactor.class);

	public VectorAttachFileToSourceReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.ENGINE.getKey(), ReactorKeysEnum.FILE_PATH.getKey(),
				ReactorKeysEnum.SPACE.getKey(), ReactorKeysEnum.SOURCE.getKey() };
		this.keyRequired = new int[] { 1, 1, 0, 0 };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();
		String engineId = this.keyValue.get(ReactorKeysEnum.ENGINE.getKey());
		if (!SecurityEngineUtils.userCanEditEngine(this.insight.getUser(), engineId)) {
			throw new IllegalArgumentException(
					"Vector db " + engineId + " does not exist or user does not have access to this engine");
		}

		IVectorDatabaseEngine vectorDatabase = Utility.getVectorDatabase(engineId);
		if (vectorDatabase == null) {
			throw new SemossPixelException("Unable to find engine");
		}
		String vectorDbDocumentFilePath = vectorDatabase.getDocumentsFilesPath(null);
		String fileLocation = UploadInputUtility.getFilePath(this.store, this.insight);
		// if the user is attaching this
		// they can determine the source name
		// or it will default to the name of the file uploaded
		String fileName = this.keyValue.get(ReactorKeysEnum.SOURCE.getKey());
		if (fileName == null || (fileName = fileName.trim()).isEmpty()) {
			fileName = FilenameUtils.getName(fileLocation);
		}

		File source = new File(fileLocation);
		File dest = Utility.fileInFolder(vectorDbDocumentFilePath, fileName);
		try {
			FileUtils.copyFile(source, dest);
		} catch (IOException e) {
			classLogger.error("Could not copy {} to {}", source, dest, e);
			throw new IllegalArgumentException("Unable to copy file '"
					+ this.keyValue.get(ReactorKeysEnum.FILE_PATH.getKey()) + "' into the vector database", e);
		}
		if (ClusterUtil.IS_CLUSTER) {
			// the other servers get the document through the storage of the engine
			Thread.ofVirtual().start(new CopyFilesToEngineRunner(engineId, vectorDatabase.getCatalogType(),
					new String[] { dest.getAbsolutePath() }));
		}
		return new NounMetadata(true, PixelDataType.BOOLEAN);
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description("Attach a file as being the source for a vector database entry")
				.key(ReactorKeysEnum.ENGINE, "This is a required value for the vector database")
				.key(ReactorKeysEnum.FILE_PATH, "This is a required value containing the relative file path of a file")
				.key(ReactorKeysEnum.SPACE,
						"This is an optional field to determine the space in which the relative file path exists (user project space, current insight space, project id space).")
				.key(ReactorKeysEnum.SOURCE,
						"This is an optional field to make sure the file is attached to the right source. The default will be to assume the uploaded file has the exact name as the source file name.");
	}
}