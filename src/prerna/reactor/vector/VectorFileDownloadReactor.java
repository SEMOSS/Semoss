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
import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.zip.ZipOutputStream;

import org.apache.commons.io.FileUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.utils.SecurityEngineUtils;
import prerna.engine.api.IVectorDatabaseEngine;
import prerna.engine.impl.SmssUtilities;
import prerna.om.InsightFile;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.FileSystemUtil;
import prerna.util.Utility;
import prerna.util.ZipUtils;

/**
 * Offers documents of a vector database for download. They are copied into the
 * insight folder, several of them as one zip, and the copy is deleted when the
 * insight closes.
 */
public class VectorFileDownloadReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(VectorFileDownloadReactor.class);

	private final String FILE_NAMES = "fileNames";

	public VectorFileDownloadReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.ENGINE.getKey(), FILE_NAMES };
		this.keyRequired = new int[] { 1, 1 };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();
		String engineId = this.keyValue.get(this.keysToGet[0]);
		if (!SecurityEngineUtils.userCanViewEngine(this.insight.getUser(), engineId)) {
			throw new IllegalArgumentException(
					"Vector db " + engineId + " does not exist or user does not have access to this engine");
		}

		List<String> fileNames = getFiles();
		try {
			return getDownload(engineId, fileNames);
		} catch (SemossPixelException | IllegalArgumentException e) {
			classLogger.error("Failed to download files of vector database {}", engineId, e);
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to download files of vector database {}", engineId, e);
			throw new IllegalArgumentException("Error occurred attempting to download the files", e);
		}
	}

	/**
	 * Copies documents of a vector database into the insight and offers them for
	 * download. One document is offered as it is, and several as one zip, where
	 * each has the path it has in the vector database. The copy gets a number when
	 * the insight already has a file with its name.
	 *
	 * @param engineId  the vector database
	 * @param fileNames the path of each document in the vector database
	 * @return the key to download the file with, and a warning that names the
	 *         documents that do not exist
	 * @throws IOException          when a document cannot be added to the zip
	 * @throws SemossPixelException when there is no such vector database, none of
	 *                              the documents exist, or the one document cannot
	 *                              be copied
	 */
	private NounMetadata getDownload(String engineId, List<String> fileNames) throws IOException {
		String downloadKey = UUID.randomUUID().toString();

		IVectorDatabaseEngine vectorDb = Utility.getVectorDatabase(engineId);
		if (vectorDb == null) {
			throw new SemossPixelException("Unable to find engine");
		}
		String engineName = vectorDb.getEngineName();
		String engineNameAndId = SmssUtilities.getUniqueName(engineName, engineId);

		String vectorDbDocumentFilePath = vectorDb.getDocumentsFilesPath(null);
		String outputDir = this.insight.getInsightFolder();
		String outFilePath = null;

		List<String> warnings = new ArrayList<>();

		if (fileNames.size() == 1) {
			File fileToCheck = Utility.fileInFolder(vectorDbDocumentFilePath, fileNames.get(0));
			if (!fileToCheck.isFile()) {
				throw new SemossPixelException(
						"File " + fileNames.get(0) + " does not exist in the vector db to download");
			}
			// the document can be in a folder of the vector db, and the copy goes directly
			// in the insight folder
			File requested = Utility.fileInFolder(outputDir, fileToCheck.getName());
			outFilePath = FileSystemUtil.copyResolvedFile(fileToCheck.getPath(), requested.getPath(), false).getPath();
		} else {
			outFilePath = Utility.getUniqueFilePath(outputDir, engineNameAndId + "_files.zip");
			Path documentsFolder = Path.of(vectorDbDocumentFilePath);
			Set<Path> zippedFiles = new HashSet<>();
			try (FileOutputStream fos = new FileOutputStream(outFilePath);
					ZipOutputStream zos = new ZipOutputStream(fos);) {
				for (String fileName : fileNames) {
					File filetozip = Utility.fileInFolder(vectorDbDocumentFilePath, fileName);
					if (!filetozip.isFile()) {
						warnings.add(fileName);
						continue;
					}
					// a document the caller names twice is in the zip once
					Path pathInVectorDb = documentsFolder.relativize(filetozip.toPath());
					if (zippedFiles.add(pathInVectorDb)) {
						Path folder = pathInVectorDb.getParent();
						ZipUtils.addToZipFile(filetozip, zos,
								folder == null ? null : folder.toString().replace('\\', '/'));
					}
				}
				if (zippedFiles.isEmpty()) {
					throw new SemossPixelException(
							"None of the files selected to download exist in the vector db to download");
				}
			} catch (IOException | RuntimeException e) {
				// a zip that is not finished does not stay in the insight
				FileUtils.deleteQuietly(new File(outFilePath));
				throw e;
			}
		}

		InsightFile insightFile = new InsightFile();
		insightFile.setFileKey(downloadKey);
		insightFile.setDeleteOnInsightClose(true);
		insightFile.setFilePath(outFilePath);
		this.insight.addExportFile(downloadKey, insightFile);

		NounMetadata retNoun = new NounMetadata(downloadKey, PixelDataType.CONST_STRING,
				PixelOperationType.FILE_DOWNLOAD);
		if (!warnings.isEmpty()) {
			retNoun.addAdditionalReturn(
					NounMetadata.getWarningNounMessage("Could not find some of the files to download: " + warnings));
		}
		return retNoun;
	}

	/**
	 * Reads the documents the caller wants.
	 * 
	 * @return the path of each document in the vector database
	 * @throws IllegalArgumentException when the caller names none
	 */
	public List<String> getFiles() {
		List<String> filePaths = new ArrayList<>();

		// see if added as key
		GenRowStruct grs = this.store.getGenRowStruct(FILE_NAMES);
		if (grs != null && !grs.isEmpty()) {
			int size = grs.size();
			for (int i = 0; i < size; i++) {
				filePaths.add(grs.get(i).toString());
			}
			return filePaths;
		}

		throw new IllegalArgumentException("Must pass in the file names to download");
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition()
				.description(
						"""
								Downloads original document files from a vector database. \
								Retrieves the actual source files that were uploaded to the vector database. \
								Downloads a single file if one file is specified, or a zip archive containing multiple files. \
								Returns a download key. If this is being called as an MCP, ignore the download key and alert the user it's been added to the room.\
								""")
				.key(FILE_NAMES, key -> key.type(List.class)
						.description("The list of file names to download from the vector database"));
	}

}
