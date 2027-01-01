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
import java.io.FileInputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.zip.ZipException;

import org.apache.commons.io.FileUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.tika.Tika;
import org.apache.tika.metadata.Metadata;

import prerna.auth.utils.SecurityEngineUtils;
import prerna.engine.api.IVectorDatabaseEngine;
import prerna.engine.impl.vector.FileEmbeddingStatus;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.reactor.vector.VectorDatabaseParamOptionsEnum.CreateEmbeddingsParamOptions;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.AssetUtility;
import prerna.util.Constants;
import prerna.util.Utility;
import prerna.util.ZipUtils;

/**
 * Embeds text that is already split into chunks and adds it to a vector
 * database. The chunks come from CSV files in the format
 * {@code VectorDatabaseCSVTable} reads, or from the CSV files in a zip. Returns
 * the status of each file, with a warning that names the files that are
 * neither.
 */
public class CreateEmbeddingsFromVectorCSVFileReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(CreateEmbeddingsFromVectorCSVFileReactor.class);

	private final String PATH_TO_UNZIP_FILES = "zipFileExtractFolder";
	private final String FILE_PATHS_KEY = "filePaths";

	public CreateEmbeddingsFromVectorCSVFileReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.ENGINE.getKey(), FILE_PATHS_KEY, ReactorKeysEnum.SPACE.getKey(),
				ReactorKeysEnum.PARAM_VALUES_MAP.getKey() };
		this.keyRequired = new int[] { 1, 1, 0, 0 };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();
		String engineId = this.keyValue.get(this.keysToGet[0]);
		if (!SecurityEngineUtils.userCanEditEngine(this.insight.getUser(), engineId)) {
			throw new IllegalArgumentException(
					"Vector db " + engineId + " does not exist or user does not have access to this engine");
		}

		IVectorDatabaseEngine vectorDatabase = Utility.getVectorDatabase(engineId);
		if (vectorDatabase == null) {
			throw new SemossPixelException("Unable to find engine");
		}

		Map<String, Object> paramMap = getMap();
		if (paramMap == null) {
			paramMap = new HashMap<String, Object>();
		}

		// check user has access to any embedding models as well
		// this actually throws an error
		// but will wrap in if statement just in case
		if (!vectorDatabase.userCanAccessEmbeddingModels(this.insight.getUser())) {
			throw new IllegalArgumentException("User does not have access to all the vector database dependent models");
		}

		// send the insight so it can be used with IModelEngine call
		paramMap.put(Constants.INSIGHT, this.insight);

		String rootFolder = getRootFolder();
		// this is coming from an insight so i assume its just the file names
		List<String> validFiles = new ArrayList<>();
		List<String> invalidFiles = new ArrayList<>();
		List<FileEmbeddingStatus> fileStatusList;
		// the folders this call extracts zips to, which go away with it
		List<Path> extractedFolders = new ArrayList<>();
		try {
			getFiles(rootFolder, validFiles, invalidFiles, extractedFolders);
			if (validFiles.isEmpty()) {
				throw new IllegalArgumentException(
						"Please provide valid input files using \"filePaths\". This method assumes a valid csv file format");
			}

			fileStatusList = vectorDatabase.addEmbeddings(validFiles, insight, paramMap);
		} catch (Exception e) {
			classLogger.error("Error creating embeddings from vector CSV files for engine {}", engineId, e);
			// the text of a file error holds a path of the server, so it is only logged
			String reason = e instanceof IOException && !(e instanceof ZipException) ? "Unable to read the files"
					: e.getMessage();
			throw new IllegalArgumentException("The following exception occured: " + reason, e);
		} finally {
			for (Path extractedFolder : extractedFolders) {
				try {
					FileUtils.forceDelete(extractedFolder.toFile());
				} catch (IOException e) {
					classLogger.error("Error deleting temporary extraction directory {}", extractedFolder, e);
				}
			}
		}

		NounMetadata noun = new NounMetadata(fileStatusList, PixelDataType.CUSTOM_DATA_STRUCTURE,
				PixelOperationType.OPERATION);
		if (!invalidFiles.isEmpty()) {
			noun.addAdditionalReturn(
					NounMetadata.getWarningNounMessage("Unable to upload " + String.join(", ", invalidFiles)));
		}
		return noun;
	}

	/**
	 * Reads the parameters for the vector database, by their key or as the first
	 * map in the call.
	 * 
	 * @return the map the caller sent, or null when there is none
	 */
	private Map<String, Object> getMap() {
		GenRowStruct mapGrs = this.store.getGenRowStruct(ReactorKeysEnum.PARAM_VALUES_MAP.getKey());
		if (mapGrs != null && !mapGrs.isEmpty()) {
			List<NounMetadata> mapInputs = mapGrs.getNounsOfType(PixelDataType.MAP);
			if (mapInputs != null && !mapInputs.isEmpty()) {
				return (Map<String, Object>) mapInputs.get(0).getValue();
			}
		}
		List<NounMetadata> mapInputs = this.curRow.getNounsOfType(PixelDataType.MAP);
		if (mapInputs != null && !mapInputs.isEmpty()) {
			return (Map<String, Object>) mapInputs.get(0).getValue();
		}

		return null;
	}

	/**
	 * Finds the CSV files that the caller names. A zip is extracted, and the CSV
	 * files in it are used.
	 *
	 * @param rootFolder       the folder that every file has to be in
	 * @param validFiles       gets the full path of each CSV file
	 * @param invalidFiles     gets the path, as the caller wrote it, of each file
	 *                         that is neither. One in a zip has the path of the zip
	 *                         before its own
	 * @param extractedFolders gets the folder each zip is extracted to
	 * @throws IOException              when a zip cannot be extracted
	 * @throws IllegalArgumentException when a file does not exist in the folder
	 */
	private void getFiles(String rootFolder, List<String> validFiles, List<String> invalidFiles,
			List<Path> extractedFolders) throws IOException {
		GenRowStruct grs = this.store.getGenRowStruct(this.keysToGet[1]);
		if (grs != null && !grs.isEmpty()) {
			int size = grs.size();
			for (int i = 0; i < size; i++) {
				String relativePath = grs.get(i).toString().replace('\\', '/').replaceFirst("^/+", "");
				AssetUtility.checkReadPath(relativePath);
				// the file must be inside the insight or project space
				String filePath;
				try {
					filePath = Utility.resolveContainedFile(rootFolder, relativePath).toString();
				} catch (IOException e) {
					throw new IllegalArgumentException("File path for " + relativePath + " does not exist.");
				}
				if (isZipFile(filePath)) {
					// each zip gets its own folder so zips with the
					// same file names never overwrite each other
					Path zipDir = Files.createTempDirectory(Path.of(rootFolder), PATH_TO_UNZIP_FILES + "-");
					extractedFolders.add(zipDir);
					for (String extracted : ZipUtils.unzipNested(filePath, zipDir.toString())) {
						if (isSupportedFileType(extracted)) {
							validFiles.add(extracted);
						} else {
							Path pathInZip = zipDir.toAbsolutePath().normalize().relativize(Path.of(extracted));
							invalidFiles.add("/" + relativePath + "/" + pathInZip.toString().replace('\\', '/'));
						}
					}
				} else if (isSupportedFileType(filePath)) {
					validFiles.add(filePath);
				} else {
					invalidFiles.add("/" + relativePath);
				}
			}
		}
	}

	/**
	 * Finds the folder the files are in, which is the one of the insight unless the
	 * caller names a space.
	 *
	 * @return the full path of the folder
	 * @throws IllegalArgumentException when the user may not use the space
	 */
	private String getRootFolder() {
		String space = null;
		GenRowStruct spaceGrs = store.getGenRowStruct(ReactorKeysEnum.SPACE.getKey());
		if (spaceGrs != null && !spaceGrs.isEmpty()) {
			space = spaceGrs.get(0).toString();
		}

		return AssetUtility.getRootFolderPath(this.insight, space, false);
	}

	/**
	 * Checks whether a file is a CSV file, by its extension.
	 *
	 * @param filePath the path of the file
	 * @return whether it ends in {@code .csv}, in any case
	 */
	private boolean isSupportedFileType(String filePath) {
		// Find the last index of '.'
		int dotIndex = filePath.lastIndexOf('.');
		if (dotIndex > 0 && dotIndex < filePath.length() - 1) {
			String extension = filePath.substring(dotIndex + 1).toLowerCase(Locale.ROOT);
			return extension.equals("csv");
		}

		return false;
	}

	/**
	 * Checks whether a file is a zip, by its extension, or by its content when it
	 * has none.
	 *
	 * @param filePath the full path of the file
	 * @return whether it is a zip; a file that cannot be read is not
	 */
	private boolean isZipFile(String filePath) {
		// Find the last index of '.'
		int dotIndex = filePath.lastIndexOf('.');

		if (dotIndex > 0 && dotIndex < filePath.length() - 1) {
			// Extract the extension and convert it to lower case
			String extension = filePath.substring(dotIndex + 1).toLowerCase(Locale.ROOT);

			return extension.equals("zip");
		} else {
			// do a mime type check
			Tika tika = new Tika();
			File file = new File(Utility.normalizePath(filePath));
			try (FileInputStream inputstream = new FileInputStream(file)) {
				String mimeType = tika.detect(inputstream, new Metadata());

				if (mimeType != null) {
					if (mimeType.equalsIgnoreCase("application/zip")) {
						return true;
					}
				}

				return false;
			} catch (IOException e) {
				classLogger.error("Failed to detect the file type of {}", Utility.cleanLogString(filePath), e);
				return false;
			}
		}
	}

	/**
	 * The param options each vector database type accepts, listed in the
	 * paramValues description.
	 *
	 * @return the text, with a line for each type and each of its options
	 */
	private static String paramValuesDescription() {
		StringBuilder finalDescription = new StringBuilder("Param Options depend on the engine implementation");

		for (CreateEmbeddingsParamOptions entry : CreateEmbeddingsParamOptions.values()) {
			finalDescription.append("\n").append("\t\t\t\t\t").append(entry.getVectorDbType().getVectorDatabaseName())
					.append(":");

			for (String paramKey : entry.getParamOptionsKeys()) {
				finalDescription.append("\n").append("\t\t\t\t\t\t").append(paramKey).append("\t").append("-")
						.append("\t").append("(").append(entry.getRequirementStatus(paramKey)).append(")").append(" ")
						.append(VectorDatabaseParamOptionsEnum.getDescriptionFromKey(paramKey));
			}
		}
		return finalDescription.toString();
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition()
				.description(
						"""
								Creates embeddings from VectorCSVFile-formatted csv files and adds them to a vector database. \
								Accepts csv files directly or zip archives containing csv files. \
								Expected csv headers are: Source, Modality, Divider, Part, Tokens, Content. \
								Header names should match exactly as shown (case-sensitive). \
								Standard CSV quoting is supported, but quotes are optional unless a value contains commas, newlines, or quotes. \
								`Tokens` should be numeric, and `Modality` is typically `text` but can be `image`, `audio`, `video`, etc. \
								Relative file paths are resolved from the current insight/room space by default, \
								or from another space when the optional `space` parameter is provided.\
								""")
				.key(ReactorKeysEnum.ENGINE, "The vector database engine ID to add embeddings into.")
				.key(FILE_PATHS_KEY, """
						The list of csv file paths (or zip files containing csv files) to process. \
						Each csv should include headers: Source, Modality, Divider, Part, Tokens, Content. \
						Use these header names exactly (case-sensitive). \
						CSV field quotes are optional unless needed for commas/newlines/quotes. \
						Paths are resolved relative to the selected `space` \
						(or current insight when `space` is omitted).\
						""").key(ReactorKeysEnum.SPACE, """
						Optional space used to resolve relative file paths. \
						When omitted, files are resolved from the current insight/room space. \
						Pass a project/app UUID to resolve from that app/project folder, or pass `user` for user space.\
						""").key(ReactorKeysEnum.PARAM_VALUES_MAP, paramValuesDescription());
	}
}
