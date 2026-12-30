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
package prerna.engine.impl.storage;

import java.io.IOException;
import java.util.List;

/**
 * Says that a download from storage left out files that storage holds, and
 * which ones. The files that could be downloaded are in the local folder.
 */
public class IncompleteDownloadException extends IOException {

	private static final long serialVersionUID = 1L;

	// a storage outage can fail every file of a folder, so the message names the
	// first ones and counts the rest
	private static final int FILES_NAMED_IN_MESSAGE = 10;

	private final List<String> failedFiles;

	/**
	 * Builds the exception for one download.
	 *
	 * @param storagePath  the storage path that was downloaded
	 * @param failedFiles  the files that could not be downloaded, relative to that
	 *                     path
	 * @param firstFailure why the first of them failed
	 */
	public IncompleteDownloadException(String storagePath, List<String> failedFiles, Exception firstFailure) {
		super(describe(storagePath, failedFiles), firstFailure);
		this.failedFiles = List.copyOf(failedFiles);
	}

	/**
	 * Returns the files that could not be downloaded.
	 *
	 * @return their paths, relative to the storage path that was downloaded
	 */
	public List<String> getFailedFiles() {
		return this.failedFiles;
	}

	private static String describe(String storagePath, List<String> failedFiles) {
		int named = Math.min(failedFiles.size(), FILES_NAMED_IN_MESSAGE);
		String message = "Could not download " + failedFiles.size() + " of the files in " + storagePath + ": "
				+ String.join(", ", failedFiles.subList(0, named));
		int left = failedFiles.size() - named;
		return left > 0 ? message + " and " + left + " more" : message;
	}

}
