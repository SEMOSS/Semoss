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
package prerna.engine.impl.model.message;

import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.google.gson.annotations.SerializedName;

import prerna.cluster.util.ClusterUtil;
import prerna.engine.impl.model.RoomUtils;
import prerna.util.MimeTypeUtility;
import prerna.util.Utility;

public class MessageInputMedia {

	private static final Logger classLogger = LogManager.getLogger(MessageInputMedia.class);

	public enum MEDIA_INPUT_TYPE {
		FILE, URL
	}

	// this is a relative file location from the room
	@SerializedName(value = "fileLocation", alternate = { "file_location" })
	private String fileLocation;
	@SerializedName(value = "fileName", alternate = { "file_name" })
	private String fileName;
	private String base64Data;
	private String fileFormat;
	@SerializedName(value = "mimeType", alternate = { "mime_type" })
	private String mimeType;
	private String sourceUrl;
	private MEDIA_INPUT_TYPE mediaInputType;

	private transient String roomFolder;

	/** Factory method for file-based image */
	public static MessageInputMedia fromFile(String fileLocation, String roomId, String messageId, String roomFolder) {
		MessageInputMedia info = new MessageInputMedia();
		info.roomFolder = roomFolder; // /opt/semoshome/room-123123123/
		info.fileLocation = fileLocation;
		// the path must stay inside the room folder
		String fullFilePath = Utility.pathWithin(roomFolder, fileLocation, "media input path");
		info.fileName = extractFileName(fullFilePath);
		info.fileFormat = extractFormat(info.fileName);
		info.mimeType = guessMimeType(fullFilePath, info.fileFormat);
		info.base64Data = encodeFileToBase64(fullFilePath);
		info.mediaInputType = MEDIA_INPUT_TYPE.FILE;

		// Optionally, set imageUrl if you want to expose uploaded images as URLs
		ClusterUtil.pushRoom(roomId);
		return info;
	}

	/** Factory method for image URL (no file data is loaded) */
	public static MessageInputMedia fromUrl(String url) {
		MessageInputMedia info = new MessageInputMedia();
		info.sourceUrl = url;
		info.mediaInputType = MEDIA_INPUT_TYPE.URL;
		return info;
	}

	/**
	 * Factory method for media held in memory: nothing is written to a room folder
	 * or pushed to cloud storage, so the caller keeps no copy
	 */
	public static MessageInputMedia fromBase64(String fileName, String mimeType, String base64Data) {
		MessageInputMedia info = new MessageInputMedia();
		info.fileName = fileName;
		info.fileFormat = extractFormat(fileName);
		info.mimeType = mimeType;
		info.base64Data = base64Data;
		info.mediaInputType = MEDIA_INPUT_TYPE.FILE;
		return info;
	}

	public static MessageInputMedia fromUrlOrFile(String url, String roomId, String roomFolderPath) {
		if (url != null && RoomUtils.isBase64MediaDataUri(url) && roomId != null && roomFolderPath != null) {
			try {
				Path roomDir = Paths.get(roomFolderPath);
				String fileName = RoomUtils.writeBase64ImageDataUriToDir(url, roomDir);
				if (fileName != null) {
					return fromFile(fileName, roomId, null, roomFolderPath);
				}
				classLogger.warn("Failed to flush data URI media to room {}; falling back to URL storage", roomId);
			} catch (Exception e) {
				classLogger.warn("Error flushing data URI media to room {}; falling back to URL storage", roomId, e);
			}
		}
		return fromUrl(url);
	}

	// Setters and getters

	public void setRoomFolder(String roomFolder) {
		this.roomFolder = roomFolder;
	}

	public MEDIA_INPUT_TYPE getMediaInputType() {
		return mediaInputType;
	}

	public void setMediaInputType(MEDIA_INPUT_TYPE mediaInputType) {
		this.mediaInputType = mediaInputType;
	}

	public String getFileName() {
		return fileName;
	}

	public String getFileFormat() {
		return fileFormat;
	}

	public String getMimeType() {
		return mimeType;
	}

	/**
	 * Best-effort MIME type for this media: the recorded mimeType when present
	 * (file media detected via Tika at construction), otherwise the type a data URI
	 * declares, otherwise a name-based guess from the source URL's path. Returns
	 * null when the type cannot be determined - URL media has no recorded type and
	 * an extensionless URL cannot be classified.
	 */
	public String resolveMimeType() {
		if (mimeType != null && !mimeType.isBlank()) {
			return mimeType;
		}
		String url = sourceUrl == null ? null : sourceUrl.trim();
		if (url == null || url.isEmpty()) {
			return null;
		}
		if (url.regionMatches(true, 0, "data:", 0, 5)) {
			int end = url.length();
			int comma = url.indexOf(',');
			if (comma >= 0) {
				end = comma;
			}
			int semicolon = url.indexOf(';');
			if (semicolon >= 0 && semicolon < end) {
				end = semicolon;
			}
			String declared = end > 5 ? url.substring(5, end).trim() : "";
			return declared.isEmpty() ? null : declared;
		}
		int queryStart = url.indexOf('?');
		if (queryStart >= 0) {
			url = url.substring(0, queryStart);
		}
		int fragmentStart = url.indexOf('#');
		if (fragmentStart >= 0) {
			url = url.substring(0, fragmentStart);
		}
		String detected = MimeTypeUtility.detectMimeType(new ByteArrayInputStream(new byte[0]), url);
		return detected == null || MimeTypeUtility.DEFAULT_MIME_TYPE.equals(detected) ? null : detected;
	}

	public String getSourceUrl() {
		return sourceUrl;
	}

	public void setSourceUrl(String sourceUrl) {
		this.sourceUrl = sourceUrl;
	}

	public String getBase64Data() {
		// Lazy load if needed (e.g. restored from DB without base64)
		if (base64Data == null && roomFolder != null && fileName != null) {
			Path file = findRoomFile();
			if (file == null) {
				classLogger.warn("No file in the room folder for media " + Utility.cleanLogString(fileName));
			}
			base64Data = file == null ? "" : encodeFileToBase64(file.toString());
		}
		return base64Data;
	}

	/**
	 * Returns the file this media was read from in its room folder: the saved
	 * location, or for media whose location holds no file and whose bytes are not
	 * held in memory, the file of its name at the top of the room folder. Media
	 * held only in memory, such as media made with {@link #fromBase64}, has no
	 * location, so it is never matched to a file by name. The path is checked to
	 * stay inside the room folder.
	 *
	 * @return the absolute path of the file, or null when the media has no room
	 *         folder or no file there
	 */
	public Path findRoomFile() {
		if (roomFolder == null) {
			return null;
		}
		Path file = roomFile(fileLocation);
		if (file != null || base64Data != null) {
			return file;
		}
		return roomFile(fileName);
	}

	/**
	 * The file at a path inside the room folder, or null when there is none. The
	 * path is saved with the message, so it is never trusted to stay inside the
	 * room folder.
	 */
	private Path roomFile(String relativePath) {
		if (relativePath == null || relativePath.isBlank()) {
			return null;
		}
		try {
			return Utility.resolveContainedFile(roomFolder, relativePath.replaceFirst("^[/\\\\]+", ""));
		} catch (IOException | IllegalArgumentException e) {
			return null;
		}
	}

	public void setBase64Data(String base64Data) {
		this.base64Data = base64Data;
	}

	public void setFileLocation(String fileLocation) {
		this.fileLocation = fileLocation;
	}

	// Extraction & utilities

	public static String extractFolderPath(String path) {
		if (path == null) {
			return "";
		}
		File file = new File(path);
		String parent = file.getParent();
		return parent != null ? parent.replace("\\", "/") : "";
	}

	public static String extractFileName(String path) {
		if (path == null) {
			return "";
		}
		int idx = path.lastIndexOf('/');
		if (idx == -1) {
			idx = path.lastIndexOf('\\');
		}
		if (idx != -1 && idx + 1 < path.length()) {
			return path.substring(idx + 1);
		}
		return path;
	}

	public static String extractFormat(String fileName) {
		int idx = fileName.lastIndexOf('.');
		String extension = (idx != -1 && idx + 1 < fileName.length()) ? fileName.substring(idx + 1).toLowerCase()
				: "png";
		if ("jpg".equals(extension)) {
			extension = "jpeg";
		}
		return extension;
	}

	public static String guessMimeType(String localPath, String format) {
		return MimeTypeUtility.guessMimeType(localPath, format);
	}

	public static String encodeFileToBase64(String fullFilePath) {
		try {
			byte[] fileContent = Files.readAllBytes(Paths.get(fullFilePath));
			return Base64.getEncoder().encodeToString(fileContent);
		} catch (IOException e) {
			classLogger.error("Unable to get base64 encoding of " + fullFilePath, e);
			return "";
		}
	}

	// Used for OpenAI: "data:image/png;base64,...."
	public String getFullDataUrl() {
		return "data:" + getMimeType() + ";base64," + getBase64Data();
	}

	/**
	 * For passing to LLM or APIs: Returns only relevant fields based on type.
	 */
	public Map<String, Object> toMap() {
		Map<String, Object> m = new HashMap<>();
		m.put("mediaInputType", mediaInputType != null ? mediaInputType.name().toLowerCase() : null);
		if (mediaInputType == MEDIA_INPUT_TYPE.FILE) {
			m.put("fileLocation", fileLocation);
			m.put("fileName", fileName);
			m.put("fileFormat", fileFormat);
			m.put("mimeType", mimeType);
			m.put("base64Data", base64Data);
		} else if (mediaInputType == MEDIA_INPUT_TYPE.URL) {
			m.put("sourceUrl", sourceUrl);
		}
		return m;
	}
}
