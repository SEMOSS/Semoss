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
package prerna.util.unoserver;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import org.apache.commons.io.FileUtils;
import org.apache.commons.io.FilenameUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.util.FileSystemUtil;
import prerna.util.Utility;

/**
 * Converts .doc, .ppt, .xls and .rtf files to the Office Open XML formats
 * docling reads (.docx, .pptx and .xlsx) through UnoServer: an attachment into
 * a file beside it in the room folder, and a file the agent ReadFile tool reads
 * into a short-lived copy. Only Java calls UnoServer, so its address never
 * reaches Python. Conversions are cached by the file's bytes, so a file read
 * again is converted once.
 */
public final class UnoserverOfficeConverter {

	private static final Logger classLogger = LogManager.getLogger(UnoserverOfficeConverter.class);

	// The format each .doc, .ppt, .xls and .rtf file is converted to
	private static final Map<String, String> TARGET_BY_SOURCE = Map.of("doc", "docx", "ppt", "pptx", "xls", "xlsx",
			"rtf", "docx");
	// The source format each MIME type names
	private static final Map<String, String> SOURCE_BY_MIME_TYPE = Map.of("application/msword", "doc",
			"application/vnd.ms-powerpoint", "ppt", "application/vnd.ms-excel", "xls", "application/rtf", "rtf",
			"text/rtf", "rtf");
	// The MIME type of each converted file
	private static final Map<String, String> MIME_TYPE_BY_TARGET = Map.of("docx",
			"application/vnd.openxmlformats-officedocument.wordprocessingml.document", "pptx",
			"application/vnd.openxmlformats-officedocument.presentationml.presentation", "xlsx",
			"application/vnd.openxmlformats-officedocument.spreadsheetml.sheet");
	// MIME types that name no format, so the file name decides; Tika gives the
	// second one to an Office file it cannot tell apart
	private static final Set<String> GENERIC_MIME_TYPES = Set.of("application/octet-stream",
			"application/x-tika-msoffice");
	private static final int MAX_CACHED_FILES = 32;
	private static final long MAX_CACHED_BYTES = 64L * 1024 * 1024;

	// Converted files by source format and the SHA-256 of the source bytes, least
	// recently used first
	private static final LinkedHashMap<String, byte[]> CONVERTED = new LinkedHashMap<>(16, 0.75f, true);
	private static long convertedBytes = 0;

	private UnoserverOfficeConverter() {
	}

	/**
	 * Returns whether UnoServer is set up, which is when .doc, .ppt, .xls and .rtf
	 * files are converted.
	 *
	 * @return true when RDF_Map.prop or the environment sets {@code UNOSERVER}
	 */
	public static boolean isSetUp() {
		return Unoserver.findConfiguredUrl() != null;
	}

	/**
	 * Returns the format of a file this class converts: from its MIME type, or from
	 * its file name when the MIME type names no format.
	 *
	 * @param mimeType the file's MIME type, which may be null
	 * @param fileName the file's name, which may be null
	 * @return doc, ppt, xls or rtf, or null when the file is none of them
	 */
	public static String findSourceFormat(String mimeType, String fileName) {
		String mime = mimeType == null ? "" : mimeType.split(";", 2)[0].trim().toLowerCase(Locale.ROOT);
		if (!mime.isEmpty() && !GENERIC_MIME_TYPES.contains(mime)) {
			return SOURCE_BY_MIME_TYPE.get(mime);
		}
		String extension = FilenameUtils.getExtension(fileName == null ? "" : fileName).toLowerCase(Locale.ROOT);
		return TARGET_BY_SOURCE.containsKey(extension) ? extension : null;
	}

	/**
	 * Returns the format a source format is converted to.
	 *
	 * @param sourceFormat doc, ppt, xls or rtf
	 * @return docx, pptx or xlsx, or null for any other format
	 */
	public static String getTargetFormat(String sourceFormat) {
		return TARGET_BY_SOURCE.get(sourceFormat);
	}

	/**
	 * Returns the MIME type of a converted format.
	 *
	 * @param targetFormat docx, pptx or xlsx
	 * @return its Office Open XML MIME type, or null for any other format
	 */
	public static String getTargetMimeType(String targetFormat) {
		return MIME_TYPE_BY_TARGET.get(targetFormat);
	}

	/**
	 * Converts a .doc, .ppt, .xls or .rtf file in a room folder into a .docx, .pptx
	 * or .xlsx beside it with the same name, such as report.doc into report.docx,
	 * when UnoServer is set up. The original stays where it is. When the name is
	 * taken, the converted file gets the next copy number, such as report (2).docx.
	 *
	 * @param roomFolder   the room folder
	 * @param relativePath the file's path relative to the room folder
	 * @return the converted file's path relative to the room folder, or
	 *         relativePath when the file is not one of these formats, UnoServer is
	 *         not set up, or the conversion fails
	 */
	public static String convertRoomFile(String roomFolder, String relativePath) {
		if (roomFolder == null || relativePath == null || !isSetUp()) {
			return relativePath;
		}
		Path source;
		Path root;
		try {
			root = Path.of(roomFolder).toAbsolutePath().normalize().toRealPath();
			source = Utility.resolveContainedFile(roomFolder, relativePath.replaceFirst("^[/\\\\]+", ""));
		} catch (IOException | IllegalArgumentException e) {
			return relativePath;
		}
		String fileName = source.getFileName().toString();
		String sourceFormat = findSourceFormat(null, fileName);
		if (sourceFormat == null) {
			return relativePath;
		}
		String targetFormat = getTargetFormat(sourceFormat);
		Path converted = null;
		try {
			converted = Files.createTempFile("unoserver-", "." + targetFormat);
			Files.write(converted, convert(Files.readAllBytes(source), sourceFormat));
			// copies beside the original, under the next copy number when the name is taken
			File written = FileSystemUtil.copyResolvedFile(converted.toString(),
					source.resolveSibling(FilenameUtils.getBaseName(fileName) + "." + targetFormat).toString(), false);
			return root.relativize(written.toPath().toAbsolutePath().normalize()).toString().replace('\\', '/');
		} catch (IOException | RuntimeException e) {
			classLogger.warn("Keeping {} as it is: {}", Utility.cleanLogString(fileName), e.getMessage());
			return relativePath;
		} finally {
			if (converted != null) {
				FileUtils.deleteQuietly(converted.toFile());
			}
		}
	}

	/**
	 * Converts a .doc, .ppt, .xls or .rtf file, or returns the cached conversion of
	 * the same bytes.
	 *
	 * @param content      the file's bytes
	 * @param sourceFormat doc, ppt, xls or rtf
	 * @return the converted file's bytes
	 * @throws IllegalArgumentException when the format is not one this class
	 *                                  converts
	 * @throws IllegalStateException    when UnoServer is not set up or the
	 *                                  conversion fails; the message does not name
	 *                                  UnoServer's address
	 */
	public static byte[] convert(byte[] content, String sourceFormat) {
		String targetFormat = getTargetFormat(sourceFormat);
		if (targetFormat == null) {
			throw new IllegalArgumentException("Not a .doc, .ppt, .xls or .rtf file: " + sourceFormat);
		}
		String key = sourceFormat + ":" + sha256Hex(content);
		synchronized (CONVERTED) {
			byte[] cached = CONVERTED.get(key);
			if (cached != null) {
				return cached;
			}
		}
		byte[] converted;
		try {
			converted = new Unoserver().convert(content, "attachment." + sourceFormat, targetFormat);
		} catch (RuntimeException e) {
			// The details, which can include UnoServer's address, stay in the log
			classLogger.warn("UnoServer could not convert a .{} file to .{}", sourceFormat, targetFormat, e);
			throw new IllegalStateException(
					"UnoServer could not convert the ." + sourceFormat + " file to ." + targetFormat + ".", e);
		}
		if (converted == null || converted.length == 0) {
			throw new IllegalStateException("UnoServer returned no ." + targetFormat + " file.");
		}
		cache(key, converted);
		return converted;
	}

	/**
	 * Keeps a conversion, dropping the least recently used ones past 32 files or 64
	 * MB. A conversion larger than the whole cache is not kept.
	 */
	private static void cache(String key, byte[] converted) {
		if (converted.length > MAX_CACHED_BYTES) {
			return;
		}
		synchronized (CONVERTED) {
			byte[] replaced = CONVERTED.put(key, converted);
			if (replaced != null) {
				convertedBytes -= replaced.length;
			}
			convertedBytes += converted.length;
			Iterator<Map.Entry<String, byte[]>> oldest = CONVERTED.entrySet().iterator();
			while (CONVERTED.size() > MAX_CACHED_FILES || convertedBytes > MAX_CACHED_BYTES) {
				convertedBytes -= oldest.next().getValue().length;
				oldest.remove();
			}
		}
	}

	private static String sha256Hex(byte[] content) {
		try {
			return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(content));
		} catch (NoSuchAlgorithmException e) {
			throw new IllegalStateException("SHA-256 is not available", e);
		}
	}
}
