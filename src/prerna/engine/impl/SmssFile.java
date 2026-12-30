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
package prerna.engine.impl;

import java.io.IOException;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Arrays;
import java.util.function.Consumer;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.query.parsers.PropertiesTextEditor;
import prerna.query.parsers.PropertiesTextParser;

/**
 * Reads and changes the smss file of an engine or project. Everything that
 * changes an existing smss file goes through here:
 *
 * <pre>
 * SmssFile.update(smssPath, Constants.OWL, "Sales.owl");
 * SmssFile.update(smssPath, smss -&gt; {
 * 	smss.set(Constants.OWL, "Sales.owl");
 * 	smss.remove(Constants.RELOAD_INSIGHTS);
 * });
 * </pre>
 *
 * <p>
 * The file is written as {@link #CHARSET} and read the way an engine reads it,
 * with {@link PropertiesTextParser#decode(byte[])}, so the lines a change does
 * not touch keep their exact text. It is replaced whole: it always holds either
 * all of the old text or all of the new, and a write that fails leaves it as it
 * was.
 *
 * <p>
 * A change reads the file and then writes it, so two at the same time could
 * lose one. A caller that changes an engine or project others can use holds its
 * lock ({@link prerna.util.EngineSyncUtility#getEngineLock(String)} or
 * {@link prerna.util.ProjectSyncUtility#getProjectLock(String)}) around the
 * call.
 *
 * <p>
 * It changes any smss it is given and checks no user, so project reactor code
 * cannot use it (see {@link prerna.util.SemossClassLoader}).
 */
public final class SmssFile {

	private static final Logger classLogger = LogManager.getLogger(SmssFile.class);

	/**
	 * The encoding an smss file is written in, so it can hold text in any language
	 * as it was typed. Read a file with {@link #read(Path)} and not with this, as
	 * one that was saved in another encoding can be read too.
	 */
	public static final Charset CHARSET = StandardCharsets.UTF_8;

	private SmssFile() {

	}

	/**
	 * Reads the text of an smss file.
	 *
	 * @param smssFile the smss file
	 * @return its text
	 * @throws IOException when the file cannot be read
	 */
	public static String read(Path smssFile) throws IOException {
		return PropertiesTextParser.decode(Files.readAllBytes(smssFile));
	}

	/**
	 * Gives one key in an smss file a new value and leaves every other line as it
	 * is. A key the file does not hold is added at the end.
	 *
	 * @param smssFile the smss file, which must exist
	 * @param key      the key
	 * @param value    the new value as plain text, or null for an empty one
	 * @return false when the file already said so and was left alone
	 * @throws IOException when the file cannot be read or replaced
	 */
	public static boolean update(Path smssFile, String key, Object value) throws IOException {
		return update(smssFile, smss -> smss.set(key, value));
	}

	/**
	 * Changes some of the values in an smss file and leaves every other line as it
	 * is.
	 *
	 * @param smssFile the smss file, which must exist
	 * @param change   makes the changes
	 * @return false when the file already said all of it and was left alone
	 * @throws IOException when the file cannot be read or replaced
	 */
	public static boolean update(Path smssFile, Consumer<PropertiesTextEditor> change) throws IOException {
		PropertiesTextEditor smss = new PropertiesTextEditor(read(smssFile));
		change.accept(smss);
		return write(smssFile, smss.text());
	}

	/**
	 * Replaces the whole text of an smss file, such as with the text saved in the
	 * smss editor.
	 *
	 * @param smssFile the smss file, which must exist
	 * @param text     the new text, a valid properties text
	 * @return false when the file already holds this text and was left alone
	 * @throws IOException when the file cannot be read or replaced
	 */
	public static boolean write(Path smssFile, String text) throws IOException {
		// The texts are compared and not the bytes, so a file in another encoding that
		// already says this is left alone too
		if (text.equals(read(smssFile))) {
			return false;
		}
		return write(smssFile, text.getBytes(CHARSET));
	}

	/**
	 * Replaces the whole content of an smss file with these exact bytes, such as
	 * the ones it held before a save that has to be undone. The bytes are kept in
	 * the encoding they are in, so the file matches the {@link SmssEditCopy} hash
	 * read before that save.
	 *
	 * @param smssFile the smss file, which must exist
	 * @param content  the new content, the bytes of a valid properties text
	 * @return false when the file already holds these bytes and was left alone
	 * @throws IOException when the file cannot be read or replaced
	 */
	public static boolean write(Path smssFile, byte[] content) throws IOException {
		if (Arrays.equals(content, Files.readAllBytes(smssFile))) {
			return false;
		}
		replace(smssFile, content);
		return true;
	}

	/**
	 * Replaces a file with new content. The content goes to a temporary file in the
	 * same folder, which is then moved over the file. The file keeps its POSIX
	 * permissions, and a symbolic link to it stays a link.
	 *
	 * @param file    the file, which must exist
	 * @param content the new content
	 * @throws IOException when the temporary file cannot be written or moved
	 */
	private static void replace(Path file, byte[] content) throws IOException {
		// The real path, so a symbolic link is followed and not replaced
		Path target = file.toRealPath();
		// The name ends in .tmp, so the smss file watchers ignore it
		Path temporary = Files.createTempFile(target.getParent(), target.getFileName() + ".", ".tmp");
		try {
			Files.write(temporary, content);
			// A new temporary file can be read by its owner only
			if (target.getFileSystem().supportedFileAttributeViews().contains("posix")) {
				Files.setPosixFilePermissions(temporary, Files.getPosixFilePermissions(target));
			}
			try {
				Files.move(temporary, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
			} catch (AtomicMoveNotSupportedException e) {
				Files.move(temporary, target, StandardCopyOption.REPLACE_EXISTING);
			}
		} finally {
			// The move took the temporary file when it worked, so this only clears up
			// after a failure
			try {
				Files.deleteIfExists(temporary);
			} catch (IOException e) {
				classLogger.warn("Failed to delete temporary file {}: {}", temporary, e.getMessage(), e);
			}
		}
	}
}
