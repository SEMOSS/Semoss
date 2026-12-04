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
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.regex.Pattern;

import org.apache.commons.text.StringEscapeUtils;

import prerna.engine.api.IEngine;
import prerna.io.connector.secrets.ISecrets;
import prerna.io.connector.secrets.SecretsFactory;
import prerna.query.parsers.PropertiesTextParser;
import prerna.security.SensitiveKeys;
import prerna.util.Constants;
import prerna.util.ContentChangedException;

/**
 * The copy of an engine's or project's smss that its owners, and admins, read
 * to edit: the smss file and the values the secret store keeps for it, with
 * every secret masked. It comes with {@link #getSmssHash()}, a hash of the smss
 * as it is now, which a save hands back so a save made from an older copy is
 * refused ({@link #requireCurrent(IEngine, String)}).
 *
 * <p>
 * The hash is the SHA-256 of the file's bytes and of the secret store's values
 * in key order. It is worked out on the server from what is stored, never from
 * the text the editor sends back, so the masking does not change it. With a
 * secret store, a save changes the store and not the file, so the hash covers
 * both.
 *
 * <p>
 * The copy also lists the smss values one by one, in the order the editor text
 * holds them ({@link #getEntries()}), and makes the editor text for a list of
 * changes to some of them ({@link #withChanges(List)}): each changed key keeps
 * its place, a new key goes at the end, and every other line stays as it is.
 */
public final class SmssEditCopy {

	/** The key of the masked smss text */
	public static final String SMSS = "smss";

	/** The key of the hash a save hands back */
	public static final String SMSS_HASH = "smssHash";

	/** The error code of a save made from an older copy */
	public static final String SMSS_CHANGED = "SMSS_CHANGED";

	/** The key of the smss values, in order */
	public static final String ENTRIES = "entries";

	/** The key of the changes a save of some smss values sends */
	public static final String CHANGES = "changes";

	/** Where a value kept in the smss file is stored */
	public static final String STORED_IN_FILE = "FILE";

	/** Where a value kept in the secret store is stored */
	public static final String STORED_IN_SECRET_STORE = "SECRET_STORE";

	private static final String SECRET_SECTION_HEADER = "#Comments below this section will be lost\n"
			+ "#These values are stored in a secret store\n";

	private static final Pattern NEW_KEY_PATTERN = Pattern.compile("[A-Za-z0-9_.-]+");
	private static final int MAX_KEY_LENGTH = 255;

	private static final List<String> ENGINE_LOCKED_KEYS = List.of(Constants.ENGINE, Constants.ENGINE_ALIAS,
			Constants.ENGINE_TYPE);
	private static final List<String> PROJECT_LOCKED_KEYS = List.of(Constants.PROJECT, Constants.PROJECT_ALIAS,
			Constants.PROJECT_TYPE);

	private final String smss;
	private final String smssHash;
	private final List<Entry> entries;
	private final Set<String> lockedKeys;

	/**
	 * One value of the smss, as the editor lists it.
	 *
	 * @param key       the key
	 * @param value     the value the engine reads, or null for a secret, whose
	 *                  value is never shown
	 * @param secret    whether the value is a secret, by
	 *                  {@link SensitiveKeys#isSensitiveKey(String)}, the rule that
	 *                  masks it in the editor text
	 * @param storedIn  {@link #STORED_IN_FILE} or {@link #STORED_IN_SECRET_STORE},
	 *                  where the value the engine reads is kept
	 * @param locked    whether the key names the engine or project itself (its id,
	 *                  name or type), which a save cannot change or remove
	 * @param removable whether a save can remove the key: not a locked key, and not
	 *                  a key the smss file holds when a secret store is set up,
	 *                  since a save then changes the store and leaves the file as it
	 *                  is
	 */
	public record Entry(String key, String value, boolean secret, String storedIn, boolean locked,
			boolean removable) {

		/**
		 * The entry as a reactor returns it.
		 *
		 * @return its fields by name
		 */
		public Map<String, Object> toMap() {
			Map<String, Object> entry = new LinkedHashMap<>();
			entry.put("key", this.key);
			entry.put("value", this.value);
			entry.put("secret", this.secret);
			entry.put("storedIn", this.storedIn);
			entry.put("locked", this.locked);
			entry.put("removable", this.removable);
			return entry;
		}
	}

	/**
	 * A change to one smss value: a new value for the key, or its removal.
	 *
	 * @param key    the key
	 * @param value  the new value, ignored for a removal
	 * @param remove whether the key is removed
	 */
	public record Change(String key, String value, boolean remove) {
	}

	/**
	 * A value the engine reads and where it is kept.
	 *
	 * @param value    the value
	 * @param storedIn {@link #STORED_IN_FILE} or {@link #STORED_IN_SECRET_STORE}
	 */
	private record StoredValue(String value, String storedIn) {
	}

	private SmssEditCopy(String smss, String smssHash, List<Entry> entries, Set<String> lockedKeys) {
		this.smss = smss;
		this.smssHash = smssHash;
		this.entries = entries;
		this.lockedKeys = lockedKeys;
	}

	/**
	 * Reads the copy of an engine's or project's smss as it is now.
	 *
	 * @param engine the engine or project, as its owner or an admin reads it
	 * @return the masked smss and its hash
	 * @throws IllegalArgumentException if the smss file cannot be found or read
	 */
	public static SmssEditCopy read(IEngine engine) {
		String smssFilePath = engine.getSmssFilePath();
		Path smssFile = smssFilePath == null ? null : Paths.get(smssFilePath);
		if (smssFile == null || !Files.isRegularFile(smssFile)) {
			throw new IllegalArgumentException("Could not find smss file for " + describe(engine)
					+ ". Please reach out to an administrator for assistance");
		}
		byte[] fileBytes;
		try {
			fileBytes = Files.readAllBytes(smssFile);
		} catch (IOException e) {
			throw new IllegalArgumentException("An error occurred reading the current smss details of "
					+ describe(engine) + ". Detailed message = " + e.getMessage(), e);
		}
		ISecrets secretStore = SecretsFactory.getSecretConnector();
		Map<String, String> secrets = secretsOf(engine, secretStore);
		String fileText = new String(fileBytes, StandardCharsets.UTF_8);

		StringBuilder text = new StringBuilder(fileText);
		if (!secrets.isEmpty()) {
			if (text.length() > 0 && text.charAt(text.length() - 1) != '\n') {
				text.append('\n');
			}
			text.append(SECRET_SECTION_HEADER);
			for (Map.Entry<String, String> secret : secrets.entrySet()) {
				text.append('\n').append(secret.getKey()).append('\t')
						.append(StringEscapeUtils.escapeJava(secret.getValue()));
			}
		}
		Set<String> lockedKeys = lockedKeysOf(engine);
		return new SmssEditCopy(SmssUtilities.concealSmssSensitiveInfo(text.toString()), hash(fileBytes, secrets),
				entriesOf(fileText, secrets, secretStore != null, lockedKeys), lockedKeys);
	}

	/**
	 * Refuses a save unless it was made from the copy of the smss as it is now.
	 * Call it while holding the engine's or project's lock, so nothing changes the
	 * smss between the check and the save.
	 *
	 * @param engine   the engine or project being saved
	 * @param smssHash the hash the editor read with the smss
	 * @return the copy of the smss as it is now, which that hash is the hash of
	 * @throws IllegalArgumentException if no hash is given
	 * @throws ContentChangedException  if the smss changed since that copy was read
	 */
	public static SmssEditCopy requireCurrent(IEngine engine, String smssHash) {
		if (smssHash == null || smssHash.isBlank()) {
			throw new IllegalArgumentException("Saving the smss of " + describe(engine) + " needs the " + SMSS_HASH
					+ " that came with it. Load the smss again and make the change there.");
		}
		SmssEditCopy current = read(engine);
		if (!current.getSmssHash().equals(smssHash.trim())) {
			throw new ContentChangedException(SMSS_CHANGED, "The smss of " + describe(engine)
					+ " changed since you opened it. Load the latest version to make your change; your unsaved changes will be lost.");
		}
		return current;
	}

	/**
	 * The masked smss text, the same text the editor shows.
	 *
	 * @return the smss with every secret masked
	 */
	public String getSmss() {
		return this.smss;
	}

	/**
	 * The hash of the smss as it was read, which a save hands back.
	 *
	 * @return the SHA-256 of the smss file and its secret store values, in hex
	 */
	public String getSmssHash() {
		return this.smssHash;
	}

	/**
	 * The smss values one by one, in the order the editor text holds them: the
	 * smss file's in the file's order, then the secret store's in key order. A key
	 * in both is listed once, in its first place, with the value the engine reads,
	 * which is the secret store's.
	 *
	 * @return the values, in order
	 */
	public List<Entry> getEntries() {
		return this.entries;
	}

	/**
	 * The copy as a reactor returns it.
	 *
	 * @return {@link #SMSS}, {@link #SMSS_HASH} and {@link #ENTRIES}
	 */
	public Map<String, Object> toMap() {
		Map<String, Object> copy = new LinkedHashMap<>();
		copy.put(SMSS, this.smss);
		copy.put(SMSS_HASH, this.smssHash);
		List<Map<String, Object>> entryMaps = new ArrayList<>();
		for (Entry entry : this.entries) {
			entryMaps.add(entry.toMap());
		}
		copy.put(ENTRIES, entryMaps);
		return copy;
	}

	/**
	 * The editor text with changes to some of the smss values, for a save to take
	 * as the new smss. The changes are applied in order: a changed key keeps its
	 * place, on one line, wherever the text holds it; a removed key loses its
	 * lines; a new key goes at the end. Every other line, comments included, stays
	 * as it is, and the masked secrets stay masked, so the save keeps their values.
	 *
	 * @param changes the changes, each key at most once
	 * @return the masked editor text with the changes
	 * @throws IllegalArgumentException when there are no changes, a key is blank,
	 *                                  changed twice or locked, a removed key is
	 *                                  missing or cannot be removed, a new value
	 *                                  is missing, or a new key is not a plain
	 *                                  name
	 */
	public String withChanges(List<Change> changes) {
		if (changes == null || changes.isEmpty()) {
			throw new IllegalArgumentException("There are no changes to save");
		}
		Map<String, Entry> entriesByKey = new HashMap<>();
		for (Entry entry : this.entries) {
			entriesByKey.put(entry.key(), entry);
		}
		Map<String, Change> changesByKey = new LinkedHashMap<>();
		for (Change change : changes) {
			if (change == null || change.key() == null || change.key().isBlank()) {
				throw new IllegalArgumentException("Every change needs a key");
			}
			String key = change.key();
			if (changesByKey.put(key, change) != null) {
				throw new IllegalArgumentException(key + " is changed more than once");
			}
			Entry entry = entriesByKey.get(key);
			if (this.lockedKeys.contains(key)) {
				throw new IllegalArgumentException(key + " names the item itself and cannot be changed or removed");
			}
			if (change.remove()) {
				if (entry == null) {
					throw new IllegalArgumentException("There is no " + key + " to remove");
				}
				if (!entry.removable()) {
					throw new IllegalArgumentException(key + " is kept in the smss file, which a save leaves as it is "
							+ "when a secret store is set up, so it can be changed but not removed");
				}
			} else if (change.value() == null) {
				throw new IllegalArgumentException("Give " + key + " a value");
			} else if (entry == null && (key.length() > MAX_KEY_LENGTH || !NEW_KEY_PATTERN.matcher(key).matches())) {
				throw new IllegalArgumentException("A new key can hold only letters, digits and . _ - and at most "
						+ MAX_KEY_LENGTH + " characters");
			}
		}

		String[] lines = PropertiesTextParser.lines(this.smss);
		String[] replacements = new String[lines.length];
		boolean[] dropped = new boolean[lines.length];
		Set<String> keysInText = new HashSet<>();
		for (PropertiesTextParser.Entry line : PropertiesTextParser.parse(this.smss)) {
			Change change = changesByKey.get(line.key());
			if (change == null) {
				continue;
			}
			keysInText.add(line.key());
			Arrays.fill(dropped, line.firstLine(), line.lastLine() + 1, true);
			if (!change.remove()) {
				String carriageReturn = lines[line.lastLine()].endsWith("\r") ? "\r" : "";
				replacements[line.firstLine()] = PropertiesTextParser.format(change.key(), change.value())
						+ carriageReturn;
			}
		}

		List<String> newLines = new ArrayList<>();
		for (int i = 0; i < lines.length; i++) {
			if (replacements[i] != null) {
				newLines.add(replacements[i]);
			} else if (!dropped[i]) {
				newLines.add(lines[i]);
			}
		}
		String newLineEnding = lines[0].endsWith("\r") ? "\r" : "";
		boolean endsWithLineBreak = !newLines.isEmpty() && newLines.get(newLines.size() - 1).isEmpty();
		int insertAt = endsWithLineBreak ? newLines.size() - 1 : newLines.size();
		for (Change change : changesByKey.values()) {
			if (!change.remove() && !keysInText.contains(change.key())) {
				newLines.add(insertAt++, PropertiesTextParser.format(change.key(), change.value()) + newLineEnding);
			}
		}
		return String.join("\n", newLines);
	}

	/**
	 * The smss values in the editor's order: the file's in order, then the secret
	 * store's in key order, a key in both listed once, in its first place, with
	 * the secret store's value.
	 */
	private static List<Entry> entriesOf(String fileText, Map<String, String> secrets, boolean hasSecretStore,
			Set<String> lockedKeys) {
		Set<String> fileKeys = new HashSet<>();
		Map<String, StoredValue> values = new LinkedHashMap<>();
		for (PropertiesTextParser.Entry line : PropertiesTextParser.parse(fileText)) {
			fileKeys.add(line.key());
			values.put(line.key(), new StoredValue(line.value().trim(), STORED_IN_FILE));
		}
		for (Map.Entry<String, String> secret : secrets.entrySet()) {
			values.put(secret.getKey(), new StoredValue(secret.getValue(), STORED_IN_SECRET_STORE));
		}
		List<Entry> entries = new ArrayList<>();
		for (Map.Entry<String, StoredValue> value : values.entrySet()) {
			String key = value.getKey();
			boolean secret = SensitiveKeys.isSensitiveKey(key);
			boolean locked = lockedKeys.contains(key);
			boolean removable = !locked && !(hasSecretStore && fileKeys.contains(key));
			entries.add(new Entry(key, secret ? null : value.getValue().value(), secret, value.getValue().storedIn(),
					locked, removable));
		}
		return entries;
	}

	/**
	 * The keys that name the item itself, its id, name and type, which a save
	 * cannot change: an engine's or a project's, matched without case as the save
	 * checks them.
	 */
	private static Set<String> lockedKeysOf(IEngine engine) {
		Set<String> lockedKeys = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
		lockedKeys.addAll(engine.getCatalogType() == IEngine.CATALOG_TYPE.PROJECT ? PROJECT_LOCKED_KEYS
				: ENGINE_LOCKED_KEYS);
		return lockedKeys;
	}

	private static Map<String, String> secretsOf(IEngine engine, ISecrets secretStore) {
		Map<String, String> secrets = new TreeMap<>();
		if (secretStore == null) {
			return secrets;
		}
		Map<String, Object> engineSecrets = secretStore.getEngineSecrets(engine.getCatalogType(), engine.getEngineId(),
				engine.getEngineName());
		if (engineSecrets != null) {
			for (Map.Entry<String, Object> secret : engineSecrets.entrySet()) {
				secrets.put(secret.getKey(), String.valueOf(secret.getValue()));
			}
		}
		return secrets;
	}

	private static String hash(byte[] fileBytes, Map<String, String> secrets) {
		MessageDigest digest;
		try {
			digest = MessageDigest.getInstance("SHA-256");
		} catch (NoSuchAlgorithmException e) {
			throw new IllegalStateException("SHA-256 is not available to hash the smss", e);
		}
		digest.update(fileBytes);
		for (Map.Entry<String, String> secret : secrets.entrySet()) {
			digest.update((byte) 0);
			digest.update(secret.getKey().getBytes(StandardCharsets.UTF_8));
			digest.update((byte) 0);
			digest.update(secret.getValue().getBytes(StandardCharsets.UTF_8));
		}
		return HexFormat.of().formatHex(digest.digest());
	}

	private static String describe(IEngine engine) {
		String kind = engine.getCatalogType() == IEngine.CATALOG_TYPE.PROJECT ? "project " : "engine ";
		return kind + engine.getEngineId();
	}
}
