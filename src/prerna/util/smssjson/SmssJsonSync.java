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

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.google.gson.JsonObject;
import com.google.gson.JsonParseException;

import prerna.auth.User;
import prerna.engine.api.IEngine;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.smssjson.SmssJson.DependencyEntry;

/**
 * Keeps each engine's and project's smss.json and its catalog settings the
 * same. smss.json is the source of truth: when the file changes, the catalog
 * takes its values ({@link #applyFileToDb}); when the catalog changes through
 * the UI or a reactor, the file is written again from the catalog
 * ({@link #writeDbToFile}). Every engine and project gets the file when it is
 * created, imported or loaded ({@link #load}).
 *
 * Nothing here fails the work that called it: what cannot be applied comes back
 * as warnings, and an unexpected error is logged and returned as one.
 */
public final class SmssJsonSync {

	private static final Logger classLogger = LogManager.getLogger(SmssJsonSync.class);

	/**
	 * What a sync could not do.
	 *
	 * @param warnings each problem, in words for the person who made the change
	 */
	public record Result(List<String> warnings) {
		/** A sync with nothing to report */
		public static final Result NONE = new Result(List.of());

		public Result {
			warnings = List.copyOf(warnings);
		}

		/**
		 * Adds the warnings to a reactor's output, so the UI shows them.
		 *
		 * @param noun the reactor's output
		 * @return the same output
		 */
		public NounMetadata addTo(NounMetadata noun) {
			for (String warning : warnings) {
				noun.addAdditionalReturn(NounMetadata.getWarningNounMessage(warning));
			}
			return noun;
		}
	}

	/** Where the files are kept; the platform's version is {@link SmssJsonFiles} */
	public interface Files {
		/**
		 * @param target the engine or project
		 * @return the file's text, or null when there is no file
		 */
		String read(SmssJsonTarget target);

		/**
		 * Writes the file, commits it to the item's repository and pushes it to cloud
		 * storage.
		 *
		 * @param user    who made the change, or null for the platform
		 * @param target  the engine or project
		 * @param text    the file's new text
		 * @param message the commit message
		 */
		void write(User user, SmssJsonTarget target, String text, String message);

		/**
		 * Makes sure the item's files are on this server before its file is read or
		 * written, so a file written for an item another server holds is never pushed
		 * over that item's assets in cloud storage.
		 *
		 * @param target the engine or project
		 */
		default void ensureLocal(SmssJsonTarget target) {
		}
	}

	private static volatile SmssJsonSync instance;

	private final SmssJsonCatalog catalog;
	private final Files files;
	private final Map<String, Object> locks = new ConcurrentHashMap<>();

	/**
	 * @param catalog the catalog to sync with
	 * @param files   where the files are kept
	 */
	public SmssJsonSync(SmssJsonCatalog catalog, Files files) {
		this.catalog = catalog;
		this.files = files;
	}

	/** @return the sync the platform uses, with the security database */
	public static SmssJsonSync get() {
		SmssJsonSync sync = instance;
		if (sync == null) {
			synchronized (SmssJsonSync.class) {
				if (instance == null) {
					instance = new SmssJsonSync(new SecuritySmssJsonCatalog(), new SmssJsonFiles());
				}
				sync = instance;
			}
		}
		return sync;
	}

	/*
	 * One-line entry points by id, for the reactors and lifecycle code to call.
	 * None of them throws: an item that cannot be found is logged and skipped.
	 */

	/**
	 * After a reactor changed an item's name, description, metadata or manual
	 * dependencies: writes its file from the catalog.
	 *
	 * @param user who changed them, or null for the platform
	 * @param id   the engine id or project id
	 * @return what could not be written
	 */
	public static Result catalogChanged(User user, String id) {
		SmssJsonTarget target = resolveQuietly(id);
		return target == null ? Result.NONE : get().afterCatalogChanged(user, target);
	}

	/**
	 * After an item's assets changed: applies its file if the change could have
	 * touched it.
	 *
	 * @param user  who changed them, or null for the platform
	 * @param id    the engine id or project id
	 * @param paths the changed paths relative to the assets folder, or null when
	 *              not known
	 * @return what could not be applied
	 */
	public static Result assetsChanged(User user, String id, Collection<String> paths) {
		if (paths != null && paths.stream().noneMatch(SmssJsonSync::touchesFile)) {
			return Result.NONE;
		}
		SmssJsonTarget target = resolveQuietly(id);
		return target == null ? Result.NONE : get().afterAssetsChanged(user, target, paths);
	}

	/**
	 * After an item was created, imported or loaded: gives it a file, or applies
	 * the one it has.
	 *
	 * @param user who caused it, or null for the platform
	 * @param id   the engine id or project id
	 * @return what could not be applied
	 */
	public static Result loaded(User user, String id) {
		SmssJsonTarget target = resolveQuietly(id);
		return target == null ? Result.NONE : get().load(user, target);
	}

	/**
	 * When this server loads an engine or project: gives it a file, or applies the
	 * one it has, so a file changed while the item was not loaded, such as in git
	 * or on another server, wins. The warnings are logged, since no one is waiting
	 * on a load.
	 *
	 * @param engine the engine or project just loaded
	 */
	public static void loaded(IEngine engine) {
		SmssJsonTarget target = targetOf(engine);
		if (target == null) {
			return;
		}
		Result result = get().load(null, target);
		result.warnings().forEach(warning -> classLogger.warn("{} of {}: {}", SmssJson.FILE_NAME, target.id(), warning));
	}

	/**
	 * After an item was made from a copy of another's files: see
	 * {@link #afterCopy}.
	 *
	 * @param user who made it, or null for the platform
	 * @param id   the new engine id or project id
	 * @return what could not be applied
	 */
	public static Result copied(User user, String id) {
		SmssJsonTarget target = resolveQuietly(id);
		return target == null ? Result.NONE : get().afterCopy(user, target);
	}

	private static SmssJsonTarget resolveQuietly(String id) {
		if (id == null || id.isBlank()) {
			return null;
		}
		try {
			return SmssJsonTarget.resolve(id);
		} catch (RuntimeException e) {
			classLogger.warn("Could not find the engine or project {} to sync its {}", id, SmssJson.FILE_NAME, e);
			return null;
		}
	}

	/*
	 * Entry points that never throw, for callers that have a target
	 */

	/**
	 * Gives an engine or project its smss.json when it has none, then applies the
	 * file to the catalog, so a file changed while the item was not loaded, such
	 * as in git, wins. Called when an item is loaded, created or imported.
	 *
	 * @param user   who caused it, or null for the platform
	 * @param target the engine or project
	 * @return what could not be applied
	 */
	public Result load(User user, SmssJsonTarget target) {
		return guarded(target, "load", () -> {
			if (files.read(target) == null) {
				return writeDbToFile(user, target);
			}
			return applyFileToDb(user, target);
		});
	}

	/**
	 * Applies smss.json to the catalog after an item's assets changed, when the
	 * change could have touched it. A file that was deleted or moved away is made
	 * again from the catalog, since an item always has one.
	 *
	 * @param user   who changed the assets, or null for the platform
	 * @param target the engine or project
	 * @param paths  the changed paths, relative to the assets folder; null when
	 *               they are not known, such as after an unzip or a git restore
	 * @return what could not be applied
	 */
	public Result afterAssetsChanged(User user, SmssJsonTarget target, Collection<String> paths) {
		if (paths != null && paths.stream().noneMatch(SmssJsonSync::touchesFile)) {
			return Result.NONE;
		}
		return guarded(target, "apply", () -> {
			if (files.read(target) == null) {
				writeDbToFile(user, target);
				return paths == null ? Result.NONE
						: new Result(List.of(SmssJson.FILE_NAME
								+ " was removed, so it was made again from the catalog. Every engine and project keeps one."));
			}
			return applyFileToDb(user, target);
		});
	}

	/**
	 * Writes smss.json from the catalog. Called after a reactor changes the display
	 * name, description, metadata or manual dependencies.
	 *
	 * @param user   who changed them, or null for the platform
	 * @param target the engine or project
	 * @return what could not be written
	 */
	public Result afterCatalogChanged(User user, SmssJsonTarget target) {
		return guarded(target, "write", () -> writeDbToFile(user, target));
	}

	/**
	 * For an item whose files came from another item, such as a clone or an app
	 * made from a template: the copied file names the other item, so the new
	 * item's own name and description go in first, then the rest of the file
	 * applies.
	 *
	 * @param user   who made the item, or null for the platform
	 * @param target the new engine or project
	 * @return what could not be applied
	 */
	public Result afterCopy(User user, SmssJsonTarget target) {
		return guarded(target, "copy", () -> {
			String text = files.read(target);
			if (text == null) {
				return writeDbToFile(user, target);
			}
			try {
				JsonObject root = SmssJson.parseObject(text);
				SmssJson db = catalog.read(target);
				root.addProperty(SmssJson.NAME, db.name());
				root.addProperty(SmssJson.DESCRIPTION, nullToEmpty(db.description()));
				files.write(user, target, SmssJson.render(root), SmssJson.FILE_NAME + ": take the copy's name");
			} catch (JsonParseException e) {
				return writeDbToFile(user, target);
			}
			return applyFileToDb(user, target);
		});
	}

	/**
	 * @param path a path relative to the assets folder
	 * @return whether a change at the path can change smss.json: the file itself,
	 *         or the assets folder as a whole
	 */
	static boolean touchesFile(String path) {
		if (path == null) {
			return true;
		}
		String normalized = path.replace('\\', '/').strip();
		while (normalized.startsWith("./") || normalized.startsWith("/")) {
			normalized = normalized.substring(normalized.startsWith("./") ? 2 : 1);
		}
		// Paths relative to the item's folder start with app_root/version/assets, and
		// relative to its repository with version/assets
		if (normalized.startsWith("app_root/")) {
			normalized = normalized.substring("app_root/".length());
		}
		if (normalized.startsWith("version/")) {
			normalized = normalized.substring("version/".length());
		}
		if (normalized.startsWith("assets/")) {
			normalized = normalized.substring("assets/".length());
		}
		while (normalized.endsWith("/")) {
			normalized = normalized.substring(0, normalized.length() - 1);
		}
		return normalized.isEmpty() || ".".equals(normalized) || "assets".equals(normalized)
				|| SmssJson.FILE_NAME.equals(normalized);
	}

	private interface Work {
		Result run() throws Exception;
	}

	private Result guarded(SmssJsonTarget target, String action, Work work) {
		if (target == null || target.catalogType() == null) {
			return Result.NONE;
		}
		synchronized (locks.computeIfAbsent(target.id(), id -> new Object())) {
			try {
				files.ensureLocal(target);
				return work.run();
			} catch (Exception e) {
				classLogger.error("Could not {} the {} of {}", action, SmssJson.FILE_NAME, target.id(), e);
				return new Result(List.of(
						"The catalog and " + SmssJson.FILE_NAME + " could not be synced: " + messageOf(e)));
			}
		}
	}

	private static String messageOf(Exception e) {
		return e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
	}

	/*
	 * File to catalog
	 */

	/**
	 * Applies smss.json to the catalog: each field the file holds that differs is
	 * written. A field the user may not change is written back into the file from
	 * the catalog, so the file never claims a value the catalog refused.
	 */
	Result applyFileToDb(User user, SmssJsonTarget target) {
		String text = files.read(target);
		if (text == null) {
			return Result.NONE;
		}
		SmssJson file = SmssJson.parse(text);
		SmssJson db = catalog.read(target);
		List<String> warnings = new ArrayList<>(file.warnings());

		if (file.name() != null && !file.name().equals(db.name())) {
			if (catalog.canRename(user, target)) {
				catalog.rename(user, target, file.name());
			} else {
				warnings.add("Only an owner can change the name, so \"name\" was set back to \"" + db.name() + "\"");
				JsonObject root = SmssJson.parseObject(text);
				root.addProperty(SmssJson.NAME, db.name());
				files.write(user, target, SmssJson.render(root), SmssJson.FILE_NAME + ": set back the name");
			}
		}

		Map<String, Object> metadata = new LinkedHashMap<>();
		if (file.description() != null && !file.description().strip().equals(nullToEmpty(db.description()))) {
			String description = file.description().strip();
			metadata.put(SmssJson.DESCRIPTION, description.isEmpty() ? List.of() : description);
		}
		if (file.metadata() != null) {
			metadata.putAll(metadataChanges(target, file.metadata(), db.metadata(), warnings));
		}
		if (!metadata.isEmpty()) {
			try {
				catalog.setMetadata(user, target, metadata);
			} catch (IllegalArgumentException e) {
				warnings.add("The description and metadata were not applied: " + messageOf(e));
			}
		}

		if (file.dependencies() != null) {
			applyDependencies(user, target, file.dependencies(), db.dependencies(), warnings);
		}
		return new Result(warnings);
	}

	private Map<String, Object> metadataChanges(SmssJsonTarget target, Map<String, Object> fileMetadata,
			Map<String, Object> dbMetadata, List<String> warnings) {
		Map<String, Boolean> keys = catalog.metakeys(target);
		for (String key : fileMetadata.keySet()) {
			if (!keys.containsKey(key)) {
				warnings.add("\"" + key + "\" is not a metadata key of the catalog, so it was not applied. The keys are "
						+ keys.keySet());
			}
		}
		Map<String, Object> changes = new LinkedHashMap<>();
		for (Map.Entry<String, Boolean> key : keys.entrySet()) {
			boolean multi = key.getValue();
			Object wanted = shape(key.getKey(), fileMetadata.get(key.getKey()), multi, warnings);
			Object stored = shape(key.getKey(), dbMetadata == null ? null : dbMetadata.get(key.getKey()), multi, null);
			if (!Objects.equals(wanted, stored)) {
				// An empty list clears the key
				changes.put(key.getKey(), wanted == null ? List.of() : wanted);
			}
		}
		return changes;
	}

	/**
	 * A metadata value in the shape its key takes: a list for a key with many
	 * values, one string otherwise, and null for no value
	 */
	private static Object shape(String key, Object value, boolean multi, List<String> warnings) {
		List<String> values = new ArrayList<>();
		if (value instanceof Collection<?> collection) {
			for (Object item : collection) {
				if (item != null && !String.valueOf(item).isBlank()) {
					values.add(String.valueOf(item).strip());
				}
			}
		} else if (value != null && !String.valueOf(value).isBlank()) {
			values.add(String.valueOf(value).strip());
		}
		if (values.isEmpty()) {
			return null;
		}
		if (multi) {
			return values;
		}
		if (values.size() > 1 && warnings != null) {
			warnings.add("The metadata \"" + key + "\" takes one value, so only \"" + values.get(0) + "\" was applied");
		}
		return values.get(0);
	}

	private void applyDependencies(User user, SmssJsonTarget target, Map<String, DependencyEntry> fileDependencies,
			Map<String, DependencyEntry> dbDependencies, List<String> warnings) {
		if (!catalog.canHaveDependencies(target)) {
			if (!fileDependencies.isEmpty()) {
				warnings.add("A " + target.catalogType().name().toLowerCase() + " cannot have dependencies, so "
						+ "\"dependencies\" was not applied");
			}
			return;
		}
		List<String> ids = new ArrayList<>();
		fileDependencies.values().forEach(entry -> ids.add(entry.id()));
		Map<String, String> typeById = catalog.settableDependencyTypes(user, target, ids);
		Map<String, DependencyEntry> kept = new LinkedHashMap<>();
		Set<String> seenIds = new HashSet<>();
		for (Map.Entry<String, DependencyEntry> dependency : fileDependencies.entrySet()) {
			String alias = dependency.getKey();
			String id = dependency.getValue().id();
			if (id.equals(target.id())) {
				warnings.add("\"" + alias + "\" names this item itself, so it was not applied");
			} else if (!typeById.containsKey(id)) {
				warnings.add(user == null
						? "\"" + alias + "\" (" + id + ") was added outside the platform, so it was not applied. "
								+ "Save " + SmssJson.FILE_NAME + " in the app to apply it."
						: "\"" + alias + "\" (" + id + ") does not exist or you cannot view it, so it was not applied");
			} else if (!seenIds.add(id)) {
				warnings.add("\"" + alias + "\" names " + id + ", which another alias already names, so it was not applied");
			} else {
				kept.put(alias, dependency.getValue());
			}
		}
		if (kept.equals(dbDependencies)) {
			return;
		}
		try {
			catalog.setDependencies(user, target, kept, typeById);
		} catch (IllegalArgumentException e) {
			warnings.add("The dependencies were not applied: " + messageOf(e));
		}
	}

	/*
	 * Catalog to file
	 */

	/**
	 * Writes smss.json from the catalog, keeping the members of the file it does
	 * not hold, such as {@code environments}. A file that is not valid JSON is
	 * replaced, with a warning; its old text stays in the item's history.
	 */
	Result writeDbToFile(User user, SmssJsonTarget target) {
		String text = files.read(target);
		JsonObject base = null;
		List<String> warnings = new ArrayList<>();
		if (text != null) {
			try {
				base = SmssJson.parseObject(text);
			} catch (JsonParseException e) {
				warnings.add(SmssJson.FILE_NAME + " was not valid JSON, so it was written again from the catalog. "
						+ "Its old text is in the item's history.");
			}
		}
		SmssJson db = catalog.read(target);
		if (base != null) {
			db = keepUnapplied(user, target, db, SmssJson.parse(text));
		}
		String newText = db.toText(base);
		if (!newText.equals(text)) {
			files.write(user, target, newText,
					SmssJson.FILE_NAME + (text == null ? ": create from the catalog" : ": update from the catalog"));
		}
		return new Result(warnings);
	}

	/**
	 * The catalog's values plus the file's entries the catalog could not take, so
	 * writing the file from the catalog never drops what its author wrote:
	 * dependencies on ids that do not exist here or the user cannot set, and
	 * metadata keys the catalog does not have. They stay in the file, and are
	 * warned about each time it applies, until they can apply or someone removes
	 * them. A dependency the user could set but the catalog does not hold was
	 * removed in the catalog, so it goes.
	 */
	private SmssJson keepUnapplied(User user, SmssJsonTarget target, SmssJson db, SmssJson file) {
		Map<String, DependencyEntry> dependencies = db.dependencies();
		if (dependencies != null && file.dependencies() != null && !file.dependencies().isEmpty()) {
			Set<String> aliases = new HashSet<>();
			Set<String> ids = new HashSet<>();
			dependencies.forEach((alias, entry) -> {
				aliases.add(alias.toLowerCase(Locale.ROOT));
				ids.add(entry.id());
			});
			List<String> fileIds = file.dependencies().values().stream().map(DependencyEntry::id).toList();
			Set<String> settable = catalog.settableDependencyTypes(user, target, fileIds).keySet();
			dependencies = new LinkedHashMap<>(dependencies);
			for (Map.Entry<String, DependencyEntry> dependency : file.dependencies().entrySet()) {
				String id = dependency.getValue().id();
				if (!ids.contains(id) && !settable.contains(id)
						&& aliases.add(dependency.getKey().toLowerCase(Locale.ROOT))) {
					dependencies.put(dependency.getKey(), dependency.getValue());
				}
			}
		}
		Map<String, Object> metadata = db.metadata();
		if (metadata != null && file.metadata() != null) {
			Map<String, Boolean> keys = catalog.metakeys(target);
			metadata = new LinkedHashMap<>(metadata);
			for (Map.Entry<String, Object> key : file.metadata().entrySet()) {
				if (!keys.containsKey(key.getKey())) {
					metadata.putIfAbsent(key.getKey(), key.getValue());
				}
			}
		}
		return new SmssJson(db.name(), db.description(), dependencies, metadata, db.warnings());
	}

	private static String nullToEmpty(String value) {
		return value == null ? "" : value;
	}

	/**
	 * The target of a loaded engine or project, for callers that have one.
	 *
	 * @param engine a loaded engine or project
	 * @return its target, or null when it has no id
	 */
	public static SmssJsonTarget targetOf(IEngine engine) {
		return engine == null || engine.getEngineId() == null ? null : SmssJsonTarget.of(engine);
	}
}
