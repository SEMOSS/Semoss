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
package prerna.reactor.cluster;

import java.io.IOException;
import java.io.InputStream;
import java.net.URL;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.utils.SecurityAdminUtils;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.ValueUtils;

/**
 * Reports the version and build date this server was built from, and to admins
 * the git commit. The build writes them to
 * META-INF/semoss/&lt;artifactId&gt;/build.properties: the Semoss jar's file is
 * read first, and Monolith's file in WEB-INF/classes when the jar has none.
 */
public class VersionReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(VersionReactor.class);

	/** Map key for the version. */
	public static final String VERSION_KEY = "version";
	/** Map key for the build time in UTC. */
	public static final String DATETIME_KEY = "datetime";
	/** Map key for the git commit the build came from, which only admins get. */
	public static final String COMMIT_KEY = "commit";

	/**
	 * The build files in the order they are read; the first one on the classpath is
	 * used.
	 */
	static final List<String> BUILD_FILES = List.of("META-INF/semoss/semoss/build.properties",
			"META-INF/semoss/monolith/build.properties");

	private static final String FILE_VERSION_KEY = "version";
	private static final String FILE_BUILD_DATE_KEY = "build.date";
	private static final String FILE_BUILD_COMMIT_KEY = "build.commit";

	private static volatile BuildInfo buildInfo;

	/**
	 * What a build file records, split by who may see it.
	 *
	 * @param versionMap the version and build date, which anyone may see
	 * @param commit     the git commit, which only admins may see, or null when the
	 *                   build file does not record one
	 */
	record BuildInfo(Map<String, String> versionMap, String commit) {

		/** What is known when no build file can be read. */
		static final BuildInfo NONE = new BuildInfo(Collections.emptyMap(), null);
	}

	public VersionReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.RELOAD.getKey() };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();
		boolean reload = ValueUtils.parseBoolean(this.keyValue.get(this.keysToGet[0]), false);
		Map<String, String> versionMap = getVersionMap(reload);
		String commit = getBuildCommit();
		// the commit names the exact code the server runs, so only admins get it
		if (commit != null && SecurityAdminUtils.getInstance(this.insight.getUser()) != null) {
			Map<String, String> adminVersionMap = new HashMap<>(versionMap);
			adminVersionMap.put(COMMIT_KEY, commit);
			versionMap = Collections.unmodifiableMap(adminVersionMap);
		}
		return new NounMetadata(versionMap, PixelDataType.MAP, PixelOperationType.VERSION);
	}

	/**
	 * Returns the version and build date from the first build file on the
	 * classpath, read once and kept. It never holds the commit, which only admins
	 * see through {@link #getBuildCommit()}, so it can go to anyone, such as in the
	 * server configuration every visitor loads. A key is absent when the build file
	 * does not record its value, and the map is empty when no build file is on the
	 * classpath, such as when the server runs from an IDE without a Maven build.
	 *
	 * @param reload whether to read the build file again instead of returning the
	 *               kept values
	 * @return {@link #VERSION_KEY} and {@link #DATETIME_KEY} mapped to the values
	 *         the build file records
	 */
	public static Map<String, String> getVersionMap(boolean reload) {
		return getBuildInfo(reload).versionMap();
	}

	/**
	 * Returns the git commit the build came from. It names the exact code the
	 * server runs, so callers show it to admins only.
	 *
	 * @return the commit, unknown when the build could not tell, or null when no
	 *         build file records one
	 */
	public static String getBuildCommit() {
		return getBuildInfo(false).commit();
	}

	private static BuildInfo getBuildInfo(boolean reload) {
		BuildInfo current = buildInfo;
		if (reload || current == null) {
			current = readBuildFile(VersionReactor.class.getClassLoader());
			buildInfo = current;
		}
		return current;
	}

	/**
	 * Reads the first of {@link #BUILD_FILES} the class loader finds and can read.
	 *
	 * @param loader the class loader to search
	 * @return what the build file records, or {@link BuildInfo#NONE} when no build
	 *         file can be read
	 */
	static BuildInfo readBuildFile(ClassLoader loader) {
		for (String buildFile : BUILD_FILES) {
			URL url = loader.getResource(buildFile);
			if (url == null) {
				continue;
			}
			Properties props = new Properties();
			try (InputStream in = url.openStream()) {
				props.load(in);
			} catch (IOException e) {
				classLogger.error("Could not read the build file {}", url, e);
				continue;
			}
			Map<String, String> versionMap = new HashMap<>();
			putIfPresent(versionMap, VERSION_KEY, props.getProperty(FILE_VERSION_KEY));
			putIfPresent(versionMap, DATETIME_KEY, props.getProperty(FILE_BUILD_DATE_KEY));
			return new BuildInfo(Collections.unmodifiableMap(versionMap),
					ValueUtils.trimToNull(props.getProperty(FILE_BUILD_COMMIT_KEY)));
		}
		classLogger.info("No build file is on the classpath, so the version and build date are not known");
		return BuildInfo.NONE;
	}

	private static void putIfPresent(Map<String, String> values, String key, String value) {
		String trimmed = ValueUtils.trimToNull(value);
		if (trimmed != null) {
			values.put(key, trimmed);
		}
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition()
				.description("Returns the version and build date of this server, and for admins the git commit "
						+ "it was built from")
				.key(ReactorKeysEnum.RELOAD,
						key -> key.type(Boolean.class)
								.description("Whether to read the build file again instead of the kept values"))
				.output(Map.class, "version, datetime (the build time in UTC) and, for admins, commit; a value the "
						+ "build did not record is left out");
	}

}
