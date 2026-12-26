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
package prerna.project.impl;

import java.io.File;
import java.io.IOException;
import java.net.MalformedURLException;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;

import org.apache.commons.io.FileUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.project.api.IProject;
import prerna.reactor.IReactor;
import prerna.util.Constants;
import prerna.util.InternalUtility;
import prerna.util.git.ProjectSpace;

/**
 * The custom Java reactors of one branch that is not the project's default. They
 * are compiled and loaded apart from the live ones. The classes go next to the
 * branch's working folder and not inside it, so a build never shows up as a
 * change to commit.
 */
final class ProjectBranchReactors {

	private static final Logger classLogger = LogManager.getLogger(ProjectBranchReactors.class);

	private final IProject project;
	private final String branch;
	private final Supplier<String> classpath;

	private Map<String, Class<IReactor>> reactors = Map.of();
	private ProjectReactorHelper helper;
	private File classes;

	ProjectBranchReactors(IProject project, String branch, Supplier<String> classpath) {
		this.project = project;
		this.branch = branch;
		this.classpath = classpath;
	}

	/** A new instance of a reactor, or null when the branch does not have it. */
	synchronized IReactor newReactor(String name) {
		compileOnFirstUse();
		Class<IReactor> reactor = this.reactors.get(name.toUpperCase());
		if (reactor == null) {
			return null;
		}
		try {
			return reactor.getDeclaredConstructor().newInstance();
		} catch (ReflectiveOperationException | LinkageError e) {
			classLogger.error("Failed to load reactor '{}' of branch '{}' in project {}", name, this.branch,
					this.project.getProjectId(), e);
			return null;
		}
	}

	synchronized Set<String> names() {
		compileOnFirstUse();
		return this.reactors.keySet();
	}

	/**
	 * Compiles the branch's saved Java and replaces the loaded reactors with it.
	 *
	 * @return the compile output, or null when there is none
	 */
	synchronized String compile() {
		close();
		File root = new File(new ProjectSpace(this.project.getProjectId(), this.branch).appRoot());
		File assets = new File(new File(root, Constants.VERSION_FOLDER), Constants.ASSETS_FOLDER);
		File java = new File(assets, "java");
		this.classes = new File(root, "classes");
		try {
			FileUtils.deleteDirectory(this.classes);
			Files.createDirectories(this.classes.toPath());
			File[] jars = java.listFiles((folder, name) -> name.endsWith(".jar"));
			if (jars == null) {
				return null;
			}
			this.helper = new ProjectReactorHelper(this.project);
			File pom = new File(java, "pom.xml");
			if (jars.length > 0) {
				this.reactors = this.helper.loadReactorsFromJars(urls(jars));
			} else if (pom.isFile()) {
				this.reactors = loadFromPom(pom);
			} else {
				InternalUtility.compileJava(assets.getPath(), this.classes.getPath(), this.classpath.get());
				this.reactors = this.helper.loadReactors(root.getPath(), this.classes.getName());
			}
			File output = new File(this.classes, "compileerror.out");
			return output.isFile() ? FileUtils.readFileToString(output, StandardCharsets.UTF_8) : null;
		} catch (IOException | RuntimeException | LinkageError e) {
			classLogger.error("Failed to compile the reactors of branch '{}' in project {}", this.branch,
					this.project.getProjectId(), e);
			return "[ERROR] " + e.getMessage();
		}
	}

	synchronized void close() {
		this.reactors = Map.of();
		if (this.helper != null) {
			this.helper.close();
			this.helper = null;
		}
	}

	/** The classes folder goes away with the branch's folder, which means start over. */
	private void compileOnFirstUse() {
		if (this.classes == null || !this.classes.isDirectory()) {
			compile();
		}
	}

	private Map<String, Class<IReactor>> loadFromPom(File pom) throws IOException {
		// the list of dependencies is written next to the pom, inside the branch
		File dependencies = new File(pom.getParentFile(), "mvn_dep.output");
		boolean committed = dependencies.exists();
		try {
			this.helper.makeMvnClassloader(pom);
			String target = Project.getTargetFolder(pom);
			return this.helper.loadReactorsFromPom(pom.getParent(), target + "/classes");
		} finally {
			if (!committed) {
				Files.deleteIfExists(dependencies.toPath());
			}
		}
	}

	private static URL[] urls(File[] jars) throws MalformedURLException {
		URL[] urls = new URL[jars.length];
		for (int i = 0; i < jars.length; i++) {
			urls[i] = jars[i].toURI().toURL();
		}
		return urls;
	}
}
