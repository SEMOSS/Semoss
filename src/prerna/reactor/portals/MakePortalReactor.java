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
package prerna.reactor.portals;

import java.io.File;
import java.io.FileWriter;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.io.Writer;
import java.util.Locale;
import java.util.Properties;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import freemarker.core.TemplateClassResolver;
import freemarker.template.Configuration;
import freemarker.template.Template;
import freemarker.template.TemplateExceptionHandler;
import freemarker.template.Version;
import prerna.auth.User;
import prerna.auth.utils.SecurityProjectUtils;
import prerna.reactor.AbstractReactor;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.AssetUtility;
import prerna.util.CmdExecUtil;
import prerna.util.Utility;

/**
 * Creates a portal in a project from a repository of templates. It clones the
 * repository into a folder of the portal's name in the {@code portals} folder
 * of the project's assets, writes the values to {@code portal.properties}, and
 * fills in the {@code pom.xml} templates with them. The user has to be able to
 * edit the project.
 *
 * <p>
 * Example: {@code MakePortal("b7ef29ce-92b3-4720-aece-f626ac48c424", "I3P",
 * "Army")}
 * </p>
 */
public class MakePortalReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(MakePortalReactor.class);

	private static final String PORTAL_NAME = "portalName";
	private static final String CLIENT = "client";
	private static final String VERSION = "version";
	private static final String ARCHETYPE = "archetype";

	// portalName is the artifact id and client the group id of the poms. version is
	// 0.0.1 and archetype the default repository when they are not given

	public MakePortalReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.PROJECT.getKey(), PORTAL_NAME, CLIENT, VERSION, ARCHETYPE };
		this.keyRequired = new int[] { 1, 1, 1, 0, 0 };
	}

	@Override
	public NounMetadata execute() {
		organizeKeys();

		User user = this.insight.getUser();
		String projectId = keyValue.get(keysToGet[0]);
		if (!SecurityProjectUtils.userCanEditProject(user, projectId)) {
			throw new IllegalArgumentException(
					"Project does not exist or user does not have access to edit the project");
		}

		// the portal is a folder of this name directly in the portals folder
		String portalName = Utility.requireSafePathSegment(keyValue.get(keysToGet[1]), "portal name");
		String client = keyValue.get(keysToGet[2]);

		String version = "0.0.1";
		if (keyValue.containsKey(keysToGet[3])) {
			version = keyValue.get(keysToGet[3]);
		}

		String archetype = "https://github.com/prabhuk12/JART.git";
		if (keyValue.containsKey(keysToGet[4])) {
			archetype = keyValue.get(keysToGet[4]);
		}

		Properties projectValues = new Properties();
		projectValues.put(PORTAL_NAME, portalName);
		projectValues.put(CLIENT, client);
		projectValues.put(VERSION, version);

		projectValues.put(ReactorKeysEnum.PROJECT.getKey(), projectId);

		String projectFolder = AssetUtility.getProjectAssetsFolder(projectId);

		try {
			pullGit(projectFolder, archetype, portalName);
			writePortalProperties(projectFolder + "/portals", projectValues, portalName);
			convertAllTemplates(projectFolder + "/portals", projectValues, portalName);
		} catch (IllegalArgumentException e) {
			// these messages are written for the user
			throw e;
		} catch (Exception e) {
			classLogger.error("Failed to create the portal {} in project {}", Utility.cleanLogString(portalName),
					projectId, e);
			return NounMetadata.getErrorNounMessage("Unable to create portal " + portalName + " from its repository");
		}

		return NounMetadata.getSuccessNounMessage("Successfully created portal " + portalName);
	}

	/**
	 * Clones the repository with the starting code of a portal into the folder of
	 * the portals.
	 *
	 * @param projectFolder the assets folder of the project
	 * @param archetype     the web address of the repository, or the name of one of
	 *                      the SEMOSS organization on GitHub
	 * @param portalName    the name of the folder to clone it to
	 * @throws IllegalArgumentException when the project has a portal of that name,
	 *                                  or the repository cannot be cloned
	 */
	private void pullGit(String projectFolder, String archetype, String portalName) {
		String portalFolder = projectFolder + "/portals";

		File portalFolderFile = new File(portalFolder);
		if (!portalFolderFile.exists()) {
			portalFolderFile.mkdir();
		}
		File newPortal = new File(portalFolderFile, portalName);
		if (newPortal.exists()) {
			throw new IllegalArgumentException("The project already has a portal named " + portalName);
		}

		CmdExecUtil util = new CmdExecUtil(this.insight.getUser(), this.insight.getInsightId(), portalFolder);

		// a name without an address is a repository of SEMOSS on GitHub
		if (!Utility.isWebAddress(archetype)) {
			archetype = "https://github.com/semoss/" + archetype;
		}

		String answer = util.executeCommand(
				"git clone -- " + CmdExecUtil.quoteArgument(archetype) + " " + CmdExecUtil.quoteArgument(portalName));
		// a clone that fails leaves no folder, and its output says why
		if (!newPortal.isDirectory()) {
			classLogger.error("Failed to clone the repository of the portal {}: {}", Utility.cleanLogString(portalName),
					Utility.cleanLogString(answer));
			throw new IllegalArgumentException("Unable to clone the repository of portal " + portalName);
		}
	}

	/**
	 * Writes the values that the templates are filled in with to
	 * {@code portal.properties} in the folder of the portal.
	 *
	 * @param projectFolder the folder that holds the portal
	 * @param projectValues the values
	 * @param portalName    the name of the portal
	 * @throws Exception when the file cannot be written
	 */
	private void writePortalProperties(String projectFolder, Properties projectValues, String portalName)
			throws Exception {
		File file = Utility.fileInFolder(projectFolder + "/" + portalName, "portal.properties");
		try (PrintWriter pw = new PrintWriter(new FileWriter(file))) {
			projectValues.list(pw);
		}
	}

	/**
	 * Fills in the three {@code pom.xml} templates of a portal: its own, the one of
	 * the back end, and the one of the front end.
	 *
	 * @param projectFolder the folder that holds the portal
	 * @param projectValues the values to fill in
	 * @param portalName    the name of the portal
	 * @throws Exception when a template is missing or cannot be filled in
	 */
	private void convertAllTemplates(String projectFolder, Properties projectValues, String portalName)
			throws Exception {
		String portalFolder = projectFolder + "/" + portalName;
		portalFolder = portalFolder.replace("\\", "/");

		// each pom is checked to be inside the folder of the portal before it is
		// written

		// main pom
		String inputFile = "pom.xml";
		String outputFile = Utility.fileInFolder(portalFolder, "pom.xml").getPath();
		convertTemplateToProject(projectValues, portalFolder, inputFile, outputFile);

		// be pom
		String beFolder = portalFolder + "/be";
		inputFile = "pom.xml";
		outputFile = Utility.fileInFolder(portalFolder, "be/pom.xml").getPath();
		convertTemplateToProject(projectValues, beFolder, inputFile, outputFile);

		// fe pom
		String feFolder = portalFolder + "/fe";
		inputFile = "pom.xml";
		outputFile = Utility.fileInFolder(portalFolder, "fe/pom.xml").getPath();
		convertTemplateToProject(projectValues, feFolder, inputFile, outputFile);

	}

	/**
	 * Fills in one template and writes the result to a file, which can be the
	 * template itself.
	 *
	 * @param projectValues  the values to fill in
	 * @param templateDir    the folder of the template
	 * @param inputFileName  the file name of the template
	 * @param outputFileName the full path of the file to write
	 * @throws Exception when the template is missing or cannot be filled in
	 */
	private void convertTemplateToProject(Properties projectValues, String templateDir, String inputFileName,
			String outputFileName) throws Exception {
		Configuration cfg = new Configuration();

		cfg.setIncompatibleImprovements(new Version(2, 3, 20));
		cfg.setDefaultEncoding("UTF-8");
		cfg.setLocale(Locale.US);
		cfg.setTemplateExceptionHandler(TemplateExceptionHandler.RETHROW_HANDLER);
		cfg.setDirectoryForTemplateLoading(new File(templateDir));
		// a template only fills in values and creates no Java objects
		cfg.setNewBuiltinClassResolver(TemplateClassResolver.ALLOWS_NOTHING_RESOLVER);

		Template t = cfg.getTemplate(inputFileName);
		Writer out = new StringWriter();
		t.process(projectValues, out);

		String outputString = out.toString();

		// open the pom file and write it back
		try (FileWriter outputWriter = new FileWriter(new File(outputFileName))) {

			outputWriter.write(outputString);
		}
	}
}
