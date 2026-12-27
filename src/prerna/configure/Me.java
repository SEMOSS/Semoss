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
package prerna.configure;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.FileReader;
import java.io.FileWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import javax.xml.XMLConstants;
import javax.xml.parsers.DocumentBuilder;
import javax.xml.parsers.DocumentBuilderFactory;
import javax.xml.transform.TransformerFactory;
import javax.xml.transform.dom.DOMSource;
import javax.xml.transform.stream.StreamResult;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.w3c.dom.Document;
import org.w3c.dom.NamedNodeMap;
import org.w3c.dom.Node;
import org.w3c.dom.NodeList;

import prerna.util.ValueUtils;

/**
 * Command line tool that configures an installed SEMOSS. It takes the SEMOSS
 * home folder and the R locations, then points RDF_Map.prop, the web.xml and
 * the Tomcat files at them.
 */
public class Me {

	private static final Logger classLogger = LogManager.getLogger(Me.class);

	/** The first port {@link #findOpenPort} tries */
	private static final int FIRST_PORT = 5355;
	private static final int PORTS_TO_TRY = 5;

	/** The operating system name, in lower case, once {@link #main} has run */
	public static String os = "";

	public static void main(String[] args) throws Exception {
		Me cm = new Me();

		// Before anything else, see what the OS is
		Me.os = System.getProperty("os.name").toLowerCase();

		if (args == null || args.length != 5) {
			throw new IllegalArgumentException(
					"Usage: java prerna.configure.Me <semoss home dir> <r home> <r library> <Location to R Library dll/so> <Location to JRI library dll/so>");
		}

		// the SEMOSS home folder, and where R and its libraries are
		String homePath = sanitizePath(args[0].replace("\\", "/"));
		String rHome = sanitizePath(args[1].replace("\\", "/"));
		String rLib = sanitizePath(args[2].replace("\\", "/"));
		String rdll = sanitizePath(args[3].replace("\\", "/"));
		String jriDll = sanitizePath(args[4].replace("\\", "/"));

		classLogger.info("Using home folder {}", homePath);

		// the port Tomcat will listen on
		String port = cm.findOpenPort();

		classLogger.info("Using port {}", port);
		// RDF Map is sitting in
		// args[0] / semosshome
		cm.changeRDFMap(homePath);

		// the web.xml is sitting in
		// args[0]/webapps/monolith/webcontent/web-inf

		cm.changeWebXML(homePath);

		// the port in Tomcat's server.xml
		cm.changeTomcatXML(homePath, port);

		cm.genOpenBrowser(homePath, port);

		cm.writeConfigureFile(homePath, port);

		cm.writePath(homePath, rHome, rdll, jriDll, rLib);

		// the library path Tomcat starts with has to include the R libraries
		cm.writeTomcatEnv(homePath, rdll, jriDll);

		classLogger.info(
				"SEMOSS configured! Run startSEMOSS.bat and point your browser to http://localhost:{}/SemossWeb/ to access SEMOSS!",
				port);
	}

	private static String sanitizePath(String inputPath) throws InvalidPathException {
		// Normalize the path to remove any ../ or ./
		String normalizedPath = Paths.get(inputPath).normalize().toString();

		// Ensure the path does not escape the intended directory
		if (normalizedPath.contains("..")) {
			throw new InvalidPathException(inputPath, "Path traversal attempt detected");
		}

		return normalizedPath.replace("\\", "/");
	}

	public void writePath(String semossHome, String rHome, String rDll, String jriDll, String rLib) {
		String fileName = semossHome + "/setPath.bat";
		try (BufferedWriter bw = new BufferedWriter(new OutputStreamWriter(new FileOutputStream(fileName)))) {
			String path = "\nset path=%path%";
			path = path + ";" + semossHome;
			path = path + ";" + rHome;
			path = path + ";" + rDll;
			path = path + ";" + jriDll;

			String rHomePath = "\nset R_HOME=" + rHome;
			String rlibPath = "\nset R_LIBS=" + rLib;
			bw.write("\necho Modifying classpath");
			bw.write(path);
			bw.write(rHomePath);
			bw.write("\necho R_HOME IS %R_HOME%");
			bw.write(rlibPath);
			bw.write("\necho R_LIBS IS %R_LIBS%");
			bw.flush();
		} catch (IOException e) {
			classLogger.error("Failed to write the R paths to {}", fileName, e);
		}
	}

	public void writeTomcatEnv(String semossHome, String rHome, String jriHome) {
		// -Djava.library.path=C:\Users\pkapaleeswaran\Documents\R\win-library\3.1\rJava\jri\x64;"C:\Program
		// Files\R\R-3.2.4revised\bin\x64"
		String fileName = semossHome + "/../tomcat/bin/" + "setenv.bat";
		try (BufferedWriter bw = new BufferedWriter(new OutputStreamWriter(new FileOutputStream(fileName)))) {
			// the Python folders come first when Python is installed
			String prefix = "";
			if (System.getenv().containsKey("PYTHONHOME")) {
				prefix += "\"%PYTHONHOME%/\";\"%PYTHONHOME%/Scripts/\";";
			} else if (System.getenv().containsKey("PYTHON_HOME")) {
				prefix += "\"%PYTHON_HOME%/\";\"%PYTHON_HOME%/Scripts/\";";
			}
			String options = "-Djava.library.path=" + prefix + "\"" + rHome + "\";\"" + jriHome + "\"";
			bw.write("set JAVA_OPTS=" + options);
			bw.flush();
		} catch (IOException e) {
			classLogger.error("Failed to write the Tomcat environment to {}", fileName, e);
		}

	}

	public void writeConfigureFile(String homePath, String port) {
		try (BufferedWriter writer = new BufferedWriter(new FileWriter(homePath + "/configured.txt"))) {
			writer.write("Port = " + port);
			writer.write("SEMOSS Web = " + "http://localhost:" + port + "/SemossWeb/");
			writer.flush();
		} catch (IOException e) {
			classLogger.error("Failed to write configured.txt in {}", homePath, e);
		}
	}

	public void changeTomcatXML(String homePath, String port) throws Exception {
		// args[0]/conf/server
		String appFile = homePath + "/../tomcat/conf/server.xml";
		classLogger.info("Configuring Tomcat in {}", appFile);

		DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
		factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
		DocumentBuilder db = factory.newDocumentBuilder();
		Document d = db.parse(appFile);
		NodeList nl = d.getElementsByTagName("Connector");

		for (int nodeIndex = 0; nodeIndex < nl.getLength(); nodeIndex++) {
			Node n = nl.item(nodeIndex);
			NamedNodeMap nnm = n.getAttributes();
			Node portNode = nnm.getNamedItem("port");
			portNode.setNodeValue(port);
		}

		writeXml(d, appFile);
	}

	/**
	 * Find the port Tomcat will listen on. This tries a few ports in a row, and
	 * asks for one on the console when all of them are taken.
	 * 
	 * @return the port
	 */
	public String findOpenPort() {
		int lastPort = FIRST_PORT + PORTS_TO_TRY - 1;
		classLogger.info("Finding an open port from {} to {}", FIRST_PORT, lastPort);
		for (int port = FIRST_PORT; port <= lastPort; port++) {
			// a port is open when a socket can listen on it
			try (ServerSocket s = new ServerSocket(port)) {
				return String.valueOf(port);
			} catch (IOException e) {
				classLogger.info("Port {} is taken: {}", port, e.getMessage());
			}
		}

		classLogger.error("Unable to find an open port. Please provide a port.");
		try (BufferedReader br = new BufferedReader(new InputStreamReader(System.in))) {
			return ValueUtils.requireNonBlank(br.readLine(), "A port is required to configure SEMOSS");
		} catch (IOException e) {
			throw new IllegalStateException("Could not read the port from the console", e);
		}
	}

	public void changeRDFMap(String homePath, String rdfHome) {
		classLogger.info("Configuring RDF Map in {}", rdfHome);

		String[] stringToReplace = { "BaseFolder", "SMSSWebWatcher_DIR", "SMSSStorageWatcher_DIR",
				"SMSSModelWatcher_DIR", "SMSSVectorWatcher_DIR", "SMSSFunctionWatcher_DIR", "SMSSGuardrailWatcher_DIR",
				"SMSSVenvWatcher_DIR", "ProjectWatcher_DIR", "INSIGHT_CACHE_DIR", "ADDITIONAL_REACTORS", "SOCIAL",
				"JobSchedulerWatcher_DIR", "EMAIL_TEMPLATES" };
		String[] stringToReplaceWith = { homePath, homePath + "/db", homePath + "/storage", homePath + "/model",
				homePath + "/vector", homePath + "/function", homePath + "/guardrail", homePath + "/venv",
				homePath + "/project", homePath + "/InsightCache", homePath + "/reactors.json",
				homePath + "/social.properties", homePath + "/rpa/json", homePath + "/emailTemplates/" };

		replaceProp(rdfHome, stringToReplace, stringToReplaceWith);
	}

	public void changeRDFMap(String homePath) {
		changeRDFMap(homePath, homePath + "/RDF_Map.prop");

	}

	public void changeJS(String homePath, String port) throws Exception {
		// args[0]/webapps/semossweb/app/app.config.js
		// args[0]/webapps/semossweb/olddev/app/scripts/config.js
		String appPath = homePath + "/../tomcat/webapps/SemossWeb/core/app.config.js";
		String altPath = appPath + "temp";

		updatePortInJsConfig(appPath, altPath, port);
		replaceFiles(appPath, altPath);

		// the embed app.config
		appPath = homePath + "/../tomcat/webapps/SemossWeb/embed/app.config.js";
		altPath = appPath + "temp";

		updatePortInJsConfig(appPath, altPath, port);

		replaceFiles(appPath, altPath);

		// the playsheet app.config
		appPath = homePath + "/../tomcat/webapps/SemossWeb/playsheet/app.config.js";
		altPath = appPath + "temp";

		updatePortInJsConfig(appPath, altPath, port);

		replaceFiles(appPath, altPath);
	}

	private void updatePortInJsConfig(String appPath, String altPath, String port) {
		classLogger.info("Configuring the port in {}", appPath);
		try (FileInputStream fis = new FileInputStream(appPath);
				InputStreamReader isr = new InputStreamReader(fis);
				BufferedReader br = new BufferedReader(isr);
				FileOutputStream fos = new FileOutputStream(altPath);
				OutputStreamWriter osw = new OutputStreamWriter(fos);
				BufferedWriter bw = new BufferedWriter(osw)) {
			String input = br.readLine();
			while (input != null) {
				if (input.contains(".constant('PORT'")) {
					input = ".constant('PORT','" + port + "')";
				}
				bw.write(input + "\n");
				input = br.readLine();
			}
			bw.flush();
		} catch (IOException e) {
			classLogger.error("Failed to write the port from {} to {}", appPath, altPath, e);
		}
	}

	/**
	 * Write a document over an XML file. It goes to a temp file first, so the file
	 * stays whole when the write fails.
	 * 
	 * @param document
	 * @param xmlFile
	 * @throws Exception
	 */
	private void writeXml(Document document, String xmlFile) throws Exception {
		String tempFile = xmlFile + "temp";
		// the JDK's own factory, since other XML libraries on the classpath do not
		// know these settings
		TransformerFactory tf = TransformerFactory.newDefaultInstance();
		tf.setFeature(XMLConstants.FEATURE_SECURE_PROCESSING, true);
		tf.setAttribute(XMLConstants.ACCESS_EXTERNAL_DTD, "");
		tf.setAttribute(XMLConstants.ACCESS_EXTERNAL_STYLESHEET, "");
		tf.newTransformer().transform(new DOMSource(document), new StreamResult(new File(tempFile)));

		replaceFiles(xmlFile, tempFile);
	}

	public void replaceFiles(String fileToReplace, String fileToReplaceWith) throws Exception {
		// delete file to replace and replace with file to be replaced
		File toRep = new File(fileToReplace);
		File tobeRep = new File(fileToReplaceWith);
		Files.move(tobeRep.toPath(), toRep.toPath(), StandardCopyOption.REPLACE_EXISTING);
	}

	private void replaceProp(String fileName, String[] keysForThingsToReplace, String[] newValuesForReplacement) {
		File file = new File(fileName);

		/*
		 * 1) Loop through the smss file and add each line as a list of strings 2) For
		 * each line, see if it starts with the key to alter 3) if yes, write out the
		 * key with the new value passed in 4) if no, just write out the line as is
		 * 
		 */
		List<String> content = new ArrayList<String>();
		try (FileReader fr = new FileReader(file); BufferedReader reader = new BufferedReader(fr)) {
			String line;
			// 1) add each line as a different string in list
			while ((line = reader.readLine()) != null) {
				content.add(line);
			}
		} catch (IOException e) {
			classLogger.error("Failed to read the properties file {}", fileName, e);
			return;
		}

		try (FileOutputStream fileOut = new FileOutputStream(file)) {
			byte[] lineBreak = "\n".getBytes();
			// 2) iterate through each line if the smss file
			for (int i = 0; i < content.size(); i++) {
				// 3) if this line starts with the key to alter
				int length = keysForThingsToReplace.length;

				boolean foundKeyToAlter = false;
				KEY_LOOP: for (int keyToAlterIndex = 0; keyToAlterIndex < length; keyToAlterIndex++) {
					String keyToAlter = keysForThingsToReplace[keyToAlterIndex];
					if (content.get(i).contains(keyToAlter)) {
						// create new line to write using the key and the new value
						String newKeyValue = keyToAlter + "\t" + newValuesForReplacement[keyToAlterIndex];
						fileOut.write(newKeyValue.getBytes());
						foundKeyToAlter = true;
						break KEY_LOOP;
					}
				}

				// 4) if it doesn't, just write the next line as is
				if (!foundKeyToAlter) {
					byte[] contentInBytes = content.get(i).getBytes();
					fileOut.write(contentInBytes);
				}
				// after each line, write a line break into the file
				fileOut.write(lineBreak);
			}
		} catch (IOException e) {
			classLogger.error("Failed to write the properties file {}", fileName, e);
		}
	}

	public void changeWebXML(String homePath) throws Exception {
		// the web.xml is sitting in
		// args[0]/webapps/monolith/webcontent/web-inf

		Map<String, String> thingsToWatch = new HashMap<>();
		thingsToWatch.put("file-upload", homePath + "/upload");
		thingsToWatch.put("temp-file-upload", homePath + "/upload");
		thingsToWatch.put("RDF-MAP", homePath + "/RDF_Map.prop");

		DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
		factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
		DocumentBuilder db = factory.newDocumentBuilder();
		String appFile = homePath + "/../tomcat/webapps/Monolith/WEB-INF/web.xml";
		classLogger.info("Configuring web.xml in {}", appFile);
		Document d = db.parse(appFile);
		NodeList nl = d.getElementsByTagName("context-param");
		for (int nodeIndex = 0; nodeIndex < nl.getLength(); nodeIndex++) {
			Node n = nl.item(nodeIndex);
			NodeList cl = n.getChildNodes();
			for (int childIndex = 0; childIndex < cl.getLength(); childIndex++) {
				Node c = cl.item(childIndex);
				// a context-param holds a name and then its value. The value is two nodes on,
				// because the whitespace between them is a node too
				if (thingsToWatch.containsKey(c.getTextContent())) {
					Node repNode = cl.item(childIndex + 2);
					repNode.setTextContent("" + thingsToWatch.get(c.getTextContent()));
				}
			}
		}

		writeXml(d, appFile);
	}

	private void genOpenBrowser(String homePath, String port) throws Exception {
		String browserBat = homePath + "/config/openBrowser.bat";

		try (BufferedWriter writer = new BufferedWriter(new OutputStreamWriter(new FileOutputStream(browserBat)))) {
			writer.write("ECHO Opening browser to http://localhost:" + port + "/SemossWeb/ to access SEMOSS...");
			writer.write("\n\n");
			writer.write("ECHO OFF\n\n");
			writer.write("IF EXIST \"C:\\Program Files (x86)\\Google\\Chrome\\Application\\chrome.exe\" (");
			writer.write("  START \"Chrome\" chrome --new-window \"http://localhost:" + port + "/SemossWeb/\"");
			writer.write("			) ELSE (");
			writer.write("  START \"\" \"http://localhost:" + port + "/SemossWeb/\"");
			writer.write(")");
			writer.flush();
		}
	}
}
