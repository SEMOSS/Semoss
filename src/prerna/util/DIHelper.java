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
package prerna.util;

import java.awt.Color;
import java.awt.Shape;
import java.awt.geom.Ellipse2D;
import java.awt.geom.GeneralPath;
import java.awt.geom.Rectangle2D;
import java.io.FileInputStream;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Hashtable;
import java.util.List;
import java.util.Properties;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import javax.swing.JList;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.engine.api.IDatabaseEngine;
import prerna.security.SecretRedactor;
import prerna.security.SensitiveKeys;

/**
 * DIHelper holds the RDF_Map settings, the smss paths and ids of the engines
 * and projects a server has registered, and the values the desktop tools keep
 * in memory. Only {@code prerna.util} reaches it directly; every other caller
 * goes through {@link Utility#getDIHelperProperty(String)} or
 * {@link InternalUtility}.
 */
final class DIHelper {

	private static final Logger classLogger = LogManager.getLogger(DIHelper.class);

	// Only these keywords will trigger masking
	// @formatter:off
	private static final List<String> SENSITIVE_KEYWORDS = Arrays.asList(
			"KEYSTORE", 
			"PASSWORD", 
			"SECRET", 
			"TOKEN",
			"CONN_STRING",
			"AZURE_AUTHENTICATE_MODE",
			"AZURE_KEYVAULT_NAME",
			"AZURE_CLIENT_ID",
			"AZURE_CLIENT_SECRET",
			"AZURE_TENANT_ID",
			"VAULT_ADDR",
			"VAULT_TOKEN",
			"AWS_SECRETS_MANAGER_REGION",
			"AWS_SECRETS_MANAGER_ENDPOINT",
			"AWS_SECRETS_MANAGER_ACCESS_KEY",
			"AWS_SECRETS_MANAGER_SECRET_KEY",
			"AWS_SECRETS_MANAGER_SESSION_TOKEN",
			"AWS_SECRETS_MANAGER_KMS_KEY_ID",
			"PM_SEMOSS_EXECUTE_SQL_ENCRYPTION_PASSWORD"
		);
	// @formatter:on

	// the singleton
	private static volatile DIHelper helper = null;

	private String rdfMapFileLocation = null;

	// core properties file
	private Properties coreProp = null;
	private Properties engineProp = null;
	private Properties projectProp = null;

	// Hashtable of local properties
	// will have the following keys
	// Perspective -<Hashtable of questions and identifier> - Possibly change this
	// over to vector
	// Question-ID Key
	private Hashtable<String, Object> localProp = new Hashtable<>();

//	// localprop for engine
//	private Hashtable<String, Object> engineLocalProp = new Hashtable<>();

	/**
	 * Constructor for DIHelper.
	 */
	private DIHelper() {
		// do nothing
	}

	/**
	 * Set up shapes, colors, and layouts. Put properties for each in a hashtable of
	 * local properties.
	 * 
	 * @return DIHelper Properties.
	 */
	public static DIHelper getInstance() {
		if (helper != null) {
			return helper;
		}

		synchronized (DIHelper.class) {
			if (helper != null) {
				return helper;
			}

			if (helper == null) {
				helper = new DIHelper();
				helper.coreProp = new Properties();
				helper.engineProp = new Properties();
				helper.projectProp = new Properties();

				Ellipse2D.Double circle = new Ellipse2D.Double(-6, -6, 12, 12);

				Rectangle2D.Double square = new Rectangle2D.Double(-6, -6, 12, 12);

				Shape triangle = helper.createUpTriangle(6);
				Shape star = helper.createStar();
				Shape rhom = helper.createRhombus(7);
				Shape hex = helper.createHex(7);
				Shape pent = helper.createPent(7);

				helper.localProp.put(Constants.SQUARE, square);
				helper.localProp.put(Constants.CIRCLE, circle);
				helper.localProp.put(Constants.TRIANGLE, triangle);
				helper.localProp.put(Constants.STAR, star);
				helper.localProp.put(Constants.DIAMOND, rhom);
				helper.localProp.put(Constants.HEXAGON, hex);
				helper.localProp.put(Constants.PENTAGON, pent);

				Shape squareL = new Rectangle2D.Double(0, 0, 40, 40);
				// Shape circleL = new Ellipse2D.Double(0, 0, 13, 13);
				Shape circleL = new Ellipse2D.Double(0, 0, 20, 20);
				Shape triangleL = helper.createUpTriangleL();
				Shape starL = helper.createStarL();
				Shape rhomL = helper.createRhombusL();
				Shape pentL = helper.createPentL();
				Shape hexL = helper.createHexL();

				helper.localProp.put(Constants.SQUARE + Constants.LEGEND, squareL);
				helper.localProp.put(Constants.CIRCLE + Constants.LEGEND, circleL);
				helper.localProp.put(Constants.TRIANGLE + Constants.LEGEND, triangleL);
				helper.localProp.put(Constants.STAR + Constants.LEGEND, starL);
				helper.localProp.put(Constants.HEXAGON + Constants.LEGEND, hex);
				helper.localProp.put(Constants.DIAMOND + Constants.LEGEND, rhomL);
				helper.localProp.put(Constants.PENTAGON + Constants.LEGEND, pentL);
				helper.localProp.put(Constants.HEXAGON + Constants.LEGEND, hexL);

				Color blue = new Color(31, 119, 180);
				Color green = new Color(44, 160, 44);
				Color red = new Color(214, 39, 40);
				Color brown = new Color(143, 99, 42);
				Color yellow = new Color(254, 208, 2);
				Color orange = new Color(255, 127, 14);
				Color purple = new Color(148, 103, 189);
				Color aqua = new Color(23, 190, 207);
				Color pink = new Color(241, 47, 158);
				Color black = new Color(3, 3, 3);
				Color darkGray = new Color(105, 105, 105);
				Color lightGray = new Color(209, 209, 209);
				Color cyan = new Color(0, 255, 255);

				helper.localProp.put(Constants.BLUE, blue);
				helper.localProp.put(Constants.GREEN, green);
				helper.localProp.put(Constants.RED, red);
				helper.localProp.put(Constants.BROWN, brown);
				helper.localProp.put(Constants.MAGENTA, pink);
				helper.localProp.put(Constants.YELLOW, yellow);
				helper.localProp.put(Constants.ORANGE, orange);
				helper.localProp.put(Constants.PURPLE, purple);
				helper.localProp.put(Constants.AQUA, aqua);
				helper.localProp.put(Constants.BLACK, black);
				helper.localProp.put(Constants.DARK_GRAY, darkGray);
				helper.localProp.put(Constants.LIGHT_GRAY, lightGray);
				helper.localProp.put(Constants.CYAN, cyan);

				/*
				 * MOVED TO GraphPlaySheet
				 */
				// put all the layouts as well
//				helper.localProp.put(Constants.FR, FRLayout.class);
//				helper.localProp.put(Constants.KK, KKLayout.class);
//				helper.localProp.put(Constants.ISO, ISOMLayout.class);
//				helper.localProp.put(Constants.SPRING, SpringLayout.class);
//				helper.localProp.put(Constants.CIRCLE_LAYOUT, CircleLayout.class);
//				helper.localProp.put(Constants.RADIAL_TREE_LAYOUT, RadialTreeLayout.class);
//				helper.localProp.put(Constants.TREE_LAYOUT, TreeLayout.class);
//				helper.localProp.put(Constants.BALLOON_LAYOUT, BalloonLayout.class);
			}
		}

		return helper;
	}

	/**
	 * Gets core properties.
	 * 
	 * @return Properties List of core properties.
	 */
	public Properties getCoreProp() {
		return coreProp;
	}

	/**
	 * Sets core properties from list.
	 * 
	 * @param coreProp Properties Obtained list of core properties.
	 */
	public void setCoreProp(Properties coreProp) {
		this.coreProp = coreProp;
	}

	/**
	 * Retrieves properties from hashtable.
	 * 
	 * @param String Key used to retrieve properties
	 * 
	 * @return Property name
	 */
	public String getProperty(String name) {
		if (this.coreProp == null) {
			return null;
		}

		String retValue = this.coreProp.getProperty(name);
		if (retValue != null) {
			return retValue;
		}

		// this below is legacy code ...
		// can just return the retValue even if null
		{
			JList list = (JList) DIHelper.getInstance().getLocalProp(Constants.REPO_LIST);
			if (list != null) {
				// get the selected repository
				Object[] repos = list.getSelectedValues();
				if (repos != null && repos.length > 0) {
					IDatabaseEngine engine = (IDatabaseEngine) DIHelper.getInstance().getLocalProp(repos[0] + "");
					// logger.info("Engine is " + engine.getEngineId() +
					// Utility.cleanLogString(name));
					retValue = engine.getProperty(name);
					// logger.info("RetName " + retName);
				}
			}
			return retValue;
		}
	}

	/**
	 * Puts properties in the core property hashtable.
	 * 
	 * @param name  String Hash key.
	 * @param value String Value mapped to specific key.
	 */
	public void putProperty(String name, String value) {
		coreProp.put(name, value);
	}

	/**
	 * Creates a star shape.
	 * 
	 * @return Star
	 */
	public Shape createStar() {
		double x = .5;
		double points[][] = { { 0 * x, -15 * x }, { 4.5 * x, -5 * x }, { 14.5 * x, -5 * x }, { 7.5 * x, 3 * x },
				{ 10.5 * x, 13 * x }, { 0 * x, 7 * x }, { -10.5 * x, 13 * x }, { -7.5 * x, 3 * x },
				{ -14.5 * x, -5 * x }, { -4.5 * x, -5 * x }, { 0, -15 * x } };
		final GeneralPath star = new GeneralPath();
		star.moveTo(points[0][0], points[0][1]);

		for (int k = 1; k < points.length; k++) {
			star.lineTo(points[k][0], points[k][1]);
		}

		star.closePath();
		return star;
	}

	/**
	 * Creates a star shape for the legend.
	 * 
	 * @return Star
	 */
	public Shape createStarL() {
		// double points[][] = {{7.5,0} ,{9,5} ,{14.5, 5}, {11, 9}, {12.5, 14}, {7.2,
		// 10.5}, {2.2, 14}, {3.5, 9}, {0,5}, {5, 5}, {7.5, 0}};
		double points[][] = { { 10, 0 }, { 13, 6.66 }, { 20, 6.66 }, { 14.66, 12 }, { 16.66, 18.66 }, { 10, 14 },
				{ 3.33, 18.66 }, { 5.33, 12 }, { 0, 6.66 }, { 7, 6.66 }, { 10, 0 } };

		final GeneralPath star = new GeneralPath();
		star.moveTo(points[0][0], points[0][1]);

		for (int k = 1; k < points.length; k++) {
			star.lineTo(points[k][0], points[k][1]);
		}

		star.closePath();
		return star;
	}

	/**
	 * Creates a hexagon shape.
	 * 
	 * @param Specifies start position (X-coordinate) for drawing the hexagon.
	 * 
	 * @return Hexagon
	 */
	public Shape createHex(final double s) {
		GeneralPath hexagon = new GeneralPath();
		hexagon.moveTo(s, 0);
		for (int i = 0; i < 6; i++) {
			hexagon.lineTo((float) Math.cos(i * Math.PI / 3) * s, (float) Math.sin(i * Math.PI / 3) * s);
		}
		hexagon.closePath();
		return hexagon;
	}

	/**
	 * Creates a hexagon shape for the legend
	 * 
	 * @return Hexagon
	 */
	public Shape createHexL() {
		double points[][] = { { 20, 10 }, { 15, 0 }, { 5, 0 }, { 0, 10 }, { 5, 20 }, { 15, 20 } };

		final GeneralPath pent = new GeneralPath();
		pent.moveTo(points[0][0], points[0][1]);

		for (int k = 1; k < points.length; k++) {
			pent.lineTo(points[k][0], points[k][1]);
		}

		pent.closePath();
		return pent;
	}

	/**
	 * Creates a pentagon shape.
	 * 
	 * @param Specifies start position (X-coordinate) for drawing the pentagon
	 * 
	 * @return Pentagon
	 */
	public Shape createPent(final double s) {
		GeneralPath hexagon = new GeneralPath();
		hexagon.moveTo((float) Math.cos(Math.PI / 10) * s, (float) Math.sin(Math.PI / 10) * (-s));
		for (int i = 0; i < 5; i++) {
			hexagon.lineTo((float) Math.cos(i * 2 * Math.PI / 5 + Math.PI / 10) * s,
					(float) Math.sin(i * 2 * Math.PI / 5 + Math.PI / 10) * (-s));
		}
		hexagon.closePath();
		return hexagon;
	}

	/**
	 * Creates a pentagon shape for the legend.
	 * 
	 * @return Pentagon
	 */
	public Shape createPentL() {
		double points[][] = { { 10, 0 }, { 19.510565163, 6.90983005625 }, { 15.8778525229, 18.0901699437 },
				{ 4.12214747708, 18.0901699437 }, { 0.48943483704, 6.90983005625 } };

		final GeneralPath pent = new GeneralPath();
		pent.moveTo(points[0][0], points[0][1]);

		for (int k = 1; k < points.length; k++) {
			pent.lineTo(points[k][0], points[k][1]);
		}

		pent.closePath();
		return pent;
	}

	/**
	 * Creates a rhombus shape.
	 * 
	 * @param Specifies start position (X-coordinate) for drawing the rhombus
	 * 
	 * @return Rhombus
	 */
	public Shape createRhombus(final double s) {
		double points[][] = { { 0, -s }, { -s, 0 }, { 0, s }, { s, 0 }, };
		final GeneralPath r = new GeneralPath();
		r.moveTo(points[0][0], points[0][1]);

		for (int k = 1; k < points.length; k++) {
			r.lineTo(points[k][0], points[k][1]);
		}

		r.closePath();
		return r;
	}

	/**
	 * Creates a rhombus shape for the legend.
	 * 
	 * @return Rhombus
	 */
	public Shape createRhombusL() {
		double points2[][] = { { 10, 0 }, { 0, 10 }, { 10, 20 }, { 20, 10 }, };
		final GeneralPath r = new GeneralPath(); // rhombus
		r.moveTo(points2[0][0], points2[0][1]);

		for (int k = 1; k < points2.length; k++) {
			r.lineTo(points2[k][0], points2[k][1]);
		}

		r.closePath();
		return r;
	}

	/**
	 * Creates a triangle.
	 * 
	 * @param Specifies start position (X-coordinate) for drawing the triangle.
	 * 
	 * @return Triangle
	 */
	public Shape createUpTriangle(final double s) {
		final GeneralPath p0 = new GeneralPath();
		p0.moveTo(0, -s);
		p0.lineTo(s, s);
		p0.lineTo(-s, s);
		p0.closePath();
		return p0;
	}

	/**
	 * Creates a triangle for the legend.
	 * 
	 * @return Triangle
	 */
	public Shape createUpTriangleL() {
		GeneralPath p0 = new GeneralPath(); // triangle

		p0.moveTo(10, 0);
		p0.lineTo(20, 20);
		p0.lineTo(0, 20);
		p0.closePath();
		return p0;
	}

	/**
	 * Retrieves local properties from the hashtable.
	 * 
	 * @param Key to the hashtable
	 * 
	 * @return Property mapped to a specific key
	 */
	public Object getLocalProp(String key) {
		return localProp.get(key);

//		if(localProp.containsKey(key)) {
//			return localProp.get(key);
//		} else {
//			return engineLocalProp.get(key);
//		}
	}

	/**
	 * Puts local properties into a hashtable.
	 * 
	 * @param Property,  serves as the hashtable key.
	 * @param Identifier for a given property.
	 */
	public void setLocalProperty(String property, Object value) {
		localProp.put(property, value);
	}

	public void removeLocalProperty(String property) {
		localProp.remove(property);
	}

//	/**
//	 * Get the ID for a specific question.
//	 * @param String		Question.
//
//	 * @return String		ID. */
//	public String getIDForQuestion(String question) {
//		return (String)engineLocalProp.get(question);
//	}

	/**
	 * Loads the settings of an RDF_Map file in place of the current ones, and
	 * records its secrets, so error text and the logs never show them.
	 *
	 * @param fileName the path of the file
	 */
	public void loadCoreProp(String fileName) {
		this.rdfMapFileLocation = fileName;
		coreProp = new Properties();
		try (FileInputStream fileIn = new FileInputStream(Utility.normalizePath(fileName))) {
			coreProp.load(fileIn);
			coreProp.put(Constants.DIHELPER_PROP_FILE_LOCATION, fileName);
		} catch (FileNotFoundException e) {
			classLogger.error("Failed to load DIHelper core properties file '{}'. File was not found.", fileName, e);
		} catch (IOException e) {
			classLogger.error("Failed to read DIHelper core properties file '{}'.", fileName, e);
		}
		SecretRedactor.recordSecrets(fileName, coreProp);
	}

	public void reload() {
		DIHelper.getInstance().loadCoreProp(rdfMapFileLocation);
	}

	public String getRDFMapFileLocation() {
		return this.rdfMapFileLocation;
	}

	public Properties getEngineProp() {
		return this.engineProp;
	}

	public void setEngineProperty(Object key, Object value) {
		this.engineProp.put(key, value);
	}

	public Object getEngineProperty(Object key) {
		return this.engineProp.get(key);
	}

	public Object removeEngineProperty(Object key) {
		return this.engineProp.remove(key);
	}

	public Properties getProjectProp() {
		return this.projectProp;
	}

	public void setProjectProperty(Object key, Object value) {
		this.projectProp.put(key, value);
	}

	public Object getProjectProperty(Object key) {
		return this.projectProp.get(key);
	}

	public Object removeProjectProperty(Object key) {
		return this.projectProp.remove(key);
	}

	/**
	 * 
	 * @return
	 * @throws IOException
	 */
	public StringBuilder getConcealedRDFMapContents() throws IOException {
		StringBuilder concealedRDFMapContents = new StringBuilder();
		List<String> linesinFile = Files.readAllLines(Paths.get(this.rdfMapFileLocation));
		for (String line : linesinFile) {
			String trimmed = line.trim();
			// keep comments/empty lines as-is
			if (trimmed.isEmpty() || trimmed.startsWith("#")) {
				concealedRDFMapContents.append(line).append(System.lineSeparator());
				continue;
			}
			// regex: key + spaces + value
			Matcher matcher = Pattern.compile("^(\\S+)(\\s+)(.*)$").matcher(line);
			if (matcher.find()) {
				String key = matcher.group(1);
				String spaces = matcher.group(2);
				String value = matcher.group(3);

				// Mask if the KEY contains sensitive keywords
				String maskedValue = containsSensitiveKey(key) ? Constants.SENSITIVE_INFO_MASK : value;
				concealedRDFMapContents.append(key).append(spaces).append(maskedValue).append(System.lineSeparator());
			} else {
				// fallback: append as-is
				concealedRDFMapContents.append(line).append(System.lineSeparator());
			}
		}
		return concealedRDFMapContents;
	}

	/**
	 * Whether an RDF_Map value is hidden in the RDF_Map editor: the secret keys
	 * every setting shares, plus the RDF_Map settings listed here.
	 *
	 * @param key the RDF_Map key
	 * @return true when the value is masked
	 */
	static boolean containsSensitiveKey(String key) {
		return SENSITIVE_KEYWORDS.contains(key.toUpperCase()) || SensitiveKeys.isSensitiveKey(key);
	}
}
