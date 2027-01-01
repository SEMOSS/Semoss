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
package prerna.reactor.frame.r;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.tinkerpop.gremlin.structure.Graph;
import org.apache.tinkerpop.gremlin.structure.io.IoCore;

import prerna.algorithm.api.ITableDataFrame;
import prerna.ds.TinkerFrame;
import prerna.ds.r.RSyntaxHelper;
import prerna.ds.rdbms.h2.H2Frame;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Utility;

/**
 * Copies a grid frame or a graph frame into R, as a data.table or as an igraph
 * object, and returns the name of the R variable. Any other type of frame is
 * refused.
 *
 * <p>
 * The inputs to the reactor are:
 * </p>
 * <ul>
 * <li>table name for the synchronized frame, which is optional</li>
 * <li>working directory, which is optional and only used for a graph frame, as
 * a path in the insight folder</li>
 * </ul>
 */
public class SynchronizeToRReactor extends AbstractRFrameReactor {

	private static final Logger classLogger = LogManager.getLogger(SynchronizeToRReactor.class);

	// keys used to retrieve user input
	private static final String R_DATA_TABLE_NAME = "rDataTable";
	private static final String WORKING_DIRECTORY = "Wd";

	/** A name that a variable of R can have without quotes around it. */
	private static final Pattern R_NAME = Pattern.compile("(\\p{L}|\\.(?![0-9]))[\\p{L}0-9._]*");

	// this variable is used for synchronizing from tinker
	public static final String R_GRAQH_FOLDERS = "R_GRAQH_FOLDERS";

	// counter variable will be used for assigning default r data table names
	private static final AtomicLong counter = new AtomicLong();

	public SynchronizeToRReactor() {
		this.keysToGet = new String[] { R_DATA_TABLE_NAME, WORKING_DIRECTORY };
	}

	@Override
	public NounMetadata execute() {
		// initialize the rJavaTranslator
		init();

		// get frame - we dont know what type of frame this is yet
		ITableDataFrame frame = getFrame();
		// get input
		// get the desired table name for the r data table
		String rDataTableName = getSyncedTableName();
		// need to determine the type of frame
		// synchronization method will depend on the frame type
		if (frame instanceof H2Frame) {
			synchronizeGridToR(frame, rDataTableName);
		} else if (frame instanceof TinkerFrame) {
			String wd = getWd();
			synchronizeGraphToR(frame, rDataTableName, wd);
		} else {
			throw new IllegalArgumentException("Current frame type not supported");
		}

		return new NounMetadata(rDataTableName, PixelDataType.CONST_STRING);
	}

	//////////////////////////////////////////////////////////////////////
	//////////////////////////////////////////////////////////////////////
	//////////////////////// GET PIXEL INPUT /////////////////////////////
	//////////////////////////////////////////////////////////////////////
	//////////////////////////////////////////////////////////////////////

	/**
	 * Reads the name the frame gets in R.
	 *
	 * @return the name the caller gave, or a default one
	 * @throws IllegalArgumentException when R cannot have a variable with the name
	 */
	private String getSyncedTableName() {
		// see if defined as individual key
		GenRowStruct tableNameGrs = this.store.getGenRowStruct(R_DATA_TABLE_NAME);
		if (tableNameGrs != null) {
			if (tableNameGrs.size() > 0) {
				String name = tableNameGrs.get(0).toString();
				if (!R_NAME.matcher(name).matches()) {
					throw new IllegalArgumentException("The name of a table in R starts with a letter and only has "
							+ "letters, digits, dots and underscores");
				}
				return name;
			}
		}
		return getDefaultName();
	}

	/**
	 * Makes a name for the R variable from a counter that all insights share.
	 *
	 * @return the name, such as {@code df_0}
	 */
	private String getDefaultName() {
		// TODO: need to check variable names
		// make sure default name won't override
		return "df_" + counter.getAndIncrement();
	}

	/**
	 * Finds the folder a graph is written to on its way to R. The caller can name
	 * one in the insight folder, and otherwise a new one is used.
	 *
	 * @return the full path of the folder, which is never the insight folder itself
	 */
	private String getWd() {
		// see if working directory has been defined
		GenRowStruct wdGrs = this.store.getGenRowStruct(WORKING_DIRECTORY);
		if (wdGrs != null && !wdGrs.isEmpty()) {
			String insightFolder = this.insight.getInsightFolder();
			File folder = Utility.fileInFolder(insightFolder, wdGrs.get(0).toString());
			// the graph is never written directly in the folder of the insight
			if (!folder.equals(new File(insightFolder))) {
				return folder.getPath();
			}
		}
		return getDefaultWd();
	}

	/**
	 * Makes the path of a folder with a random name in the base folder. The folder
	 * itself is not created.
	 *
	 * @return the full path
	 */
	private String getDefaultWd() {
		String baseFolder = getBaseFolder();
		String randomDir = Utility.getRandomString(22);
		String wd = baseFolder + "/" + randomDir;
		return wd;
	}

	//////////////////////////////////////////////////////////////////////
	//////////////////////////////////////////////////////////////////////
	//////////////////////// SYNCHRONIZATION METHODS /////////////////////
	//////////////////////////////////////////////////////////////////////
	//////////////////////////////////////////////////////////////////////

	/**
	 * Writes a grid frame to a temporary TSV file and loads that file into R as a
	 * data.table with the column names of the frame.
	 *
	 * @param frame          the grid frame, which must be an {@link H2Frame}
	 * @param rDataTableName the name of the variable in R
	 * @throws IllegalStateException when the frame cannot be written to the file
	 */
	private void synchronizeGridToR(ITableDataFrame frame, String rDataTableName) {
		// cast frame to an h2 frame
		H2Frame gridFrame = (H2Frame) frame;

		// note : do not use * since R will not preserve the column order
		// use the string[] of selectors to build a string with selectors
		// separated by commas
		StringBuilder selectors = new StringBuilder();
		String[] colSelectors = gridFrame.getColumnHeaders();
		for (int selectIndex = 0; selectIndex < colSelectors.length; selectIndex++) {
			// TODO: lots of assumptions around a single table
			String colSelector = colSelectors[selectIndex];
			if (colSelector.contains("__")) {
				colSelector = colSelector.split("__")[1];
				selectors.append(colSelector);
				colSelectors[selectIndex] = colSelector;
			} else {
				selectors.append(colSelector);
			}
			if (selectIndex + 1 < colSelectors.length) {
				selectors.append(", ");
			}
		}

		// we'll write to TSV and load into data.table to avoid rJava setup
		String random = Utility.getRandomString(10);
		String outputLocation = Utility.getBaseFolder().replace("\\", "/") + DIR_SEPARATOR + "R" + DIR_SEPARATOR
				+ "Temp" + DIR_SEPARATOR + "output" + random + ".tsv";
		File f = new File(Utility.normalizePath(outputLocation));
		try {
			try {
				gridFrame.getBuilder()
						.runQuery("CALL CSVWRITE('" + outputLocation + "', 'SELECT " + selectors + " FROM "
								+ gridFrame.getName()
								+ "', 'charset=UTF-8 fieldDelimiter= fieldSeparator=' || CHAR(9));");
			} catch (Exception e) {
				classLogger.error("Failed to export grid frame {} to temporary TSV {} for R synchronization.",
						gridFrame.getName(), outputLocation, e);
				throw new IllegalStateException("Could not export the frame " + gridFrame.getName() + " to R", e);
			}
			this.rJavaTranslator.executeEmptyR("library(data.table);");
			this.rJavaTranslator.executeEmptyR(rDataTableName + " <- fread(\"" + outputLocation + "\", sep=\"\t\");");
		} finally {
			f.delete();
		}
		this.rJavaTranslator.executeEmptyR("setDT(" + rDataTableName + ")");

		// the query can return the headers in upper case, so they are set to the ones
		// of the frame
		String[] currHeaders = this.rJavaTranslator.getColumns(rDataTableName);
		renameColumn(rDataTableName, currHeaders, colSelectors, false);
		storeVariable("GRID_NAME", new NounMetadata(rDataTableName, PixelDataType.CONST_STRING));
	}

	/**
	 * Writes a graph frame to a GraphML file and loads that file into R as an
	 * igraph object. The working directory of R is changed for that and set back
	 * afterwards.
	 *
	 * @param frame          the graph frame
	 * @param rDataTableName the name of the variable in R
	 * @param wd             the folder to write the file to
	 * @throws IllegalArgumentException when R does not have the igraph package
	 * @throws IllegalStateException    when the graph cannot be written or loaded
	 */
	private void synchronizeGraphToR(ITableDataFrame frame, String rDataTableName, String wd) {
		java.io.File file = new File(wd);
		String curWd = null;
		try {
			// get the current directory
			// we need to switch out of this to write the graph file
			// but want to go back to this original one
			curWd = this.rJavaTranslator.getString("getwd()");

			// create this directory
			boolean newFolder = file.mkdirs();
			String fileName = writeGraph(frame, wd);

			wd = wd.replace("\\", "/");

			// set the working directory
			this.rJavaTranslator.executeEmptyR(RSyntaxHelper.setWorkingDirectory(wd));
			// load the library
			Object ret = this.rJavaTranslator.executeR("library(\"igraph\");");
			if (ret == null) {
				new File(file, fileName).delete();
				if (newFolder) {
					file.delete();
				}
				throw new IllegalArgumentException("Package igraph could not be found!");
			}
			String loadGraphScript = rDataTableName + "<- read_graph(\"" + fileName + "\", \"graphml\");";
			classLogger.debug("Loading the graph into R with: {}", Utility.cleanLogString(loadGraphScript));
			// load the graph
			this.rJavaTranslator.executeEmptyR(loadGraphScript);
			this.rJavaTranslator.executeEmptyR(rDataTableName);

			classLogger.info("Synchronized the graph of frame {} to R as {}", frame.getName(),
					Utility.cleanLogString(rDataTableName));
			// store the graph name for future use
			storeVariable("GRAPH_NAME", new NounMetadata(rDataTableName, PixelDataType.CONST_STRING));

			// store the directories used for the iGraph
			List<String> graphLocs = new ArrayList<String>();
			if (retrieveVariable(R_GRAQH_FOLDERS) != null) {
				graphLocs = (List<String>) retrieveVariable(R_GRAQH_FOLDERS);
			}
			graphLocs.add(wd);
			storeVariable(R_GRAQH_FOLDERS, new NounMetadata(graphLocs, PixelDataType.CONST_STRING));
		} catch (IllegalArgumentException ex) {
			throw ex;
		} catch (Exception ex) {
			classLogger.error("Failed to synchronize graph frame {} to R in working directory {}.", frame.getName(),
					Utility.cleanLogString(wd), ex);
			throw new IllegalStateException("Could not load the graph " + frame.getName() + " into R", ex);
		} finally {
			// reset back to the original wd
			if (curWd != null) {
				this.rJavaTranslator.executeEmptyR(RSyntaxHelper.setWorkingDirectory(curWd));
			}
		}
	}

	/**
	 * Writes a graph frame to a new GraphML file in a folder.
	 *
	 * @param frame     the frame to write
	 * @param directory the full path of the folder, which must exist
	 * @return the name of the file without its folder, or null when the frame is
	 *         not a graph frame
	 * @throws IllegalStateException when the file cannot be written
	 */
	public String writeGraph(ITableDataFrame frame, String directory) {
		String absoluteFileName = null;
		if (frame instanceof TinkerFrame) {
			final Graph graph = ((TinkerFrame) frame).g;
			absoluteFileName = "output" + java.lang.System.currentTimeMillis() + ".xml";
			String fileName = directory + "/" + absoluteFileName;
			OutputStream os = null;
			try {
				os = new FileOutputStream(fileName);
				graph.io(IoCore.graphml()).writer().normalize(true).create().writeGraph(os, graph);
			} catch (Exception ex) {
				classLogger.error("Failed to serialize graph frame {} to GraphML file {}.", frame.getName(),
						Utility.cleanLogString(fileName), ex);
				throw new IllegalStateException("Could not write the graph " + frame.getName() + " to a file", ex);
			} finally {
				try {
					if (os != null) {
						os.close();
					}
				} catch (IOException e) {
					classLogger.error("Failed to close GraphML output stream for file {}.",
							Utility.cleanLogString(fileName), e);
				}
			}
		}
		return absoluteFileName;
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition()
				.description("Copies a grid frame or a graph frame into R and returns the name of the R variable")
				.key(R_DATA_TABLE_NAME, "The name of the variable in R. A name is made when none is given")
				.key(WORKING_DIRECTORY,
						"The folder in the insight folder that a graph frame is written to on its way to R");
	}
}
