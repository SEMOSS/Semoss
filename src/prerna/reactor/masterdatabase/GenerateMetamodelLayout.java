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
package prerna.reactor.masterdatabase;

import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.function.ToDoubleFunction;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;

import prerna.engine.impl.AbstractDatabaseEngine;
import prerna.engine.impl.owl.OWLEngineFactory;
import prerna.engine.impl.owl.ReadOnlyOWLEngine;
import prerna.engine.impl.rdf.RDFFileRDF4JEngine;
import prerna.util.Constants;
import prerna.util.Utility;
import prerna.util.layout.PackedGraphLayout;
import prerna.util.layout.PackedGraphLayout.Box;
import prerna.util.layout.PackedGraphLayout.Link;
import prerna.util.layout.PackedGraphLayout.Position;
import prerna.util.layout.PackedGraphLayout.Spacing;

/**
 * Lays out metamodels for the metamodel page: the {@code top} and {@code left}
 * of each table, by name, in page pixels. Each table is a box about the size
 * the page draws it, wider for a long name and taller for each column, and
 * {@link PackedGraphLayout} places the boxes: each group of joined tables with
 * a force layout of its own, the groups packed together, and the tables without
 * a join in columns below them, by name.
 */
public class GenerateMetamodelLayout {

	private static final Logger classLogger = LogManager.getLogger(GenerateMetamodelLayout.class);

	private static final Gson PRETTY_GSON = new GsonBuilder().setPrettyPrinting().create();

	/*
	 * Roughly the size a table is drawn at on the metamodel page: at least this
	 * wide, wider when a name needs it, and a header with a row for each column
	 */
	private static final double TABLE_WIDTH_PX = 320;
	private static final double TABLE_HEADER_PX = 50;
	private static final double TABLE_ROW_PX = 54;
	/** About how wide one character of a table or column name is drawn */
	private static final double NAME_CHAR_PX = 8;
	/**
	 * The width of a table's header besides its name: its icon, button and padding
	 */
	private static final double HEADER_EXTRA_PX = 100;
	/**
	 * The width of a column's row besides its name: its icons, buttons and padding
	 */
	private static final double ROW_EXTRA_PX = 160;
	/** The space kept between two tables */
	private static final double TABLE_GAP_PX = 60;
	/**
	 * The space kept between two groups of joined tables, and above the tables
	 * without a join
	 */
	private static final double GROUP_GAP_PX = 200;
	/**
	 * How far apart, in tables of the median size with their gap, the force layout
	 * places joined tables across and down. Down is the smaller, since tables that
	 * overlap are moved down just far enough to clear each other.
	 */
	private static final double SPREAD_X = 1.2;
	private static final double SPREAD_Y = 0.8;
	/** The width to height ratio the groups of joined tables are packed to */
	private static final double ASPECT = 16.0 / 9.0;
	/**
	 * Above this many tables a group is snapped to a grid, rather than separated by
	 * comparing its tables pair by pair
	 */
	private static final int GRID_THRESHOLD = 2_500;

	/**
	 * Not used, because every method of this class is static.
	 */
	private GenerateMetamodelLayout() {
	}

	/**
	 * Lays out a database's metamodel from its OWL file and writes the positions
	 * beside the OWL, as {@link AbstractDatabaseEngine#OWL_POSITION_FILENAME}. A
	 * failure is logged, and the positions are written only once the layout has
	 * finished.
	 *
	 * @param engineId   the database, for the OWL engine's name and the logs
	 * @param engineName the database's name, for reading its OWL
	 * @param owlF       the database's OWL file
	 */
	static void generateLayout(String engineId, String engineName, File owlF) {
		Map<String, Map<String, Double>> positionMap = null;
		// the owl is stored as an RDF/XML file
		try (RDFFileRDF4JEngine rfse = new RDFFileRDF4JEngine()) {
			rfse.setBasic(true);
			Properties owlSmss = new Properties();
			owlSmss.put(Constants.RDF_FILE_PATH, owlF.getAbsolutePath());
			owlSmss.put(Constants.ENGINE, engineId + "_" + Constants.OWL_ENGINE_SUFFIX);
			rfse.open(owlSmss);
			// we create the meta helper to facilitate querying the engine OWL
			ReadOnlyOWLEngine owlReader = new OWLEngineFactory(rfse, null, engineId, engineName).getReadOWL();

			long startTimer = System.currentTimeMillis();

			// Each concept is a table, drawn with a row for itself and one for each of
			// its properties
			List<Box> tables = new ArrayList<>();
			for (String concept : owlReader.getPhysicalConcepts()) {
				String tableName = Utility.getInstanceName(concept);
				List<String> rows = new ArrayList<>();
				rows.add(tableName);
				for (String property : owlReader.getPropertyUris4PhysicalUri(concept)) {
					rows.add(Utility.getClassName(property));
				}
				tables.add(tableBox(tableName, rows));
			}
			List<Link> joins = new ArrayList<>();
			for (String[] relation : owlReader.getPhysicalRelationships()) {
				String start = Utility.getInstanceName(relation[0]);
				String end = Utility.getInstanceName(relation[1]);
				joins.add(new Link(Utility.getInstanceName(relation[2]) + "-" + start + "-" + end, start, end));
			}
			positionMap = layOut(tables, joins);

			long endTimer = System.currentTimeMillis();
			classLogger.info("Laid out the metamodel of database {} in {} ms", Utility.cleanLogString(engineId),
					endTimer - startTimer);
		} catch (Exception e) {
			classLogger.error("Failed to lay out the metamodel of database {} from its OWL",
					Utility.cleanLogString(engineId), e);
		}
		if (positionMap == null) {
			return;
		}

		// write the positions beside the owl
		File positionFile = new File(owlF.getParentFile(), AbstractDatabaseEngine.OWL_POSITION_FILENAME);
		try (FileWriter writer = new FileWriter(positionFile)) {
			writer.write(PRETTY_GSON.toJson(positionMap));
		} catch (IOException e) {
			classLogger.error("Failed to write the metamodel positions of database {} to {}",
					Utility.cleanLogString(engineId), positionFile.getAbsolutePath(), e);
		}
	}

	// for owl metamodel reactor

	/**
	 * Lays out a metamodel given as concepts with their properties, and the joins
	 * between them. Each concept is drawn with a row for itself and one for each
	 * property.
	 *
	 * @param databaseTables each concept's properties, by concept name
	 * @param databaseJoins  each join, with its {@code source} and {@code target}
	 *                       concepts and its {@code rel} name
	 * @return the {@code top} and {@code left} of each concept, by name
	 */
	public static Map<String, Map<String, Double>> generateOWLMetamodelLayout(
			Map<String, Collection<String>> databaseTables, List<Map<String, String>> databaseJoins) {
		List<Box> tables = new ArrayList<>(databaseTables.size());
		databaseTables.forEach((concept, properties) -> tables.add(tableBox(concept, withOwnRow(concept, properties))));
		List<Link> joins = new ArrayList<>(databaseJoins.size());
		for (Map<String, String> join : databaseJoins) {
			String start = join.get("source");
			String end = join.get("target");
			joins.add(new Link(join.get("rel") + "-" + start + "-" + end, start, end));
		}
		return layOut(tables, joins);
	}

	// for graph metamodel reactors

	/**
	 * Lays out the metamodel of a graph database. Each node type is drawn with a
	 * row for itself and one for each property.
	 *
	 * @param graphMap the {@code nodes}, each node's properties by name, and the
	 *                 {@code edges}, each edge's from and to node by name
	 * @return the {@code top} and {@code left} of each node, by name
	 */
	public static Map<String, Map<String, Double>> generateMetamodelLayoutForGraphDBs(Map<String, Object> graphMap) {
		List<Box> tables = new ArrayList<>();
		if (graphMap.get("nodes") instanceof Map<?, ?> nodeMap) {
			nodeMap.forEach((node, properties) -> {
				String name = String.valueOf(node);
				List<String> propertyNames = new ArrayList<>();
				if (properties instanceof Map<?, ?> propertyMap) {
					for (Object property : propertyMap.keySet()) {
						propertyNames.add(String.valueOf(property));
					}
				}
				tables.add(tableBox(name, withOwnRow(name, propertyNames)));
			});
		}
		List<Link> joins = new ArrayList<>();
		if (graphMap.get("edges") instanceof Map<?, ?> relationshipMap) {
			relationshipMap.forEach((edgeName, fromAndTo) -> {
				// Each edge names the node it comes from, then the node it goes to
				if (fromAndTo instanceof List<?> ends && ends.size() >= 2) {
					String start = String.valueOf(ends.get(0));
					String end = String.valueOf(ends.get(1));
					joins.add(new Link(edgeName + "-" + start + "-" + end, start, end));
				}
			});
		}
		return layOut(tables, joins);
	}

	// for external jdbc schema reactor

	/**
	 * Lays out every table of an external database's schema, read through JDBC.
	 * Each table is drawn with a row for each column. A table or a foreign key
	 * listed twice is laid out once.
	 *
	 * @param databaseTables each table, with its {@code table} name and
	 *                       {@code columns}
	 * @param databaseJoins  each foreign key, with its {@code fromTable},
	 *                       {@code fromCol}, {@code toTable} and {@code toCol}
	 * @return the {@code top} and {@code left} of each table, by name
	 */
	public static Map<String, Map<String, Double>> generateMetamodelLayoutForExternal(
			List<Map<String, Object>> databaseTables, List<Map<String, String>> databaseJoins) {
		List<Box> tables = new ArrayList<>(databaseTables.size());
		Set<String> tableNames = new HashSet<>();
		for (Map<String, Object> table : databaseTables) {
			Box box = externalTableBox(table);
			// Keep only the first table with a name, since a name has one position
			if (!tableNames.add(box.id())) {
				classLogger.warn("Table {} is listed more than once, so the metamodel layout places it once",
						Utility.cleanLogString(box.id()));
				continue;
			}
			tables.add(box);
		}
		List<Link> joins = new ArrayList<>(databaseJoins.size());
		Set<String> joinIds = new HashSet<>();
		for (Map<String, String> join : databaseJoins) {
			String start = join.get("fromTable");
			String end = join.get("toTable");
			// The id names both columns and both tables, so a foreign key that is listed
			// twice gets the same id
			String joinId = join.get("fromCol") + "_" + join.get("toCol") + "-" + start + "-" + end;
			if (!joinIds.add(joinId)) {
				classLogger.warn("Foreign key {} is listed more than once, so the metamodel layout draws it once",
						Utility.cleanLogString(joinId));
				continue;
			}
			joins.add(new Link(joinId, start, end));
		}
		return layOut(tables, joins);
	}

	/**
	 * The positions of a database's tables after a schema sync. A table with a
	 * saved position keeps it, so the layout the user arranged stays as it is. When
	 * no table has one, every table is laid out; otherwise only the new tables are
	 * placed, in rows below the saved ones, and no layout runs.
	 *
	 * @param databaseTables each table, with its {@code table} name and
	 *                       {@code columns}
	 * @param databaseJoins  the joins between the tables
	 * @param savedPositions the saved {@code top} and {@code left} of each table,
	 *                       by name, or null for none
	 * @return the {@code top} and {@code left} of each table, by name
	 */
	public static Map<String, Map<String, Double>> generateMetamodelLayoutForExternal(
			List<Map<String, Object>> databaseTables, List<Map<String, String>> databaseJoins,
			Map<String, Object> savedPositions) {
		Map<String, Map<String, Double>> positions = new HashMap<>();
		List<Map<String, Object>> newTables = new ArrayList<>();
		double left = Double.MAX_VALUE;
		double bottom = 0;
		for (Map<String, Object> table : databaseTables) {
			String tableName = (String) table.get("table");
			Map<String, Double> saved = savedPosition(savedPositions == null ? null : savedPositions.get(tableName));
			if (saved == null) {
				newTables.add(table);
				continue;
			}
			positions.put(tableName, saved);
			left = Math.min(left, saved.get("left"));
			bottom = Math.max(bottom, saved.get("top") + externalTableBox(table).height());
		}
		if (positions.isEmpty()) {
			return generateMetamodelLayoutForExternal(databaseTables, databaseJoins);
		}

		// new tables go in rows below the saved ones, in a roughly square grid
		int perRow = Math.max(1, (int) Math.ceil(Math.sqrt(newTables.size())));
		double x = left;
		double y = bottom + TABLE_GAP_PX;
		double rowHeight = 0;
		int inRow = 0;
		for (Map<String, Object> table : newTables) {
			if (inRow == perRow) {
				x = left;
				y += rowHeight + TABLE_GAP_PX;
				rowHeight = 0;
				inRow = 0;
			}
			Box box = externalTableBox(table);
			positions.put(box.id(), pagePosition(new Position(x, y)));
			rowHeight = Math.max(rowHeight, box.height());
			x += box.width() + TABLE_GAP_PX;
			inRow++;
		}
		return positions;
	}

	/**
	 * A saved position, read from the map of {@code top} and {@code left} the page
	 * saves.
	 *
	 * @param value the saved entry for a table
	 * @return the position, or null when it is missing or not a pair of numbers
	 */
	private static Map<String, Double> savedPosition(Object value) {
		if (!(value instanceof Map<?, ?> saved)) {
			return null;
		}
		Double top = toDouble(saved.get("top"));
		Double left = toDouble(saved.get("left"));
		if (top == null || left == null) {
			return null;
		}
		Map<String, Double> position = new HashMap<>();
		position.put("top", top);
		position.put("left", left);
		return position;
	}

	/**
	 * A saved coordinate as a number. The local master database returns numbers,
	 * and a cached map can hold them as text.
	 *
	 * @param value the saved coordinate
	 * @return the number, or null when it is missing or not a number
	 */
	private static Double toDouble(Object value) {
		if (value instanceof Number number) {
			return number.doubleValue();
		}
		if (value instanceof String text) {
			try {
				return Double.parseDouble(text.trim());
			} catch (NumberFormatException e) {
				return null;
			}
		}
		return null;
	}

	/**
	 * The box of a table read through JDBC: a row for each of its columns. A table
	 * whose columns could not be read has none.
	 *
	 * @param table the table, with its {@code table} name and {@code columns}
	 * @return its box
	 */
	private static Box externalTableBox(Map<String, Object> table) {
		List<String> rows = new ArrayList<>();
		if (table.get("columns") instanceof List<?> columns) {
			for (Object column : columns) {
				rows.add(String.valueOf(column));
			}
		}
		return tableBox((String) table.get("table"), rows);
	}

	// for predict metamodel reactor

	/**
	 * Lays out a predicted metamodel: every table with properties and every table
	 * in a predicted join, each drawn with a row for itself and one for each
	 * property.
	 *
	 * @param nodePropMap     each table's properties, by table name
	 * @param relationMapList each predicted join, with its {@code fromTable},
	 *                        {@code toTable} and {@code relName}
	 * @return the {@code top} and {@code left} of each table, by name
	 */
	public static Map<String, Map<String, Double>> generateMetamodelPredictionLayout(
			Map<String, List<String>> nodePropMap, List<Map<String, Object>> relationMapList) {
		Map<String, Collection<String>> propertiesByTable = new LinkedHashMap<>(nodePropMap);
		List<Link> joins = new ArrayList<>(relationMapList.size());
		for (Map<String, Object> relation : relationMapList) {
			String start = String.valueOf(relation.get("fromTable"));
			String end = String.valueOf(relation.get("toTable"));
			// A table in a join without properties of its own is drawn with its own
			// row alone
			propertiesByTable.putIfAbsent(start, List.of());
			propertiesByTable.putIfAbsent(end, List.of());
			joins.add(new Link(relation.get("relName") + "-" + start + "-" + end, start, end));
		}
		List<Box> tables = new ArrayList<>(propertiesByTable.size());
		propertiesByTable.forEach((table, properties) -> tables.add(tableBox(table, withOwnRow(table, properties))));
		return layOut(tables, joins);
	}

	// layout helper functions

	/**
	 * Lays out tables and their joins, and turns each table's top left corner into
	 * the page's {@code top} and {@code left}.
	 *
	 * @param tables each table's box
	 * @param joins  the joins between the tables; a join to a table that is not
	 *               given is left out
	 * @return the {@code top} and {@code left} of each table, by name
	 */
	private static Map<String, Map<String, Double>> layOut(List<Box> tables, List<Link> joins) {
		Map<String, Map<String, Double>> positions = new HashMap<>();
		if (tables.isEmpty()) {
			return positions;
		}
		PackedGraphLayout.Result layout = PackedGraphLayout.layout(tables, joins, spacingFor(tables));
		layout.positions().forEach((table, position) -> positions.put(table, pagePosition(position)));
		return positions;
	}

	/**
	 * How far apart to place a metamodel's tables. One force layout unit is about a
	 * table of the median size and its gap, so joined tables are placed near each
	 * other and few have to be moved apart.
	 *
	 * @param tables each table's box; at least one
	 * @return the spacing
	 */
	private static Spacing spacingFor(List<Box> tables) {
		double width = median(tables, Box::width);
		double height = median(tables, Box::height);
		return new Spacing(TABLE_GAP_PX, GROUP_GAP_PX, SPREAD_X * (width + TABLE_GAP_PX),
				SPREAD_Y * (height + TABLE_GAP_PX), ASPECT, GRID_THRESHOLD);
	}

	/**
	 * The median of one size of the tables, the larger of the two middle ones for
	 * an even count.
	 *
	 * @param tables each table's box; at least one
	 * @param size   the size to read from a box
	 * @return the median
	 */
	private static double median(List<Box> tables, ToDoubleFunction<Box> size) {
		double[] sizes = tables.stream().mapToDouble(size).sorted().toArray();
		return sizes[sizes.length / 2];
	}

	/**
	 * A table's box: wide enough for its name and the longest of its rows, and a
	 * header with each row below it.
	 *
	 * @param name the table's name
	 * @param rows the names of the rows the page draws for it
	 * @return its box
	 */
	static Box tableBox(String name, Collection<String> rows) {
		double width = Math.max(TABLE_WIDTH_PX, HEADER_EXTRA_PX + NAME_CHAR_PX * lengthOf(name));
		for (String row : rows) {
			width = Math.max(width, ROW_EXTRA_PX + NAME_CHAR_PX * lengthOf(row));
		}
		return new Box(name, width, TABLE_HEADER_PX + TABLE_ROW_PX * rows.size(), null, name);
	}

	/**
	 * Counts the characters of a name.
	 *
	 * @param name the name, or null
	 * @return the number of characters, or 0 for null
	 */
	private static int lengthOf(String name) {
		return name == null ? 0 : name.length();
	}

	/**
	 * The rows of a table the page draws with a row for the table itself before its
	 * properties.
	 *
	 * @param name       the table's name
	 * @param properties its properties
	 * @return the name, then the properties
	 */
	private static List<String> withOwnRow(String name, Collection<String> properties) {
		List<String> rows = new ArrayList<>(properties.size() + 1);
		rows.add(name);
		rows.addAll(properties);
		return rows;
	}

	/**
	 * A top left corner as the page's position.
	 *
	 * @param position the corner, in page pixels
	 * @return its {@code top} and {@code left}
	 */
	private static Map<String, Double> pagePosition(Position position) {
		Map<String, Double> page = new HashMap<>();
		page.put("top", position.y());
		page.put("left", position.x());
		return page;
	}

}
