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
package prerna.engine.impl.json;

import java.util.Map;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;

import prerna.algorithm.api.SemossDataType;

/**
 * Reads the rows of a JSON engine, which returns an array of values for each
 * row.
 */
public class JsonWrapper2 extends JsonWrapper {

	/** The rows, each an array with a value for each column. */
	private ArrayNode rows = null;

	/**
	 * Keeps the rows of the result and their number.
	 */
	@Override
	protected void readData(Map<?, ?> result) {
		this.rows = (ArrayNode) result.get("DATA");
		this.numRows = ((Number) result.get("COUNT")).longValue();
	}

	/**
	 * Reads the values of a row and converts each one to the type of its column.
	 */
	@Override
	protected Object[] readRow(int row) {
		JsonNode cells = this.rows.get(row);
		Object[] values = new Object[this.numColumns];
		for (int i = 0; i < this.numColumns; i++) {
			values[i] = convertValue(cells.get(i), this.types[i]);
		}
		return values;
	}

	/**
	 * Converts a value to the type of its column.
	 *
	 * @param value the value
	 * @param type  the type of the column
	 * @return the text, with an array or object as its JSON, or the number, or null
	 *         for any other type
	 */
	private static Object convertValue(JsonNode value, SemossDataType type) {
		if (type == SemossDataType.STRING) {
			return value.isContainerNode() ? value.toString() : value.asText("");
		}
		if (type == SemossDataType.DOUBLE) {
			return value.asDouble();
		}
		if (type == SemossDataType.INT) {
			return value.asInt();
		}
		return null;
	}

}
