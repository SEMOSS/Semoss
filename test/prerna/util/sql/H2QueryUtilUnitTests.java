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
package prerna.util.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import prerna.query.interpreters.sql.H2SqlInterpreter;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.selectors.QueryFunctionSelector;

class H2QueryUtilUnitTests {

	private Connection connection;
	private Statement statement;

	@BeforeEach
	void createTheSales() throws SQLException {
		this.connection = DriverManager.getConnection("jdbc:h2:mem:");
		this.statement = this.connection.createStatement();
		this.statement.execute("CREATE TABLE SALES(REGION VARCHAR, UNITS INT, AMOUNT DECIMAL(10, 2), RATE DOUBLE)");
		this.statement.execute("INSERT INTO SALES VALUES('East', 1, 1, 1), ('East', 2, 2, 2), ('West', 9, 9, 9),"
				+ " ('West', NULL, NULL, NULL), ('North', NULL, NULL, NULL)");
	}

	@AfterEach
	void close() throws SQLException {
		this.connection.close();
	}

	@ParameterizedTest
	@ValueSource(strings = { "UNITS", "AMOUNT", "RATE" })
	void aMedianIsADoubleAlsoInATableMadeFromTheQuery(String column) throws SQLException {
		this.statement.execute("CREATE TABLE MEDIANS AS " + sql(medianByRegion(column)));

		assertEquals(List.of("East 1.5", "North null", "West 9.0"),
				rows("SELECT REGION, MIDDLE FROM MEDIANS ORDER BY REGION"));
	}

	@Test
	void rowsCanBeSortedByTheirMedian() throws SQLException {
		SelectQueryStruct query = medianByRegion("UNITS");
		query.addOrderBy("MIDDLE", SelectQueryStruct.PRIM_KEY_PLACEHOLDER, "desc");

		assertEquals(List.of("West 9.0", "East 1.5", "North null"), rows(sql(query)));
	}

	private static SelectQueryStruct medianByRegion(String column) {
		SelectQueryStruct query = new SelectQueryStruct();
		query.addSelector("SALES", "REGION");
		query.addSelector(QueryFunctionSelector.makeFunctionSelector("Median", "SALES__" + column, "MIDDLE"));
		query.addGroupBy("SALES", "REGION");
		return query;
	}

	private static String sql(SelectQueryStruct query) {
		H2SqlInterpreter interpreter = new H2SqlInterpreter();
		interpreter.setQueryStruct(query);
		return interpreter.composeQuery();
	}

	private List<String> rows(String sql) throws SQLException {
		List<String> rows = new ArrayList<>();
		try (ResultSet results = this.statement.executeQuery(sql)) {
			while (results.next()) {
				rows.add(results.getString(1) + " " + results.getObject(2));
			}
		}
		return rows;
	}
}
