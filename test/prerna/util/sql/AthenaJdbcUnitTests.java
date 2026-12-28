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

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;

import com.google.gson.Gson;

import prerna.engine.api.IRawSelectWrapper;
import prerna.engine.impl.rdbms.RDBMSNativeEngine;
import prerna.engine.impl.rdbms.RdbmsConnectionHelper;
import prerna.query.interpreters.IQueryInterpreter;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.filters.AndQueryFilter;
import prerna.query.querystruct.filters.SimpleQueryFilter;
import prerna.query.querystruct.selectors.QueryArithmeticSelector;
import prerna.query.querystruct.selectors.QueryFunctionSelector;
import prerna.rdf.engine.wrappers.WrapperManager;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.Constants;
import prerna.util.MotoServer;

/**
 * An Athena database opened and queried with the Athena driver, without an AWS
 * account. Two disposable servers stand in for Athena:
 *
 * <ul>
 * <li>moto answers the driver's AWS calls. It does not run SQL: it returns the
 * result the test queued for the next query.</li>
 * <li>Trino, the engine Athena is built on, runs the SQL the query builder
 * writes for Athena. Its rows are the ones queued in moto.</li>
 * </ul>
 *
 * So each query has to be SQL the engine accepts, and its rows are read through
 * the real driver.
 */
class AthenaJdbcUnitTests {

	private static final String TRINO_IMAGE = "trinodb/trino:476";
	private static final String SCHEMA = "shop";
	private static final String CATALOG = "AwsDataCatalog";
	private static final String QUEUE_RESULT_PATH = "/moto-api/static/athena/query-results";
	private static final Gson GSON = new Gson();

	private static final List<String> TABLES = List.of("CREATE SCHEMA memory.shop", """
			CREATE TABLE sales AS
			SELECT CAST(i AS integer) order_id,
				CAST(element_at(ARRAY['East', 'West', 'North', 'South'], i % 4 + 1) AS varchar) region,
				CAST(i * 1.25 AS double) amount,
				CAST(i * 1.25 AS decimal(12, 2)) price,
				CAST(IF(i % 10 = 0, NULL, i % 10) AS integer) qty,
				i % 2 = 0 active,
				CAST(date_add('day', i, TIMESTAMP '2026-01-01 10:00:00') AS timestamp(3)) order_time,
				date_add('day', i, DATE '2026-01-01') order_day
			FROM UNNEST(sequence(0, 39)) t(i)
			""", """
			CREATE TABLE managers AS
			SELECT * FROM (VALUES (CAST('East' AS varchar), CAST('Ana O''Brien' AS varchar)), ('West', 'Bo "B", Jr'))
				t(region, manager)
			""", """
			CREATE TABLE "order lines" AS
			SELECT * FROM (VALUES (10, CAST('North' AS varchar)), (11, 'South')) t("order", "region name")
			""");

	private static GenericContainer<?> trino;
	private static Connection trinoConnection;
	private static MotoServer moto;
	private static HttpClient motoClient;
	private static RDBMSNativeEngine engine;
	private static String savedTrustStore;
	private static String savedTrustStorePassword;

	@BeforeAll
	static void openTheDatabase(@TempDir Path folder) throws Exception {
		assumeTrue(DockerClientFactory.instance().isDockerAvailable(), "Disposable Trino and moto require Docker");
		savedTrustStore = System.getProperty("javax.net.ssl.trustStore");
		savedTrustStorePassword = System.getProperty("javax.net.ssl.trustStorePassword");

		trino = new GenericContainer<>(TRINO_IMAGE).withExposedPorts(8080)
				.waitingFor(Wait.forLogMessage(".*SERVER STARTED.*", 1)).withStartupTimeout(Duration.ofMinutes(3));
		trino.start();
		trinoConnection = DriverManager.getConnection(
				"jdbc:trino://" + trino.getHost() + ":" + trino.getMappedPort(8080) + "/memory/" + SCHEMA, "test",
				null);
		try (Statement statement = trinoConnection.createStatement()) {
			for (String table : TABLES) {
				statement.execute(table);
			}
		}

		// the Athena driver accepts only an HTTPS endpoint, and trusts the certificates
		// the JVM does
		Path trustStore = folder.resolve("moto.p12");
		moto = MotoServer.startWithTls(trustStore);
		motoClient = HttpClient.newBuilder().sslContext(trusting(trustStore)).build();
		System.setProperty("javax.net.ssl.trustStore", trustStore.toString());
		System.setProperty("javax.net.ssl.trustStorePassword", MotoServer.TRUST_STORE_PASSWORD);

		engine = new RDBMSNativeEngine();
		engine.setBasic(true);
		engine.open(smss(moto.endpoint()));
	}

	@AfterAll
	static void closeTheDatabase() throws Exception {
		restore("javax.net.ssl.trustStore", savedTrustStore);
		restore("javax.net.ssl.trustStorePassword", savedTrustStorePassword);
		if (engine != null) {
			engine.close();
		}
		if (moto != null) {
			moto.close();
		}
		if (trinoConnection != null) {
			trinoConnection.close();
		}
		if (trino != null) {
			trino.stop();
		}
	}

	@Test
	void theConnectionIsTheAthenaDrivers() throws Exception {
		assertTrue(engine.isConnected());
		assertEquals("Amazon Athena", engine.getConnection().getMetaData().getDatabaseProductName());
		assertEquals(CATALOG, engine.getConnection().getCatalog());
		assertEquals(SCHEMA, engine.getConnection().getSchema());
	}

	@Test
	void theDriverAcceptsTheTableTypesTheImportListsBy() throws Exception {
		Connection connection = engine.getConnection();
		try (Statement statement = connection.createStatement()) {
			assertDoesNotThrow(() -> RdbmsConnectionHelper
					.getTables(connection, statement, connection.getMetaData(), CATALOG, SCHEMA, RdbmsTypeEnum.ATHENA)
					.close());
		}
	}

	@Test
	void aColumnOfEachTypeKeepsItsValue() throws Exception {
		SelectQueryStruct qs = select("sales", "order_id", "region", "amount", "price", "qty", "active", "order_time",
				"order_day");
		filter(qs, "sales__order_id", "==", 10);

		assertEquals(List.of("10|North|12.5|12.5|null|true|2026-01-11 10:00:00|2026-01-11"), read(qs));
	}

	@Test
	void textKeepsItsQuotesAndCommas() throws Exception {
		SelectQueryStruct qs = select("managers", "manager");
		qs.addOrderBy("managers__manager", "asc");

		assertEquals(List.of("Ana O'Brien", "Bo \"B\", Jr"), read(qs));
	}

	@Test
	void filtersKeepTheRowsThatMatch() throws Exception {
		assertEquals(40, read(select("sales", "order_id")).size());
		assertEquals(10, read(filter(select("sales", "order_id"), "sales__region", "==", "East")).size());
		assertEquals(20,
				read(filter(select("sales", "order_id"), "sales__region", "!=", List.of("East", "West"))).size());
		assertEquals(4, read(filter(select("sales", "order_id"), "sales__qty", "==", null)).size());
		assertEquals(36, read(filter(select("sales", "order_id"), "sales__qty", "!=", null)).size());
		assertEquals(20, read(filter(select("sales", "order_id"), "sales__active", "==", true)).size());
		assertEquals(List.of("Ana O'Brien"),
				read(filter(select("managers", "manager"), "managers__manager", "==", "Ana O'Brien")));
		assertEquals(List.of("East"), read(filter(select("sales", "region"), "sales__region", "?like", "EAS")));

		SelectQueryStruct between = select("sales", "order_id");
		between.addExplicitFilter(new AndQueryFilter(SimpleQueryFilter.makeColToValFilter("sales__order_id", ">=", 10),
				SimpleQueryFilter.makeColToValFilter("sales__order_id", "<", 15)));
		assertEquals(5, read(between).size());
	}

	@Test
	void rowsAreSortedAndLimited() throws Exception {
		SelectQueryStruct qs = select("sales", "region", "order_id");
		qs.addOrderBy("sales__region", "asc");
		qs.addOrderBy("sales__order_id", "desc");
		qs.setLimit(2);

		assertEquals(List.of("East|36", "East|32"), read(qs));

		qs.setOffSet(1);
		assertEquals(List.of("East|32", "East|28"), read(qs));
	}

	@Test
	void aDayOrATimeFiltersDates() throws Exception {
		assertEquals(10, read(filter(select("sales", "order_id"), "sales__order_day", ">", "2026-01-30")).size());
		assertEquals(10,
				read(filter(select("sales", "order_id"), "sales__order_time", ">", "2026-01-30 12:00:00")).size());
		assertEquals(List.of("10", "11"), read(sorted(filter(select("sales", "order_id"), "sales__order_time", "==",
				List.of("2026-01-11 10:00:00", "2026-01-12 10:00:00")), "sales__order_id")));
	}

	@Test
	void numbersAreCalculatedAndSearched() throws Exception {
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(QueryArithmeticSelector.makeCol2ColSelector("sales__amount", "sales__order_id", "/", "each"));
		filter(qs, "sales__order_id", "==", 8);
		assertEquals(List.of("1.25"), read(qs));

		assertEquals(List.of("9", "19", "29", "39"),
				read(sorted(filter(select("sales", "order_id"), "sales__order_id", "?ends", "9"), "sales__order_id")));
	}

	@Test
	void namesKeepTheirSpacesAndReservedWords() throws Exception {
		SelectQueryStruct qs = select("order lines", "order", "region name");
		qs.addSelector("sales", "amount");
		qs.addRelation("order lines__order", "sales__order_id", "inner.join");

		assertEquals(List.of("10|North|12.5", "11|South|13.75"), read(sorted(qs, "order lines__order")));
	}

	@Test
	void rowsAreGroupedAndTotalled() throws Exception {
		SelectQueryStruct qs = select("sales", "region");
		qs.addSelector(QueryFunctionSelector.makeFunctionSelector("Sum", "sales__amount", "Total Amount"));
		qs.addGroupBy("sales", "region");
		qs.addHavingFilter(new SimpleQueryFilter(
				new NounMetadata(QueryFunctionSelector.makeFunctionSelector("Sum", "sales__amount", "Total Amount"),
						PixelDataType.COLUMN),
				">", new NounMetadata(240, PixelDataType.CONST_INT)));
		qs.addOrderBy("sales__region", "asc");

		assertEquals(List.of("North|250.0", "South|262.5"), read(qs));

		qs.getOrderBy().clear();
		qs.addOrderBy("Total Amount", SelectQueryStruct.PRIM_KEY_PLACEHOLDER, "desc");
		assertEquals(List.of("South|262.5", "North|250.0"), read(qs));
	}

	@Test
	void tablesAreJoined() throws Exception {
		SelectQueryStruct qs = select("sales", "order_id");
		qs.addSelector("managers", "manager");
		qs.addRelation("sales__region", "managers__region", "inner.join");
		filter(qs, "sales__order_id", "==", 4);

		assertEquals(List.of("4|Ana O'Brien"), read(qs));
	}

	private static Properties smss(URI aws) {
		String everyEndpoint = String.join(";", "AthenaEndpoint=" + aws, "S3Endpoint=" + aws, "GlueEndpoint=" + aws,
				"StsEndpoint=" + aws, "LakeFormationEndpoint=" + aws);
		Properties smss = new Properties();
		smss.setProperty(Constants.ENGINE, "athena-test");
		smss.setProperty(Constants.ENGINE_ALIAS, "athena_test");
		smss.setProperty(Constants.RDBMS_TYPE, RdbmsTypeEnum.ATHENA.name());
		smss.setProperty(AbstractSqlQueryUtil.REGION, MotoServer.REGION);
		smss.setProperty(AbstractSqlQueryUtil.ACCESS_KEY, MotoServer.ACCESS_KEY);
		smss.setProperty(AbstractSqlQueryUtil.SECRET_KEY, MotoServer.SECRET_KEY);
		smss.setProperty(AbstractSqlQueryUtil.OUTPUT, "s3://athena-results/");
		smss.setProperty(AbstractSqlQueryUtil.SCHEMA, SCHEMA);
		// moto returns a result from the Athena call, not as files in S3
		smss.setProperty(AbstractSqlQueryUtil.ADDITIONAL, everyEndpoint + ";ResultFetcher=GetQueryResults");
		return smss;
	}

	private static SelectQueryStruct select(String table, String... columns) {
		SelectQueryStruct qs = new SelectQueryStruct();
		for (String column : columns) {
			qs.addSelector(table, column);
		}
		return qs;
	}

	private static SelectQueryStruct filter(SelectQueryStruct qs, String column, String comparator, Object value) {
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter(column, comparator, value));
		return qs;
	}

	private static SelectQueryStruct sorted(SelectQueryStruct qs, String column) {
		qs.addOrderBy(column, "asc");
		return qs;
	}

	/**
	 * Runs a query: its SQL on Trino, then the query itself on the Athena database,
	 * which returns Trino's rows.
	 *
	 * @param qs the query
	 * @return each row's values, joined by {@code |}
	 */
	private static List<String> read(SelectQueryStruct qs) throws Exception {
		IQueryInterpreter interpreter = engine.getQueryUtil().getInterpreter(engine);
		interpreter.setQueryStruct(qs);
		queueResult(interpreter.composeQuery());

		List<String> rows = new ArrayList<>();
		try (IRawSelectWrapper wrapper = WrapperManager.getInstance().getRawWrapper(engine, qs)) {
			while (wrapper.hasNext()) {
				rows.add(String.join("|", Arrays.stream(wrapper.next().getValues()).map(String::valueOf).toList()));
			}
		}
		return rows;
	}

	/**
	 * Runs SQL on Trino and makes its rows the result of the next Athena query, in
	 * the form Athena gives them: text values, after a first row of column names.
	 *
	 * @param sql the SQL the query builder wrote for Athena
	 */
	private static void queueResult(String sql) throws SQLException, IOException, InterruptedException {
		List<Map<String, Object>> columns = new ArrayList<>();
		List<Map<String, Object>> rows = new ArrayList<>();
		try (Statement statement = trinoConnection.createStatement(); ResultSet rs = statement.executeQuery(sql)) {
			ResultSetMetaData meta = rs.getMetaData();
			List<String> names = new ArrayList<>();
			for (int i = 1; i <= meta.getColumnCount(); i++) {
				String name = meta.getColumnLabel(i);
				names.add(name);
				columns.add(Map.of("Name", name, "Label", name, "Type",
						meta.getColumnTypeName(i).replaceAll("\\(.*", ""), "Precision", meta.getPrecision(i), "Scale",
						meta.getScale(i), "Nullable", "UNKNOWN", "CaseSensitive", true));
			}
			rows.add(row(names));
			while (rs.next()) {
				List<String> values = new ArrayList<>();
				for (int i = 1; i <= names.size(); i++) {
					values.add(rs.getString(i));
				}
				rows.add(row(values));
			}
		}
		String body = GSON.toJson(
				Map.of("region", MotoServer.REGION, "results", List.of(Map.of("rows", rows, "column_info", columns))));
		HttpResponse<String> response = motoClient.send(HttpRequest
				.newBuilder(moto.endpoint().resolve(QUEUE_RESULT_PATH)).header("Content-Type", "application/json")
				.POST(HttpRequest.BodyPublishers.ofString(body)).build(), HttpResponse.BodyHandlers.ofString());
		assertEquals(201, response.statusCode());
	}

	private static Map<String, Object> row(List<String> values) {
		return Map.of("Data",
				values.stream().map(value -> value == null ? Map.of() : Map.of("VarCharValue", value)).toList());
	}

	private static SSLContext trusting(Path trustStore) throws Exception {
		KeyStore keys = KeyStore.getInstance("PKCS12");
		try (var input = Files.newInputStream(trustStore)) {
			keys.load(input, MotoServer.TRUST_STORE_PASSWORD.toCharArray());
		}
		TrustManagerFactory trust = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
		trust.init(keys);
		SSLContext context = SSLContext.getInstance("TLS");
		context.init(null, trust.getTrustManagers(), null);
		return context;
	}

	private static void restore(String property, String value) {
		if (value == null) {
			System.clearProperty(property);
		} else {
			System.setProperty(property, value);
		}
	}
}
