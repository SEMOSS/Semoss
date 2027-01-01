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
package prerna.auth.utils.reactors.admin;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IRDBMSEngine;
import prerna.om.Insight;
import prerna.query.querystruct.AbstractQueryStruct;
import prerna.query.querystruct.AbstractQueryStruct.QUERY_STRUCT_TYPE;
import prerna.query.querystruct.HardSelectQueryStruct;
import prerna.query.querystruct.SelectQueryStruct;
import prerna.query.querystruct.filters.SimpleQueryFilter;
import prerna.query.querystruct.selectors.QueryColumnSelector;
import prerna.query.querystruct.update.UpdateQueryStruct;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.sql.RdbmsTypeEnum;
import prerna.util.sql.SqlQueryUtilFactory;

/**
 * An admin runs a query on a database: which inputs are refused, the SQL each
 * kind of query struct becomes, and what a failure reports.
 */
class AdminExecQueryReactorUnitTests {

	private static final String QUERY_FAILED = "An error occurred trying to execute the query in the database";

	private AdminExecQueryReactor reactor;
	private User user;
	private IRDBMSEngine engine;

	@BeforeEach
	void setup() {
		user = mock(User.class);
		AccessToken token = new AccessToken();
		token.setId("userid");
		when(user.getLogins()).thenReturn(List.of(AuthProvider.NATIVE));
		when(user.getAccessToken(AuthProvider.NATIVE)).thenReturn(token);
		Insight insight = mock(Insight.class);
		when(insight.getUser()).thenReturn(user);

		engine = mock(IRDBMSEngine.class);
		when(engine.getDatabaseType()).thenReturn(IDatabaseEngine.DATABASE_TYPE.RDBMS);
		when(engine.getQueryUtil()).thenReturn(SqlQueryUtilFactory.initialize(RdbmsTypeEnum.H2_DB));
		// a database with no metadata, where a query names the tables as they are
		when(engine.isBasic()).thenReturn(true);

		reactor = new AdminExecQueryReactor();
		reactor.setInsight(insight);
		reactor.setNounStore(new NounStore("AdminExecQuery"));
	}

	///
	/// inputs that are refused
	///

	@Test
	void aPersonWhoIsNotAnAdminIsRefused() {
		try (MockedStatic<SecurityAdminUtils> admins = mockStatic(SecurityAdminUtils.class)) {
			admins.when(() -> SecurityAdminUtils.getInstance(user)).thenReturn(null);

			IllegalArgumentException refusal = assertThrows(IllegalArgumentException.class, reactor::execute);
			assertEquals("User must be an admin to perform this function", refusal.getMessage());
		}
	}

	@Test
	void aCallWithNoQueryStructIsRefused() {
		assertEquals("Input to exec query requires a query struct",
				assertThrows(IllegalArgumentException.class, this::executeAsAdmin).getMessage());
	}

	@Test
	void aQueryStructThatIsNotOnAnEngineIsRefused() {
		send(new SelectQueryStruct(), QUERY_STRUCT_TYPE.FRAME);

		assertEquals("Input to admin exec query requires a query struct on an engine",
				assertThrows(IllegalArgumentException.class, this::executeAsAdmin).getMessage());
	}

	@ParameterizedTest
	@EnumSource(value = QUERY_STRUCT_TYPE.class, names = { "ENGINE", "RAW_ENGINE_QUERY" })
	void aQueryStructWithNoEngineIsRefused(QUERY_STRUCT_TYPE type) {
		AbstractQueryStruct qs = mock(AbstractQueryStruct.class);
		when(qs.getQsType()).thenReturn(type);
		send(qs);

		assertEquals("No engine passed in to execute the query",
				assertThrows(NullPointerException.class, this::executeAsAdmin).getMessage());
	}

	@Test
	void aDatabaseThatIsNotRdbmsOrRdfIsRefused() throws Exception {
		when(engine.getDatabaseType()).thenReturn(IDatabaseEngine.DATABASE_TYPE.TINKER);
		send(rawQuery("DELETE FROM MOVIE"), QUERY_STRUCT_TYPE.RAW_ENGINE_QUERY);

		assertEquals("Query update/deletes only works for rdbms/rdf databases",
				assertThrows(IllegalArgumentException.class, this::executeAsAdmin).getMessage());
		verify(engine, never()).insertData(anyString());
	}

	///
	/// the query that runs
	///

	@Test
	void aRawQueryRunsAsWritten() throws Exception {
		send(rawQuery("DELETE FROM MOVIE"), QUERY_STRUCT_TYPE.RAW_ENGINE_QUERY);

		assertEquals(true, executeAsAdmin().getValue());

		assertEquals("DELETE FROM MOVIE", queryThatRan());
	}

	@Test
	void aSelectQueryStructDeletesTheRowsItFiltersTo() throws Exception {
		SelectQueryStruct qs = new SelectQueryStruct();
		qs.addSelector(new QueryColumnSelector("MOVIE__TITLE"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("MOVIE__TITLE", "==", "Chocolat"));
		send(qs, QUERY_STRUCT_TYPE.ENGINE);

		assertEquals(true, executeAsAdmin().getValue());

		assertRanOnChocolatOnly("DELETE FROM MOVIE WHERE ");
	}

	@Test
	void anUpdateQueryStructUpdatesTheRowsItFiltersTo() throws Exception {
		UpdateQueryStruct qs = new UpdateQueryStruct();
		qs.addSelector(new QueryColumnSelector("MOVIE__STUDIO"));
		qs.setValues(List.of("Miramax"));
		qs.addExplicitFilter(SimpleQueryFilter.makeColToValFilter("MOVIE__TITLE", "==", "Chocolat"));
		send(qs, QUERY_STRUCT_TYPE.ENGINE);

		assertEquals(true, executeAsAdmin().getValue());

		assertRanOnChocolatOnly("UPDATE MOVIE SET STUDIO='Miramax' WHERE ");
	}

	///
	/// a query that fails
	///

	@Test
	void aFailureReportsTheMessageOfTheDatabase() throws Exception {
		doThrow(new IllegalStateException("Database error")).when(engine).insertData(anyString());
		send(rawQuery("DELETE FROM MOVIE"), QUERY_STRUCT_TYPE.ENGINE);

		assertEquals(QUERY_FAILED + ": Database error",
				assertThrows(SemossPixelException.class, this::executeAsAdmin).getMessage());
	}

	@Test
	void aFailureWithNoMessageStillReportsThatTheQueryFailed() throws Exception {
		doThrow(new IllegalStateException("")).when(engine).insertData(anyString());
		send(rawQuery("DELETE FROM MOVIE"), QUERY_STRUCT_TYPE.ENGINE);

		assertEquals(QUERY_FAILED, assertThrows(SemossPixelException.class, this::executeAsAdmin).getMessage());
	}

	///
	/// helpers
	///

	private static HardSelectQueryStruct rawQuery(String sql) {
		HardSelectQueryStruct qs = new HardSelectQueryStruct();
		qs.setQuery(sql);
		return qs;
	}

	/** Gives the reactor a query struct on the engine as its input. */
	private void send(AbstractQueryStruct qs, QUERY_STRUCT_TYPE type) {
		qs.setQsType(type);
		qs.setEngine(engine);
		send(qs);
	}

	private void send(AbstractQueryStruct qs) {
		reactor.getNounStore().makeGenRowStruct(PixelDataType.QUERY_STRUCT.getKey())
				.add(new NounMetadata(qs, PixelDataType.QUERY_STRUCT));
	}

	private NounMetadata executeAsAdmin() {
		SecurityAdminUtils adminUtils = mock(SecurityAdminUtils.class);
		try (MockedStatic<SecurityAdminUtils> admins = mockStatic(SecurityAdminUtils.class)) {
			admins.when(() -> SecurityAdminUtils.getInstance(user)).thenReturn(adminUtils);
			return reactor.execute();
		}
	}

	private String queryThatRan() throws Exception {
		ArgumentCaptor<String> query = ArgumentCaptor.forClass(String.class);
		verify(engine).insertData(query.capture());
		return query.getValue();
	}

	private void assertRanOnChocolatOnly(String start) throws Exception {
		String query = queryThatRan();
		assertTrue(query.startsWith(start), query);
		assertTrue(query.contains("'Chocolat'"), query);
	}
}
