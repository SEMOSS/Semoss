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
package prerna.auth.utils;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import prerna.auth.User;
import prerna.auth.utils.CatalogDependencyReader.DependencyLink;
import prerna.auth.utils.SecurityCatalogDependencyUtils.Dependency;
import prerna.engine.api.IEngine;
import prerna.engine.api.IRDBMSEngine;
import prerna.util.QueryExecutionUtility;
import prerna.util.SystemEngineRegistry;

/**
 * The links kept between reads, against a disposable security database: an app
 * uses a model and a database, and the model uses the database.
 */
public class CatalogDependencyLinksUnitTests extends AbstractSecurityUtilsUnitTestsSetup {

	private static final String APP = "app1";
	private static final String MODEL = "model1";
	private static final String DATABASE = "database1";

	private IRDBMSEngine securityDb;
	private List<String> tables = new ArrayList<>();
	private User admin;

	@BeforeEach
	void setup() {
		securityDb = SystemEngineRegistry.getSecurityDb();
		assertTrue(securityDb.getOwlFilePath().contains("junit"));
		admin = UnitTestSecurityAuthUtils.createUser("admin", true);
		UnitTestSecurityAuthUtils.createEngine(MODEL, "Model", IEngine.CATALOG_TYPE.MODEL, admin);
		UnitTestSecurityAuthUtils.createEngine(DATABASE, "Database", IEngine.CATALOG_TYPE.DATABASE, admin);
		UnitTestSecurityAuthUtils.createProjectOfType(APP, "App", "CODE", admin);
		SecurityCatalogDependencyUtils.addAutomaticDependencies(admin, APP, "CODE",
				List.of(new Dependency(MODEL, "MODEL", true, CatalogDependencyRole.CODE_REFERENCE, null, null),
						new Dependency(DATABASE, "DATABASE", true, CatalogDependencyRole.CODE_REFERENCE, null,
								null)));
		SecurityCatalogDependencyUtils.setManualDependencies(admin, MODEL, "MODEL",
				List.of(Dependency.manual(DATABASE, "DATABASE", "Lookups", null)));
	}

	@AfterEach
	void cleanup() throws Exception {
		assertTrue(securityDb.getOwlFilePath().contains("junit"));
		tables = UnitTestSecurityAuthUtils.clearSecurityDB(securityDb, tables);
	}

	@Test
	void theLinksAreKeptUntilOneIsWrittenOnThisServer() throws Exception {
		CatalogDependencyLinks kept = CatalogDependencyLinks.current();
		assertEquals(3, kept.all().size());

		QueryExecutionUtility.executeUpdate(securityDb,
				"INSERT INTO CATALOGDEPENDENCIES (CATALOGID, CATALOGTYPE, DEPENDENCYID, DEPENDENCYTYPE) "
						+ "VALUES ('database1', 'DATABASE', 'model1', 'MODEL')",
				QueryExecutionUtility.NO_PARAMETERS);
		assertSame(kept, CatalogDependencyLinks.current());

		CatalogDependencyLinks.markChanged();
		assertEquals(4, CatalogDependencyLinks.current().all().size());
	}

	@Test
	void everyWriteToTheLinksIsReadAtOnce() {
		assertEquals(3, CatalogDependencyLinks.current().all().size());

		SecurityCatalogDependencyUtils.removeAutomaticDependency(admin, APP, "CODE", DATABASE,
				CatalogDependencyRole.CODE_REFERENCE);
		assertEquals(List.of("app1|model1|CODE_REFERENCE", "model1|database1|MANUAL"), edgeIds(
				CatalogDependencyLinks.current().all()));

		SecurityCatalogDependencyUtils.setManualDependencies(admin, MODEL, "MODEL", List.of());
		assertEquals(List.of("app1|model1|CODE_REFERENCE"), edgeIds(CatalogDependencyLinks.current().all()));

		SecurityCatalogDependencyUtils.deleteAllDependencies(APP);
		assertEquals(List.of(), CatalogDependencyLinks.current().all());
	}

	@Test
	void theLinksOfSeveralItemsComeInTheOrderTheSecurityDatabaseSortsThem() {
		CatalogDependencyLinks links = CatalogDependencyLinks.current();

		assertEquals(
				List.of("app1|database1|CODE_REFERENCE", "app1|model1|CODE_REFERENCE", "model1|database1|MANUAL"),
				edgeIds(links.dependenciesOf(List.of(MODEL, APP, MODEL))));
		assertEquals(List.of("app1|database1|CODE_REFERENCE", "model1|database1|MANUAL"),
				edgeIds(links.dependentsOf(List.of(DATABASE))));
		assertEquals(List.of(), links.dependenciesOf(List.of("nothing")));
	}

	/**
	 * The edge ids of a list of links.
	 *
	 * @param links the links
	 * @return each one's edge id, in their order
	 */
	private static List<String> edgeIds(List<DependencyLink> links) {
		return links.stream().map(DependencyLink::edgeId).toList();
	}
}
