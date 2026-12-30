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

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Properties;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.extension.ExtendWith;

import prerna.SemossUnitTest;
import prerna.engine.api.IRDBMSEngine;
import prerna.util.Constants;
import prerna.util.InternalUtility;
import prerna.util.SystemEngineRegistry;
import prerna.util.SystemEngineRegistryTestExtension;

/**
 * Gives a test class a security database of its own: a new H2 database in the
 * temporary folder of the class, with the tables the platform makes on start
 * up.
 *
 * <p>
 * What a test writes stays there for the next test of the class. A class whose
 * tests write extends {@link AbstractClearedSecurityDbUnitTestsSetup}, which
 * empties the tables after each test.
 * </p>
 */
@ExtendWith(SystemEngineRegistryTestExtension.class)
public class AbstractSecurityUtilsUnitTestsSetup extends SemossUnitTest {

	/** The folder that holds the databases, one folder and one smss file each */
	static Path dbDir;

	/**
	 * Makes the base folder and the settings file the platform reads, then creates
	 * and loads the security database.
	 *
	 * @throws Exception when the database cannot be created
	 */
	@BeforeAll
	public static void createTempDbFolder() throws Exception {
		Path baseFolder = tempDir.resolve("semoss");
		dbDir = baseFolder.resolve("db");
		Files.createDirectories(dbDir.resolve("security"));

		Properties rdfMapProps = new Properties();
		rdfMapProps.setProperty(Constants.BASE_FOLDER, baseFolder.toAbsolutePath().toString());
		Path rdfMapFile = tempDir.resolve("rdfMap.prop");
		try (OutputStream out = Files.newOutputStream(rdfMapFile)) {
			rdfMapProps.store(out, "Properties");
		}
		InternalUtility.loadCoreProp(rdfMapFile.toString());

		Properties securityProps = UnitTestSecurityAuthUtils.getDefaultDBProperties("security");
		Path secSmss = UnitTestSecurityAuthUtils.createSmssFileFromProps(securityProps, dbDir, "security.smss");
		SystemEngineRegistryTestExtension.loadForTesting(secSmss.toString());
		AbstractSecurityUtils.loadSecurityDatabase();
	}

	/**
	 * Shuts the database down, so its files can be deleted with the temporary
	 * folder.
	 *
	 * @throws IOException  when the engine cannot be closed
	 * @throws SQLException when the database cannot be shut down
	 */
	@AfterAll
	public static void tearDown() throws IOException, SQLException {
		IRDBMSEngine securityDb = SystemEngineRegistry.getSecurityDb();
		assertTrue(securityDb.getOwlFilePath().contains("junit"));
		try (Connection c = securityDb.getConnection(); Statement s = c.createStatement()) {
			assertTrue(c.getMetaData().getURL().contains("junit"));
			s.execute("SHUTDOWN");
		}
		securityDb.closeDataSource();
		securityDb.close();
	}
}
