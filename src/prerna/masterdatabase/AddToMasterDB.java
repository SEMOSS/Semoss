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
package prerna.masterdatabase;

import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.UnsupportedEncodingException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.Collection;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.google.gson.Gson;

import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.impl.SmssUtilities;
import prerna.engine.impl.owl.OWLEngineFactory;
import prerna.engine.impl.owl.ReadOnlyOWLEngine;
import prerna.engine.impl.rdf.RDFFileRDF4JEngine;
import prerna.masterdatabase.utility.MasterDatabaseUtility;
import prerna.masterdatabase.utility.MetadataUtility;
import prerna.reactor.masterdatabase.GenerateMetamodelUtility;
import prerna.util.ConnectionUtils;
import prerna.util.Constants;
import prerna.util.LocalMasterConceptIdHash;
import prerna.util.SystemEngineRegistry;
import prerna.util.Utility;
import prerna.util.sql.AbstractSqlQueryUtil;

/**
 * Copies the metadata of a database into the local master database: its tables
 * (concepts), its columns (properties) and the relationships between them. The
 * metadata is read from the OWL file of the database.
 * <p>
 * The CONCEPT and RELATION tables hold names that all databases share. The
 * ENGINECONCEPT and ENGINERELATION tables hold what belongs to one database.
 */
public class AddToMasterDB {

	private static final Logger classLogger = LogManager.getLogger(AddToMasterDB.class);

	/**
	 * The ids that are already given out, kept in memory by key. The end of the key
	 * tells what the id is for. {@code name_ENGINE} is a database,
	 * {@code name_CONCEPTUAL} is a shared concept, {@code database_table_PHYSICAL}
	 * is a table of one database and {@code start_end_RELATION} is a shared
	 * relationship. The key of a shared property is only its name.
	 */
	private LocalMasterConceptIdHash conceptIdHash = null;

	/*-
	 * Ideas for what the local master could also support:
	 * - More than one primary key for a concept.
	 * - More than one foreign key.
	 * - Relationships that form a loop.
	 * - Links on several keys, so a database can be queried through two keys and not
	 *   only one. The same across tables when they are created.
	 * - Tags on instance level data, so the data can be compared and new
	 *   recommendations can be made. It needs a scheme, such as a PKI, that never
	 *   sends the actual data.
	 */

	/**
	 * Copies the metadata of a database into the local master, with the engine id
	 * from its properties. A random id is used when the properties have none.
	 *
	 * @param smssFile the path of the smss file, which is the properties file of
	 *                 the database
	 * @param prop     the properties from the smss file
	 * @return true when the metadata was added, false when the OWL file does not
	 *         exist
	 */
	public boolean registerEngineLocal(String smssFile, Properties prop) {
		String engineId = prop.getProperty(Constants.ENGINE);
		if (engineId == null) {
			engineId = UUID.randomUUID().toString();
		}
		return registerEngineLocal(smssFile, prop, engineId);
	}

	/**
	 * Copies the metadata of a database into the local master. This method only
	 * adds rows, so a database that is already in the local master has to be
	 * deleted from it first.
	 *
	 * @param smssFile the path of the smss file, which is the properties file of
	 *                 the database
	 * @param prop     the properties from the smss file
	 * @param engineId the id of the database
	 * @return true when the metadata was added, false when the OWL file does not
	 *         exist
	 * @throws IllegalArgumentException when reading the OWL or writing to the local
	 *                                  master fails
	 */
	public boolean registerEngineLocal(String smssFile, Properties prop, String engineId) {
		// we want to load in the OWL for the engine we want to synchronize into the
		// the local master
		// get the owl relative path from the base folder to get the full path
		String owlFile = SmssUtilities.getOwlFile(smssFile, prop).getAbsolutePath();
		if (!new File(owlFile).exists()) {
			classLogger.warn("Unable to load engine {} into the local master because its OWL file does not exist",
					Utility.cleanLogString(engineId));
			return false;
		}

		// grab the local master engine
		IRDBMSEngine localMaster = SystemEngineRegistry.getLocalMasterDb();
		// establish the connection
		Connection conn = null;
		PreparedStatement conceptPs = null;
		PreparedStatement engineConceptPs = null;
		PreparedStatement conceptMetaDataPs = null;
		PreparedStatement relationPs = null;
		PreparedStatement engineRelationPs = null;
		RDFFileRDF4JEngine rfse = null;
		try {
			conn = localMaster.getConnection();
			conceptIdHash = LocalMasterConceptIdHash.getInstance();

			String engineName = prop.getProperty(Constants.ENGINE_ALIAS);
			if (engineName == null) {
				engineName = engineId;
			}
			// owl is stored as RDF/XML file
			rfse = new RDFFileRDF4JEngine();
			rfse.setBasic(true);
			Properties owlSmss = new Properties();
			owlSmss.put(Constants.RDF_FILE_PATH, owlFile);
			owlSmss.put(Constants.ENGINE, engineId + "_" + Constants.OWL_ENGINE_SUFFIX);
			rfse.open(owlSmss);
			// we create the meta helper to facilitate querying the engine OWL
			ReadOnlyOWLEngine owlReader = new OWLEngineFactory(rfse, null, engineId, engineName).getReadOWL();

			// also get the last modified date of the OWL file to store
			// into the local master
			File file = new File(owlFile);
			Date modDate = new Date(file.lastModified());
			classLogger.info("Starting to synchronize engine {}", Utility.cleanLogString(engineName));

			// grab the engine type
			// if it is RDBMS vs RDF
			IDatabaseEngine.DATABASE_TYPE dbType = null;
			String engineTypeString = null;
			String propEngType = prop.getProperty("ENGINE_TYPE");
			// ENGINE_TYPE is the name of the engine class, so look for a part of that name.
			// Every class that does not match is handled as an RDF database.
			if (propEngType.contains("RDBMS") || propEngType.contains("H2EmbeddedServerEngine")
					|| propEngType.contains("Impala")) {
				dbType = IDatabaseEngine.DATABASE_TYPE.RDBMS;
				engineTypeString = "TYPE:RDBMS";
			} else if (propEngType.contains("Tinker")) {
				dbType = IDatabaseEngine.DATABASE_TYPE.TINKER;
				engineTypeString = "TYPE:TINKER";
			} else if (propEngType.contains("RNative")) {
				dbType = IDatabaseEngine.DATABASE_TYPE.R; // process it as a flat file I bet
				engineTypeString = "TYPE:R";
			} else {
				dbType = IDatabaseEngine.DATABASE_TYPE.RDF4J;
				engineTypeString = "TYPE:RDF";
			}

			this.conceptIdHash.put(engineName + "_ENGINE", engineId);
			// Add the row of the database itself.
			String enginePsQuery = "INSERT INTO ENGINE (ID, ENGINENAME, MODIFIEDDATE, TYPE) VALUES (?,?,?,?)";
			try (PreparedStatement ps = conn.prepareStatement(enginePsQuery)) {
				int parameterIndex = 1;
				ps.setString(parameterIndex++, engineId);
				if (engineName == null) {
					ps.setNull(parameterIndex++, java.sql.Types.VARCHAR);
				} else {
					ps.setString(parameterIndex++, engineName);
				}
				ps.setTimestamp(parameterIndex++, new java.sql.Timestamp(modDate.getTime()));
				ps.setString(parameterIndex++, engineTypeString);
				ps.execute();
			}

			// Read the tables and the relationships with their physical names, which are
			// the names in the database.
			List<String> concepts = owlReader.getPhysicalConcepts();
			List<String[]> relationships = owlReader.getPhysicalRelationships();
			classLogger.info("Found {} concepts in engine {}", concepts.size(), Utility.cleanLogString(engineName));
			classLogger.info("Found {} relationships in engine {}", relationships.size(),
					Utility.cleanLogString(engineName));

			String conceptPsQuery = "INSERT INTO CONCEPT (LOCALCONCEPTID, CONCEPTUALNAME, LOGICALNAME, DOMAINNAME, GLOBALID) VALUES (?,?,?,?,?)";
			String engineConceptPsQuery = "INSERT INTO ENGINECONCEPT (ENGINE, PARENTSEMOSSNAME, SEMOSSNAME, PARENTPHYSICALNAME, "
					+ "PARENTPHYSICALNAMEID, PARENTLOCALCONCEPTID, PHYSICALNAME, PHYSICALNAMEID, LOCALCONCEPTID, "
					+ "IGNORE_DATA, PK, ORIGINAL_TYPE, PROPERTY_TYPE, ADDITIONAL_TYPE) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)";
			String conceptMetadataPsQuery = "INSERT INTO CONCEPTMETADATA (" + Constants.LM_PHYSICAL_NAME_ID + ", "
					+ Constants.LM_META_KEY + ", " + Constants.LM_META_VALUE + ") VALUES (?,?,?)";

			// The methods below add their rows to these statements as a batch. All batches
			// are sent together further down.
			conceptPs = conn.prepareStatement(conceptPsQuery);
			engineConceptPs = conn.prepareStatement(engineConceptPsQuery);
			conceptMetaDataPs = conn.prepareStatement(conceptMetadataPsQuery);

			// iterate through all the concepts to insert into the local master
			for (int conceptIndex = 0; conceptIndex < concepts.size(); conceptIndex++) {
				String conceptPhysicalUri = concepts.get(conceptIndex);
				classLogger.debug("Processing concept {}", conceptPhysicalUri);
				masterConcept(conceptPs, engineConceptPs, conceptMetaDataPs, engineName, conceptPhysicalUri, owlReader,
						dbType);
			}

			String relationPsQuery = "INSERT INTO RELATION (ID, SOURCEID, TARGETID, GLOBALID) VALUES (?,?,?,?)";
			String engineRelationPsQuery = "INSERT INTO ENGINERELATION (Engine, RelationID, InstanceRelationID, SourceConceptID, "
					+ "TargetConceptID, SourceProperty, TargetProperty, RelationName) VALUES (?,?,?,?,?,?,?,?)";

			relationPs = conn.prepareStatement(relationPsQuery);
			engineRelationPs = conn.prepareStatement(engineRelationPsQuery);

			for (int relIndex = 0; relIndex < relationships.size(); relIndex++) {
				String[] relationshipToInsert = relationships.get(relIndex);
				classLogger.debug("Processing relationship {}", Arrays.toString(relationshipToInsert));
				masterRelationship(relationPs, engineRelationPs, engineName, relationshipToInsert, owlReader);
			}

			// Save where each table is drawn in the metamodel view. The positions are in a
			// file next to the OWL.
			Map<String, Object> positions = GenerateMetamodelUtility.getOwlMetamodelPositions(engineId, engineName,
					smssFile);
			if (positions.size() > 0) {
				MasterDatabaseUtility.saveMetamodelPositions(engineId, positions, conn);
			}

			// execute all of the inserts
			conceptPs.executeBatch();
			engineConceptPs.executeBatch();
			conceptMetaDataPs.executeBatch();
			relationPs.executeBatch();
			engineRelationPs.executeBatch();
			if (!conn.getAutoCommit()) {
				conn.commit();
			}
			return true;
		} catch (Exception e) {
			classLogger.error("Failed to add engine {} to the local master", Utility.cleanLogString(engineId), e);
			throw new IllegalArgumentException(
					"An error occurred adding the database to local master. Detailed message = " + e.getMessage(), e);
		} finally {
			ConnectionUtils.closeStatement(conceptPs);
			ConnectionUtils.closeStatement(engineConceptPs);
			ConnectionUtils.closeStatement(conceptMetaDataPs);
			ConnectionUtils.closeStatement(relationPs);
			ConnectionUtils.closeStatement(engineRelationPs);
			ConnectionUtils.closeAllConnectionsIfPooling(localMaster, conn, null, null);
			if (rfse != null) {
				try {
					rfse.close();
				} catch (IOException e) {
					classLogger.error("Failed to close the OWL of engine {}", Utility.cleanLogString(engineId), e);
				}
			}
		}
	}

	/**
	 * Adds a concept and all of its properties to the insert batches. The concept
	 * gets a row in CONCEPT when its conceptual name has no id yet, and always gets
	 * a row in ENGINECONCEPT. Its logical names and its description go to
	 * CONCEPTMETADATA.
	 * <p>
	 * The database is new in the local master, so there is no check for existing
	 * ENGINECONCEPT rows.
	 *
	 * @param conceptPs          the insert into CONCEPT
	 * @param engineConceptPs    the insert into ENGINECONCEPT
	 * @param conceptMetaDataPs  the insert into CONCEPTMETADATA
	 * @param engineName         the name of the database
	 * @param conceptPhysicalUri the physical URI of the concept in the OWL
	 * @param owlReader          reads the OWL of the database
	 * @param dbType             the type of the database
	 * @throws SQLException when a row cannot be added to a batch
	 */
	private void masterConcept(PreparedStatement conceptPs, PreparedStatement engineConceptPs,
			PreparedStatement conceptMetaDataPs, String engineName, String conceptPhysicalUri,
			ReadOnlyOWLEngine owlReader, IDatabaseEngine.DATABASE_TYPE dbType) throws SQLException {
		int parameterIndex = 1;

		// The last part of the pixel URI is the name that is used in queries. It is
		// stored as SEMOSSNAME.
		String conceptPixelUri = owlReader.getConceptPixelUriFromPhysicalUri(conceptPhysicalUri);
		String semossName = Utility.getInstanceName(conceptPixelUri);

		// grab the conceptual name
		// grab the logical names
		String conceptualName = owlReader.getConceptualName(conceptPhysicalUri);
		Set<String> logicals = owlReader.getLogicalNames(conceptPhysicalUri);
		// and check if it is already there or not
		String conceptGuid = null;
		// CONCEPT is shared by all databases, so a conceptual name that already has an
		// id is not added again.
		if (this.conceptIdHash.containsKey(conceptualName + "_CONCEPTUAL")) {
			// this concept already exists
			// so we will just grab the ID
			conceptGuid = this.conceptIdHash.get(conceptualName + "_CONCEPTUAL");

			Collection<String> curLogicals = MasterDatabaseUtility
					.getAllLogicalNamesFromConceptualRDBMS(conceptualName);
			// CONCEPT has one row per logical name, so add a row for each name that is not
			// there yet.
			if (!logicals.isEmpty()) {
				for (String logical : logicals) {
					if (!curLogicals.contains(logical)) {
						parameterIndex = 1;
						conceptPs.setString(parameterIndex++, conceptGuid);
						conceptPs.setString(parameterIndex++, conceptualName);
						conceptPs.setString(parameterIndex++, logical.toLowerCase());
						conceptPs.setString(parameterIndex++, "NewDomain");
						conceptPs.setString(parameterIndex++, "");
						conceptPs.addBatch();
					}
				}
			}
		} else {
			// we need to create a new one
			conceptGuid = UUID.randomUUID().toString();
			// store it in the hash
			this.conceptIdHash.put(conceptualName + "_CONCEPTUAL", conceptGuid);
			// The conceptual name itself, in lower case, is the first logical name.
			parameterIndex = 1;
			conceptPs.setString(parameterIndex++, conceptGuid);
			conceptPs.setString(parameterIndex++, conceptualName);
			conceptPs.setString(parameterIndex++, conceptualName.toLowerCase());
			conceptPs.setString(parameterIndex++, "NewDomain");
			conceptPs.setString(parameterIndex++, "");
			conceptPs.addBatch();

			// also add all the logical names
			for (String logical : logicals) {
				parameterIndex = 1;
				conceptPs.setString(parameterIndex++, conceptGuid);
				conceptPs.setString(parameterIndex++, conceptualName);
				conceptPs.setString(parameterIndex++, logical.toLowerCase());
				conceptPs.setString(parameterIndex++, "NewDomain");
				conceptPs.setString(parameterIndex++, "");
				conceptPs.addBatch();
			}
		}

		// Collect the other values of the ENGINECONCEPT row.
		// a concept (or table) in RDBMS/R has no meaning - the data is in the
		// properties (columns)
		boolean ignoreData = MetadataUtility.ignoreConceptData(dbType);

		// generate a new id for the concept
		String engineConceptGuid = UUID.randomUUID().toString();
		// grab the data type of the concept
		String[] dataTypes = getDataType(conceptPhysicalUri, owlReader);
		// The additional type gives more detail about the type. It is null when the OWL
		// has none.
		String adtlDataType = getAdtlDataType(conceptPhysicalUri, owlReader);
		// get the physical name
		String conceptPhysicalInstance = Utility.getInstanceName(conceptPhysicalUri);
		// get the engine id
		String engineId = this.conceptIdHash.get(engineName + "_ENGINE");

		// this is a concept
		// and it has no parent
		// The values have the order of the columns in the insert. The null values are
		// the four parent columns. The two booleans are IGNORE_DATA and PK.
		parameterIndex = 1;
		engineConceptPs.setString(parameterIndex++, engineId);
		engineConceptPs.setNull(parameterIndex++, java.sql.Types.VARCHAR);
		engineConceptPs.setString(parameterIndex++, semossName);
		engineConceptPs.setNull(parameterIndex++, java.sql.Types.VARCHAR);
		engineConceptPs.setNull(parameterIndex++, java.sql.Types.VARCHAR);
		engineConceptPs.setNull(parameterIndex++, java.sql.Types.VARCHAR);
		engineConceptPs.setString(parameterIndex++, conceptPhysicalInstance);
		engineConceptPs.setString(parameterIndex++, engineConceptGuid);
		engineConceptPs.setString(parameterIndex++, conceptGuid);
		engineConceptPs.setBoolean(parameterIndex++, ignoreData);
		engineConceptPs.setBoolean(parameterIndex++, true);
		engineConceptPs.setString(parameterIndex++, dataTypes[0]);
		engineConceptPs.setString(parameterIndex++, dataTypes[1]);
		engineConceptPs.setString(parameterIndex++, adtlDataType);
		engineConceptPs.addBatch();

		// store it in the hash, we will need this for the engine relationships
		this.conceptIdHash.put(engineName + "_" + conceptPhysicalInstance + "_PHYSICAL", engineConceptGuid);

		{
			// add the conceptual as a logical name to the physical name id
			parameterIndex = 1;
			conceptMetaDataPs.setString(parameterIndex++, engineConceptGuid);
			conceptMetaDataPs.setString(parameterIndex++, "logical");
			conceptMetaDataPs.setString(parameterIndex++, conceptualName.toLowerCase());
			conceptMetaDataPs.addBatch();

			if (!logicals.isEmpty()) {
				for (String logical : logicals) {
					parameterIndex = 1;
					conceptMetaDataPs.setString(parameterIndex++, engineConceptGuid);
					conceptMetaDataPs.setString(parameterIndex++, "logical");
					conceptMetaDataPs.setString(parameterIndex++, logical.toLowerCase());
					conceptMetaDataPs.addBatch();
				}
			}
			// add the description to the physical name id
			String desc = owlReader.getDescription(conceptPhysicalUri);
			if (desc != null && !desc.trim().isEmpty()) {
				desc = desc.trim();
				// A description can have 20,000 characters. A longer one is cut and ends in
				// dots.
				if (desc.length() > 20_000) {
					desc = desc.substring(0, 19_996) + "...";
				}
				parameterIndex = 1;
				conceptMetaDataPs.setString(parameterIndex++, engineConceptGuid);
				conceptMetaDataPs.setString(parameterIndex++, "description");
				conceptMetaDataPs.setString(parameterIndex++, desc);
				conceptMetaDataPs.addBatch();
			}
		}

		// Add the properties of this concept.
		List<String> properties = owlReader.getPropertyUris4PhysicalUri(conceptPhysicalUri);
		for (int propIndex = 0; propIndex < properties.size(); propIndex++) {
			String propertyPhysicalUri = properties.get(propIndex);
			classLogger.debug("Adding property {} to concept {}", propertyPhysicalUri, conceptPhysicalUri);
			masterProperty(conceptPs, engineConceptPs, conceptMetaDataPs, engineName, conceptPhysicalUri,
					propertyPhysicalUri, engineConceptGuid, conceptPhysicalInstance, conceptGuid, semossName, owlReader,
					dbType);
		}
	}

	/**
	 * Adds a property of a concept to the insert batches. The property gets a row
	 * in CONCEPT when its conceptual name has no id yet, and always gets a row in
	 * ENGINECONCEPT that names the concept as its parent. Its logical names and its
	 * description go to CONCEPTMETADATA.
	 * <p>
	 * The database is new in the local master, so there is no check for existing
	 * ENGINECONCEPT rows.
	 *
	 * @param conceptPs               the insert into CONCEPT
	 * @param engineConceptPs         the insert into ENGINECONCEPT
	 * @param conceptMetaDataPs       the insert into CONCEPTMETADATA
	 * @param engineName              the name of the database
	 * @param conceptPhysicalUri      the physical URI of the concept in the OWL
	 * @param propertyPhysicalUri     the physical URI of the property in the OWL
	 * @param parentEngineConceptGuid the id of the ENGINECONCEPT row of the concept
	 * @param parentPhysicalName      the physical name of the concept
	 * @param parentConceptGuid       the id of the concept in CONCEPT
	 * @param parentSemossName        the name of the concept that is used in
	 *                                queries
	 * @param owlReader               reads the OWL of the database
	 * @param dbType                  the type of the database
	 * @throws SQLException when a row cannot be added to a batch
	 */
	private void masterProperty(PreparedStatement conceptPs, PreparedStatement engineConceptPs,
			PreparedStatement conceptMetaDataPs, String engineName, String conceptPhysicalUri,
			String propertyPhysicalUri, String parentEngineConceptGuid, String parentPhysicalName,
			String parentConceptGuid, String parentSemossName, ReadOnlyOWLEngine owlReader,
			IDatabaseEngine.DATABASE_TYPE dbType) throws SQLException {
		int parameterIndex = 1;
		// The pixel URI has the name that is used in queries. It is stored as
		// SEMOSSNAME.
		String propertyPixelUri = owlReader.getPropertyPixelUriFromPhysicalUri(conceptPhysicalUri, propertyPhysicalUri);
		// pixel URI is always column/table
		String propertySemossName = Utility.getClassName(propertyPixelUri);

		// grab the conceptual name
		// grab the logical names
		String propertyConceptualName = owlReader.getConceptualName(propertyPhysicalUri);
		Set<String> logicals = owlReader.getLogicalNames(propertyPhysicalUri);

		// and check if it is already there or not
		String propertyGuid = null;
		// CONCEPT is shared by all databases, so a conceptual name that already has an
		// id is not added again.
		if (this.conceptIdHash.containsKey(propertyConceptualName)) {
			// The property is already there, so use its id.
			propertyGuid = this.conceptIdHash.get(propertyConceptualName);

			Collection<String> curLogicals = MasterDatabaseUtility
					.getAllLogicalNamesFromConceptualRDBMS(propertyConceptualName);
			// CONCEPT has one row per logical name, so add a row for each name that is not
			// there yet.
			if (!logicals.isEmpty()) {
				for (String logical : logicals) {
					if (!curLogicals.contains(logical)) {
						parameterIndex = 1;
						conceptPs.setString(parameterIndex++, propertyGuid);
						conceptPs.setString(parameterIndex++, propertyConceptualName);
						conceptPs.setString(parameterIndex++, logical.toLowerCase());
						conceptPs.setString(parameterIndex++, "NewDomain");
						conceptPs.setString(parameterIndex++, "");
						conceptPs.addBatch();
					}
				}
			}
		} else {
			// we need to create a new one
			propertyGuid = UUID.randomUUID().toString();
			// store it in the hash
			this.conceptIdHash.put(propertyConceptualName, propertyGuid);

			// The conceptual name itself, in lower case, is the first logical name.
			parameterIndex = 1;
			conceptPs.setString(parameterIndex++, propertyGuid);
			conceptPs.setString(parameterIndex++, propertyConceptualName);
			conceptPs.setString(parameterIndex++, propertyConceptualName.toLowerCase());
			conceptPs.setString(parameterIndex++, "NewDomain");
			conceptPs.setString(parameterIndex++, "");
			conceptPs.addBatch();

			// also add all the logical names
			for (String logical : logicals) {
				parameterIndex = 1;
				conceptPs.setString(parameterIndex++, propertyGuid);
				conceptPs.setString(parameterIndex++, propertyConceptualName);
				conceptPs.setString(parameterIndex++, logical.toLowerCase());
				conceptPs.setString(parameterIndex++, "NewDomain");
				conceptPs.setString(parameterIndex++, "");
				conceptPs.addBatch();
			}
		}

		// Give the property of this database its own id.
		String enginePropertyGuid = UUID.randomUUID().toString();
		// Read the data type of the property.
		String[] dataTypes = getDataType(propertyPhysicalUri, owlReader);
		// The additional type gives more detail about the type. It is null when the OWL
		// has none.
		String adtlDataType = getAdtlDataType(propertyPhysicalUri, owlReader);
		// The physical name is the column. In an RDBMS or R database the URI ends in
		// column/table, so the column is the part before the last one. When that part
		// is Contains, the URI ends in Contains/column, so the column is the last part.
		// This is also the part that is used for every other database type.
		String propertyPhysicalInstance = null;
		if (dbType == IDatabaseEngine.DATABASE_TYPE.RDBMS || dbType == IDatabaseEngine.DATABASE_TYPE.R) {
			propertyPhysicalInstance = Utility.getClassName(propertyPhysicalUri);
		}
		if (propertyPhysicalInstance == null || propertyPhysicalInstance.equalsIgnoreCase("Contains")) {
			propertyPhysicalInstance = Utility.getInstanceName(propertyPhysicalUri);
		}
		// get the engine id
		String engineId = this.conceptIdHash.get(engineName + "_ENGINE");

		// The values have the order of the columns in the insert. The two booleans are
		// IGNORE_DATA and PK.
		parameterIndex = 1;
		engineConceptPs.setString(parameterIndex++, engineId);
		engineConceptPs.setString(parameterIndex++, parentSemossName);
		engineConceptPs.setString(parameterIndex++, propertySemossName);
		engineConceptPs.setString(parameterIndex++, parentPhysicalName);
		engineConceptPs.setString(parameterIndex++, parentEngineConceptGuid);
		engineConceptPs.setString(parameterIndex++, parentConceptGuid);
		engineConceptPs.setString(parameterIndex++, propertyPhysicalInstance);
		engineConceptPs.setString(parameterIndex++, enginePropertyGuid);
		engineConceptPs.setString(parameterIndex++, propertyGuid);
		engineConceptPs.setBoolean(parameterIndex++, false);
		engineConceptPs.setBoolean(parameterIndex++, false);
		engineConceptPs.setString(parameterIndex++, dataTypes[0]);
		engineConceptPs.setString(parameterIndex++, dataTypes[1]);
		engineConceptPs.setString(parameterIndex++, adtlDataType);
		engineConceptPs.addBatch();

		{
			// add the conceptual as a logical name to the physical name id
			parameterIndex = 1;
			conceptMetaDataPs.setString(parameterIndex++, enginePropertyGuid);
			conceptMetaDataPs.setString(parameterIndex++, "logical");
			conceptMetaDataPs.setString(parameterIndex++, propertyConceptualName.toLowerCase());
			conceptMetaDataPs.addBatch();

			// add the logical to the physical name id
			if (!logicals.isEmpty()) {
				for (String logical : logicals) {
					parameterIndex = 1;
					conceptMetaDataPs.setString(parameterIndex++, enginePropertyGuid);
					conceptMetaDataPs.setString(parameterIndex++, "logical");
					conceptMetaDataPs.setString(parameterIndex++, logical.toLowerCase());
					conceptMetaDataPs.addBatch();
				}
			}
			// add the description to the physical name id
			String desc = owlReader.getDescription(propertyPhysicalUri);
			if (desc != null && !desc.trim().isEmpty()) {
				desc = desc.trim();
				// A description can have 20,000 characters. A longer one is cut and ends in
				// dots.
				if (desc.length() > 20_000) {
					desc = desc.substring(0, 19_996) + "...";
				}
				parameterIndex = 1;
				conceptMetaDataPs.setString(parameterIndex++, enginePropertyGuid);
				conceptMetaDataPs.setString(parameterIndex++, "description");
				conceptMetaDataPs.setString(parameterIndex++, desc);
				conceptMetaDataPs.addBatch();
			}
		}
	}

	/**
	 * Reads the data type of a concept or property and finds the basic type that it
	 * belongs to: BOOLEAN, INT, DOUBLE, DATE, TIMESTAMP or STRING.
	 *
	 * @param physicalUri the physical URI of the concept or property
	 * @param owlReader   reads the OWL of the database
	 * @return an array with the type as the OWL has it and the basic type. Both are
	 *         null when the OWL has no type
	 */
	private String[] getDataType(String physicalUri, ReadOnlyOWLEngine owlReader) {
		String dataType = "";
		String originalType = "";
		if (owlReader != null) {
			dataType = owlReader.getDataTypes(physicalUri);
			if (dataType == null) {
				// this is the case for a table in RDBMS
				// or the fake root name in JSON
				return new String[] { null, null };
			} else {
				// The OWL writes a type with TYPE: in front of it. The original type keeps it.
				originalType = dataType;
				dataType = dataType.replace("TYPE:", "");
			}
		}

		// Many databases have their own type names, so bring them down to a few basic
		// types. STRING is used for everything that is not known.
		if (Utility.isBoolean(dataType)) {
			dataType = "BOOLEAN";
		} else if (Utility.isIntegerType(dataType)) {
			dataType = "INT";
		} else if (Utility.isDoubleType(dataType)) {
			dataType = "DOUBLE";
		} else if (Utility.isDateType(dataType)) {
			dataType = "DATE";
		} else if (Utility.isTimeStamp(dataType)) {
			dataType = "TIMESTAMP";
		} else {
			dataType = "STRING";
		}

		return new String[] { originalType, dataType };
	}

	/**
	 * Reads the additional data type of a concept or property.
	 *
	 * @param physicalUri the physical URI of the concept or property
	 * @param owlReader   reads the OWL of the database
	 * @return the additional type, or null when there is none or when there is no
	 *         reader
	 */
	private String getAdtlDataType(String physicalUri, ReadOnlyOWLEngine owlReader) {
		if (owlReader != null) {
			return owlReader.getAdtlDataTypes(physicalUri);
		}
		return null;
	}

	/**
	 * Adds a relationship between two concepts to the insert batches. It gets a row
	 * in RELATION when the pair of names has no id yet, and always gets a row in
	 * ENGINERELATION. The concepts have to be added first, because their ids are
	 * read from {@link #conceptIdHash}.
	 *
	 * @param relationPs       the insert into RELATION
	 * @param engineRelationPs the insert into ENGINERELATION
	 * @param engineName       the name of the database
	 * @param relationship     the physical URI of the start concept, the physical
	 *                         URI of the end concept and the URI of the
	 *                         relationship, in this order
	 * @param owlReader        reads the OWL of the database
	 * @throws SQLException when a row cannot be added to a batch
	 */
	private void masterRelationship(PreparedStatement relationPs, PreparedStatement engineRelationPs, String engineName,
			String[] relationship, ReadOnlyOWLEngine owlReader) throws SQLException {
		int parameterIndex = 1;

		String startNodePhysicalUri = relationship[0];
		String endNodePhysicalUri = relationship[1];
		String relationshipUri = relationship[2];

		// note, we have already looped through all the different nodes within the
		// engine
		// so there is nothing to check with regards to seeing if a concept id is not
		// already there

		// Get the physical name and the pixel name of both concepts.
		// start node
		String startNodePhysicalInstance = Utility.getInstanceName(startNodePhysicalUri);
		String pixelStartNodeUri = owlReader.getConceptPixelUriFromPhysicalUri(startNodePhysicalUri);
		String pixelStartNodeName = Utility.getInstanceName(pixelStartNodeUri);
		// end node
		String endNodePhysicalInstance = Utility.getInstanceName(endNodePhysicalUri);
		String pixelEndNodeUri = owlReader.getConceptPixelUriFromPhysicalUri(endNodePhysicalUri);
		String pixelEndNodeName = Utility.getInstanceName(pixelEndNodeUri);

		String relationGuid = null;
		// The RELATION TABLE is engine agnostic
		// So we need to check and see if this relationship has already been added or
		// not
		if (this.conceptIdHash.containsKey(pixelStartNodeName + "_" + pixelEndNodeName + "_RELATION")) {
			relationGuid = this.conceptIdHash.get(pixelStartNodeName + "_" + pixelEndNodeName + "_RELATION");
		} else {
			// we need to create it
			relationGuid = UUID.randomUUID().toString();

			// store it in the hash
			this.conceptIdHash.put(pixelStartNodeName + "_" + pixelEndNodeName + "_RELATION", relationGuid);
			String startConceptualGuid = this.conceptIdHash.get(pixelStartNodeName + "_CONCEPTUAL");
			String endConceptualGuid = this.conceptIdHash.get(pixelEndNodeName + "_CONCEPTUAL");

			parameterIndex = 1;
			relationPs.setString(parameterIndex++, relationGuid);
			relationPs.setString(parameterIndex++, startConceptualGuid);
			relationPs.setString(parameterIndex++, endConceptualGuid);
			relationPs.setString(parameterIndex++, "");
			relationPs.addBatch();
		}

		// Every relationship of the database gets its own ENGINERELATION row. It points
		// to the ENGINECONCEPT rows of the two tables.
		String startConceptGuid = this.conceptIdHash.get(engineName + "_" + startNodePhysicalInstance + "_PHYSICAL");
		String endConceptGuid = this.conceptIdHash.get(engineName + "_" + endNodePhysicalInstance + "_PHYSICAL");
		String engineId = this.conceptIdHash.get(engineName + "_ENGINE");
		String engineRelationGuid = UUID.randomUUID().toString();

		parameterIndex = 1;
		engineRelationPs.setString(parameterIndex++, engineId);
		engineRelationPs.setString(parameterIndex++, relationGuid);
		engineRelationPs.setString(parameterIndex++, engineRelationGuid);
		engineRelationPs.setString(parameterIndex++, startConceptGuid);
		engineRelationPs.setString(parameterIndex++, endConceptGuid);
		engineRelationPs.setString(parameterIndex++, pixelStartNodeName);
		engineRelationPs.setString(parameterIndex++, pixelEndNodeName);
		engineRelationPs.setString(parameterIndex++, Utility.getInstanceName(relationshipUri));
		engineRelationPs.addBatch();
	}

	///////////////////////////////////////////////////////////////////////////
	///////////////////////////////////////////////////////////////////////////
	///////////////////////////////////////////////////////////////////////////
	///////////////////////////////////////////////////////////////////////////
	///////////////////////////////////////////////////////////////////////////

	/**
	 * Saves an X-ray config under a file name. When a config with this file name
	 * exists it is updated, otherwise a row is inserted. An error is logged and not
	 * passed on.
	 *
	 * @param config   the text of the config
	 * @param fileName the name of the config
	 */
	public void addXrayConfig(String config, String fileName) {
		IRDBMSEngine localMaster = SystemEngineRegistry.getLocalMasterDb();
		Connection conn = null;
		PreparedStatement ps = null;
		try {
			conn = localMaster.getConnection();
			String configFile = MasterDatabaseUtility.getXrayConfigFile(fileName);
			// The text is empty when there is no config with this file name.
			if (configFile.length() > 0) {
				// create update statement
				ps = conn.prepareStatement("UPDATE xrayconfigs SET config=? WHERE filename=?");
				ps.setString(1, config);
				ps.setString(2, fileName);
				ps.execute();
			} else {
				// make new insert
				ps = conn.prepareStatement("INSERT INTO xrayconfig (filename, config) VALUES(?, ?)");
				ps.setString(1, fileName);
				ps.setString(2, config);
				ps.execute();
			}
			if (!ps.getConnection().getAutoCommit()) {
				ps.getConnection().commit();
			}
		} catch (Exception e) {
			classLogger.error("Failed to save the xray config {}", Utility.cleanLogString(fileName), e);
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(localMaster, conn, ps, null);
		}
	}

	/**
	 * Saves one metadata value of a concept, such as its description. When the
	 * concept already has a value for the key it is updated, otherwise a row is
	 * inserted. An {@link SQLException} is logged and gives false. This method does
	 * not commit.
	 *
	 * @param engineId the id of the database
	 * @param concept  the conceptual name of the concept
	 * @param key      the kind of metadata
	 * @param value    the metadata value
	 * @return for an update, whether a row was changed. For an insert, the result
	 *         of {@link PreparedStatement#execute()}, which is only true for a
	 *         statement that gives back rows
	 */
	public boolean addMetadata(String engineId, String concept, String key, String value) {
		boolean valid = false;
		String tableName = Constants.CONCEPT_METADATA_TABLE;
		String[] colNames = new String[] { Constants.LM_PHYSICAL_NAME_ID, Constants.LM_META_KEY,
				Constants.LM_META_VALUE };
		String localConceptID = MasterDatabaseUtility.getPhysicalConceptId(engineId, concept);

		IRDBMSEngine localMaster = SystemEngineRegistry.getLocalMasterDb();
		AbstractSqlQueryUtil queryUtil = localMaster.getQueryUtil();
		Connection conn = null;
		PreparedStatement stmt = null;
		try {
			conn = localMaster.getConnection();
			// check if key exists
			String duplicateCheck = MasterDatabaseUtility.getMetadataValue(engineId, concept, key);
			if (duplicateCheck == null) {
				stmt = conn.prepareStatement(queryUtil.createInsertPreparedStatementString(tableName, colNames));
				stmt.setString(1, localConceptID);
				stmt.setString(2, key);
				// METAVALUE is a CLOB column (long text). Databases write a CLOB in different
				// ways, so the query util of the database sets it.
				queryUtil.handleInsertionOfClob(conn, stmt, value, 3, new Gson());
				valid = stmt.execute();
			}
			// update
			else {
				String updateSql = "UPDATE " + Constants.CONCEPT_METADATA_TABLE + " SET " + Constants.LM_META_VALUE
						+ " = ? " + " WHERE " + Constants.LM_PHYSICAL_NAME_ID + " = ? " + " AND "
						+ Constants.LM_META_KEY + " = ? ";
				stmt = conn.prepareStatement(updateSql);
				queryUtil.handleInsertionOfClob(conn, stmt, value, 1, new Gson());
				stmt.setString(2, localConceptID);
				stmt.setString(3, key);
				int validInsert = stmt.executeUpdate();
				if (validInsert > 0) {
					valid = true;
				}
			}
		} catch (SQLException | UnsupportedEncodingException e) {
			classLogger.error("Failed to save the metadata {} of concept {} in engine {}", Utility.cleanLogString(key),
					Utility.cleanLogString(concept), Utility.cleanLogString(engineId), e);
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(localMaster, conn, stmt, null);
		}
		return valid;
	}

	//////////////////////////////////////////////////////////////////////////////////////
	//////////////////////////////////////////////////////////////////////////////////////
	//////////////////////////////////////////////////////////////////////////////////////
	//////////////////////////////////////////////////////////////////////////////////////
	//////////////////////////////////////////////////////////////////////////////////////

	/**
	 * 
	 * @param args
	 * @throws IOException
	 */
//    public static void main(String[] args) throws IOException {
//        // load the RDF map for testing purposes
//        String rdfMapDir = "C:/Users/pkapaleeswaran/Workspacej3/SemossDev";
//        // System.getProperty("user.dir")
//        DIHelper.getInstance().loadCoreProp(rdfMapDir + "/RDF_Map.prop");
//
//        final String WS_DIRECTORY = "C:/Users/pkapaleeswaran/Workspacej3";
//        final String DB_DIRECTORY = WS_DIRECTORY + "/SemossWeb/db";
//
//        // load the local master database
//        Properties localMasterProp = loadEngineProp(DB_DIRECTORY, Constants.LOCAL_MASTER_DB);
//        IDatabaseEngine localMaster = Utility.loadDatabase(determineSmssPath(DB_DIRECTORY, Constants.LOCAL_MASTER_DB), localMasterProp);
//
//        // test loading in a new engine to the master database
//
//        // get the new engine
//        String engineName = "Mv1";
//        Properties engineProp = loadEngineProp(DB_DIRECTORY, engineName);
//        Utility.loadDatabase(determineSmssPath(DB_DIRECTORY, engineName), engineProp);
//
//        // delete the engine from the master db so that we can re-add it fresh for
//        // testing purposes
//        DeleteFromMasterDB deleter = new DeleteFromMasterDB();
//        deleter.deleteEngineRDBMS(engineName);
//
//        String engineName2 = "actor";
//        Properties engineProp2 = loadEngineProp(DB_DIRECTORY, engineName2);
//        Utility.loadDatabase(determineSmssPath(DB_DIRECTORY, engineName), engineProp);
//
//        // delete the engine from the master db so that we can re-add it fresh for
//        // testing purposes
//        deleter = new DeleteFromMasterDB();
//        deleter.deleteEngineRDBMS(engineName);
//
//        // test registering the engine
//        AddToMasterDB adder = new AddToMasterDB();
//        adder.registerEngineLocal(engineProp);
//        adder.registerEngineLocal(engineProp2);
//    }

	/**
	 * Loads the properties of a database from its smss file.
	 *
	 * @param DB_DIRECTORY the folder with the smss files
	 * @param engineName   the name of the database
	 * @return the properties from the file
	 * @throws IOException when the file does not exist or cannot be read
	 */
	private static Properties loadEngineProp(final String DB_DIRECTORY, String engineName) throws IOException {
		try (FileInputStream fis = new FileInputStream(new File(determineSmssPath(DB_DIRECTORY, engineName)))) {
			Properties prop = new Properties();
			prop.load(fis);
			return prop;
		}
	}

	/**
	 * Builds the path of the smss file of a database.
	 *
	 * @param DB_DIRECTORY the folder with the smss files
	 * @param engineName   the name of the database, which is also the name of the
	 *                     file
	 * @return the path of the file
	 */
	private static String determineSmssPath(final String DB_DIRECTORY, String engineName) {
		return DB_DIRECTORY + "/" + engineName + ".smss";
	}

}
