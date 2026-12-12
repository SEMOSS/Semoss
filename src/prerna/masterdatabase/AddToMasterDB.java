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
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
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
import prerna.engine.impl.rdf.RDFFileSesameEngine;
import prerna.masterdatabase.utility.MasterDatabaseUtility;
import prerna.masterdatabase.utility.MetadataUtility;
import prerna.reactor.masterdatabase.GenerateMetamodelUtility;
import prerna.util.ConnectionUtils;
import prerna.util.Constants;
import prerna.util.LocalMasterConceptIdHash;
import prerna.util.SystemEngineRegistry;
import prerna.util.Utility;
import prerna.util.sql.AbstractSqlQueryUtil;

public class AddToMasterDB {

	private static final Logger classLogger = LogManager.getLogger(AddToMasterDB.class);

	private LocalMasterConceptIdHash conceptIdHash = null;

	/**
	 * Logical names (lower case) already known for a conceptual name, for the
	 * duration of one engine sync. Each conceptual name is read from the local
	 * master at most once instead of once for every concept/property that uses it,
	 * and names added during the sync are tracked here so they are not inserted
	 * twice.
	 */
	private final Map<String, Set<String>> knownLogicalNames = new HashMap<>();

	/**
	 * Whether {@link #knownLogicalNames} holds every conceptual name in the local
	 * master, so a name that is not in it has no logical names yet and need not be
	 * looked up.
	 */
	private boolean knownLogicalNamesPreloaded = false;

	/*
	 *
	 * 
	 * a. Need multiple primary keys b. Need a way to specify property with same
	 * name across the multiple concepts c. Need for multiple foreign keys d. Being
	 * able to handle loop elegantly e. Being able to link based on multiple keys
	 * i.e. I should be able to query the database through 2 keys instead of one f.
	 * Same as e. but also being able to do it across tables on create g. Need a way
	 * to tag instance level data so it can be compared and new recommendations can
	 * be made i.e. being able to send the data. Need some way of doing a PKI so the
	 * actual data is never sent
	 *
	 *
	 */

	/**
	 * 
	 * @param smssFile
	 * @param prop
	 * @return
	 */
	public boolean registerEngineLocal(String smssFile, Properties prop) {
		String engineId = prop.getProperty(Constants.ENGINE);
		if (engineId == null) {
			engineId = UUID.randomUUID().toString();
		}
		return registerEngineLocal(smssFile, prop, engineId);
	}

	/**
	 * 
	 * @param smssFile
	 * @param prop
	 * @param engineId
	 * @return
	 */
	public boolean registerEngineLocal(String smssFile, Properties prop, String engineId) {
		// the whole sync, so a removal of the rows nothing refers to cannot find the
		// ids it reuses unreferenced between its CONCEPT rows and its ENGINECONCEPT rows
		LocalMasterSyncLock.LOCK.lock();
		try {
			return registerEngineLocalUnlocked(smssFile, prop, engineId);
		} finally {
			LocalMasterSyncLock.LOCK.unlock();
		}
	}

	private boolean registerEngineLocalUnlocked(String smssFile, Properties prop, String engineId) {
		// we want to load in the OWL for the engine we want to synchronize into the
		// the local master
		// get the owl relative path from the base folder to get the full path
		String owlFile = SmssUtilities.getOwlFile(smssFile, prop).getAbsolutePath();
		if (!new File(owlFile).exists()) {
			classLogger.warn(
					"Attempting to load engine " + engineId + " into the local master but the OWL File does not exist");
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
		RDFFileSesameEngine rfse = null;
		try {
			conn = localMaster.getConnection();
			conceptIdHash = LocalMasterConceptIdHash.getInstance();
			knownLogicalNames.clear();
			preloadKnownLogicalNames();

			String engineName = prop.getProperty(Constants.ENGINE_ALIAS);
			if (engineName == null) {
				engineName = engineId;
			}
			// owl is stored as RDF/XML file
			rfse = new RDFFileSesameEngine();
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
			// insert the engine first
			// engine is a type of engine
			// keep the engine URI
			classLogger.info("Starting to synchronize engine ::: " + Utility.cleanLogString(engineName));

			// grab the engine type
			// if it is RDBMS vs RDF
			IDatabaseEngine.DATABASE_TYPE dbType = null;
			String engineTypeString = null;
			String propEngType = prop.getProperty("ENGINE_TYPE");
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
				dbType = IDatabaseEngine.DATABASE_TYPE.SESAME;
				engineTypeString = "TYPE:RDF";
			}

			this.conceptIdHash.put(engineName + "_ENGINE", engineId);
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

			// get the list of all the physical names
			// false denotes getting the physical names
			List<String> concepts = owlReader.getPhysicalConcepts();
			List<String[]> relationships = owlReader.getPhysicalRelationships();
			classLogger.info("For engine " + Utility.cleanLogString(engineName) + " : Total Concepts Found = "
					+ concepts.size());
			classLogger.info("For engine " + Utility.cleanLogString(engineName) + " : Total Relationships Found = "
					+ relationships.size());

			String conceptPsQuery = "INSERT INTO CONCEPT (LOCALCONCEPTID, CONCEPTUALNAME, LOGICALNAME, DOMAINNAME, GLOBALID) VALUES (?,?,?,?,?)";
			String engineConceptPsQuery = "INSERT INTO ENGINECONCEPT (ENGINE, PARENTSEMOSSNAME, SEMOSSNAME, PARENTPHYSICALNAME, "
					+ "PARENTPHYSICALNAMEID, PARENTLOCALCONCEPTID, PHYSICALNAME, PHYSICALNAMEID, LOCALCONCEPTID, "
					+ "IGNORE_DATA, PK, ORIGINAL_TYPE, PROPERTY_TYPE, ADDITIONAL_TYPE) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)";
			String conceptMetadataPsQuery = "INSERT INTO CONCEPTMETADATA (" + Constants.LM_PHYSICAL_NAME_ID + ", "
					+ Constants.LM_META_KEY + ", " + Constants.LM_META_VALUE + ") VALUES (?,?,?)";

			conceptPs = conn.prepareStatement(conceptPsQuery);
			engineConceptPs = conn.prepareStatement(engineConceptPsQuery);
			conceptMetaDataPs = conn.prepareStatement(conceptMetadataPsQuery);

			// iterate through all the concepts to insert into the local master
			for (int conceptIndex = 0; conceptIndex < concepts.size(); conceptIndex++) {
				String conceptPhysicalUri = concepts.get(conceptIndex);
				classLogger.debug("Processing concept ::: " + conceptPhysicalUri);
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
				classLogger.debug("Processing relationship ::: " + Arrays.toString(relationshipToInsert));
				masterRelationship(relationPs, engineRelationPs, engineName, relationshipToInsert, owlReader);
			}

			// sync metamodel position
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
			classLogger.error(Constants.STACKTRACE, e);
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
					classLogger.error(Constants.STACKTRACE, e);
				}
			}
		}
	}

	/**
	 * Logical names already stored for a conceptual name. Read from the local
	 * master the first time a name is seen in this sync and cached after that.
	 */
	private Set<String> getKnownLogicalNames(String conceptualName) {
		Set<String> known = this.knownLogicalNames.get(conceptualName);
		if (known == null) {
			known = new HashSet<>();
			// when every name was preloaded, one that is missing has none yet
			if (!this.knownLogicalNamesPreloaded) {
				for (String logical : MasterDatabaseUtility.getAllLogicalNamesFromConceptualRDBMS(conceptualName)) {
					if (logical != null) {
						known.add(logical.toLowerCase());
					}
				}
			}
			this.knownLogicalNames.put(conceptualName, known);
		}
		return known;
	}

	/**
	 * Reads the logical names of every conceptual name from the local master in
	 * one query, instead of a query for each name as the sync meets it, which is
	 * thousands of round trips for a large database. When the query fails, the
	 * names are read one at a time.
	 */
	private void preloadKnownLogicalNames() {
		this.knownLogicalNamesPreloaded = false;
		long start = System.currentTimeMillis();
		try {
			Map<String, List<String>> all = MasterDatabaseUtility.getAllLogicalNamesByConceptualName();
			for (Map.Entry<String, List<String>> entry : all.entrySet()) {
				Set<String> known = new HashSet<>();
				for (String logical : entry.getValue()) {
					known.add(logical.toLowerCase());
				}
				this.knownLogicalNames.put(entry.getKey(), known);
			}
			this.knownLogicalNamesPreloaded = true;
			classLogger.info("Preloaded the logical names of {} conceptual names in {} ms", all.size(),
					System.currentTimeMillis() - start);
		} catch (Exception e) {
			this.knownLogicalNames.clear();
			classLogger.warn("Failed to preload the logical names, so reading them one conceptual name at a time", e);
		}
	}

	/**
	 * Gets the id to use for a concept or property in the CONCEPT table and queues
	 * the CONCEPT rows that are missing for it.
	 *
	 * Logical names are stored lower case, so they are compared lower case. The
	 * previous comparison used the raw name, which never matched a name with an
	 * upper case character and added another copy of that row on every sync.
	 *
	 * @param conceptPs      batch for the CONCEPT table
	 * @param hashKey        key of the id in the concept id hash
	 * @param conceptualName the conceptual name
	 * @param logicals       the logical names the OWL has for the conceptual name
	 * @return the id of the concept
	 * @throws SQLException
	 */
	private String resolveConceptGuid(PreparedStatement conceptPs, String hashKey, String conceptualName,
			Set<String> logicals) throws SQLException {
		Set<String> known = getKnownLogicalNames(conceptualName);

		if (this.conceptIdHash.containsKey(hashKey)) {
			// this concept already exists
			// so we will just grab the ID
			String guid = this.conceptIdHash.get(hashKey);
			// and add the logical names it does not have yet
			for (String logical : logicals) {
				String lowerLogical = logical.toLowerCase();
				if (known.add(lowerLogical)) {
					addConceptRow(conceptPs, guid, conceptualName, lowerLogical);
				}
			}
			return guid;
		}

		// we need to create a new one
		String guid = UUID.randomUUID().toString();
		// store it in the hash
		this.conceptIdHash.put(hashKey, guid);
		// now insert it into the table
		// TODO: we need to also store multiple logical names at some point
		// right now, default is to add the conceptual name as a logical name
		// and then all the logical names
		Set<String> toInsert = new LinkedHashSet<>();
		toInsert.add(conceptualName.toLowerCase());
		for (String logical : logicals) {
			toInsert.add(logical.toLowerCase());
		}
		for (String lowerLogical : toInsert) {
			addConceptRow(conceptPs, guid, conceptualName, lowerLogical);
		}
		known.addAll(toInsert);
		return guid;
	}

	private void addConceptRow(PreparedStatement conceptPs, String guid, String conceptualName, String logicalName)
			throws SQLException {
		int parameterIndex = 1;
		conceptPs.setString(parameterIndex++, guid);
		conceptPs.setString(parameterIndex++, conceptualName);
		conceptPs.setString(parameterIndex++, logicalName);
		conceptPs.setString(parameterIndex++, "NewDomain");
		conceptPs.setString(parameterIndex++, "");
		conceptPs.addBatch();
	}

	/**
	 * Will add a concept and all of its properties into the local master This will
	 * add the following information: The concept into the CONCEPT TABLE if it does
	 * not already exist The properties of the concept into the CONCEPT TABLE if it
	 * does not already exist The concept into the ENGINECONCEPT TABLE The
	 * properties of the concept into the ENGINECONCEPT TABLE Since we are adding a
	 * new engine, we do not need to check if the concept/properties exist in the
	 * ENGINECONEPT TABLE
	 *
	 * @param conceptPs
	 * @param engineConceptPs
	 * @param conceptMetaDataPs
	 * @param engineName
	 * @param conceptPhysicalUri
	 * @param owlReader
	 * @param dbType
	 * @throws SQLException
	 */
	private void masterConcept(PreparedStatement conceptPs, PreparedStatement engineConceptPs,
			PreparedStatement conceptMetaDataPs, String engineName, String conceptPhysicalUri,
			ReadOnlyOWLEngine owlReader, IDatabaseEngine.DATABASE_TYPE dbType) throws SQLException {
		int parameterIndex = 1;

		// I need to add the concept into the CONCEPT table
		// The CONCEPT table is engine agnostic
		// So if I have Movie_RDBMS and Movie_RDF, and both have Title
		// it will only be added once into this table

		// so grab the conceptual name
		String conceptPixelUri = owlReader.getConceptPixelUriFromPhysicalUri(conceptPhysicalUri);
		String semossName = Utility.getInstanceName(conceptPixelUri);

		// grab the conceptual name
		// grab the logical names
		String conceptualName = owlReader.getConceptualName(conceptPhysicalUri);
		Set<String> logicals = owlReader.getLogicalNames(conceptPhysicalUri);
		// and check if it is already there or not
		String conceptGuid = resolveConceptGuid(conceptPs, conceptualName + "_CONCEPTUAL", conceptualName, logicals);

		// now that we have either retrieved an existing concept id or made a new one
		// we can add this to the ENGINECONCEPT table
		// but we need to grab some additional information

		// a concept (or table) in RDBMS/R has no meaning - the data is in the
		// properties (columns)
		boolean ignoreData = MetadataUtility.ignoreConceptData(dbType);

		// generate a new id for the concept
		String engineConceptGuid = UUID.randomUUID().toString();
		// grab the data type of the concept
		String[] dataTypes = getDataType(conceptPhysicalUri, owlReader);
		// grab the data type of the concept
		String adtlDataType = getAdtlDataType(conceptPhysicalUri, owlReader);
		// get the physical name
		String conceptPhysicalInstance = Utility.getInstanceName(conceptPhysicalUri);
		// get the engine id
		String engineId = this.conceptIdHash.get(engineName + "_ENGINE");

		// this is a concept
		// and it has no parent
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

		// now we need to add the properties for this concept + engine
		List<String> properties = owlReader.getPropertyUris4PhysicalUri(conceptPhysicalUri);
		for (int propIndex = 0; propIndex < properties.size(); propIndex++) {
			String propertyPhysicalUri = properties.get(propIndex);
			classLogger.debug("For concept = " + conceptPhysicalUri + ", adding property ::: " + propertyPhysicalUri);
			masterProperty(conceptPs, engineConceptPs, conceptMetaDataPs, engineName, conceptPhysicalUri,
					propertyPhysicalUri, engineConceptGuid, conceptPhysicalInstance, conceptGuid, semossName, owlReader,
					dbType);
		}
	}

	/**
	 * Will add a property for a given concept into the local master This will add
	 * the following information: The property into the CONCEPT TABLE if it does not
	 * already exist The property into the ENGINECONCEPT TABLE Since we are adding a
	 * new engine, we do not need to check if the properties exist in the
	 * ENGINECONEPT TABLE
	 *
	 * @param conceptPs
	 * @param engineConceptPs
	 * @param conceptMetaDataPs
	 * @param engineName
	 * @param conceptPhysicalUri
	 * @param propertyPhysicalUri
	 * @param parentEngineConceptGuid
	 * @param parentPhysicalName
	 * @param parentConceptGuid
	 * @param parentSemossName
	 * @param owlReader
	 * @param dbType
	 * @throws SQLException
	 */
	private void masterProperty(PreparedStatement conceptPs, PreparedStatement engineConceptPs,
			PreparedStatement conceptMetaDataPs, String engineName, String conceptPhysicalUri,
			String propertyPhysicalUri, String parentEngineConceptGuid, String parentPhysicalName,
			String parentConceptGuid, String parentSemossName, ReadOnlyOWLEngine owlReader,
			IDatabaseEngine.DATABASE_TYPE dbType) throws SQLException {
		int parameterIndex = 1;
		// I need to add the property into the CONCEPT table
		// The CONCEPT table is engine agnostic
		// So if I have Movie_RDBMS and Movie_RDF, and both have Title with property
		// Movie_Budget
		// the property it will only be added once into this table

		// so grab the conceptual name
		String propertyPixelUri = owlReader.getPropertyPixelUriFromPhysicalUri(conceptPhysicalUri, propertyPhysicalUri);
		// pixel URI is always column/table
		String propertySemossName = Utility.getClassName(propertyPixelUri);

		// grab the conceptual name
		// grab the logical names
		String propertyConceptualName = owlReader.getConceptualName(propertyPhysicalUri);
		Set<String> logicals = owlReader.getLogicalNames(propertyPhysicalUri);

		// and check if it is already there or not
		String propertyGuid = resolveConceptGuid(conceptPs, propertyConceptualName, propertyConceptualName, logicals);

		// now that we have either retrieved an existing property id or made a new one
		// we can add this to the ENGINECONCEPT table
		// but we need to grab some additional information

		// generate a new id for the concept
		String enginePropertyGuid = UUID.randomUUID().toString();
		// grab the data type of the concept
		String[] dataTypes = getDataType(propertyPhysicalUri, owlReader);
		// grab the data type of the concept
		String adtlDataType = getAdtlDataType(propertyPhysicalUri, owlReader);
		// get the physical name
		// need to account for differences in how this is stored between
		// rdbms vs. graph databases
		String propertyPhysicalInstance = null;
		if (dbType == IDatabaseEngine.DATABASE_TYPE.RDBMS || dbType == IDatabaseEngine.DATABASE_TYPE.R) {
			propertyPhysicalInstance = Utility.getClassName(propertyPhysicalUri);
		}
		if (propertyPhysicalInstance == null || propertyPhysicalInstance.equalsIgnoreCase("Contains")) {
			propertyPhysicalInstance = Utility.getInstanceName(propertyPhysicalUri);
		}
		// get the engine id
		String engineId = this.conceptIdHash.get(engineName + "_ENGINE");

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
	 * Get the original and high-level datatype for a concept or property
	 *
	 * @param physicalUri
	 * @param owlReader
	 * @return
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
				originalType = dataType;
				dataType = dataType.replace("TYPE:", "");
			}
		}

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
	 * 
	 * @param physicalUri
	 * @param owlReader
	 * @return
	 */
	private String getAdtlDataType(String physicalUri, ReadOnlyOWLEngine owlReader) {
		if (owlReader != null) {
			return owlReader.getAdtlDataTypes(physicalUri);
		}
		return null;
	}

	/**
	 * Master a relationship into the local master Relationship array is
	 * [startNodePhysicalUri, endNodePhysicalUri, relationshipUri]
	 *
	 * @param relationPs
	 * @param engineRelationPs
	 * @param engineName
	 * @param relationship
	 * @param owlReader
	 * @throws SQLException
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

		// grab the conceptual names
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

		// since we are adding a new engine
		// there is no check needed
		// just add the engine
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
	 * Creates a new table xrayconfigs inserts filesName and config file string
	 * 
	 * @param config
	 * @param fileName
	 */
	public void addXrayConfig(String config, String fileName) {
		// make statements
		// create table to local master
		// check if fileName exists
		IRDBMSEngine localMaster = SystemEngineRegistry.getLocalMasterDb();
		Connection conn = null;
		PreparedStatement ps = null;
		try {
			conn = localMaster.getConnection();
			String configFile = MasterDatabaseUtility.getXrayConfigFile(fileName);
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
			classLogger.error(Constants.STACKTRACE, e);
		} finally {
			ConnectionUtils.closeAllConnectionsIfPooling(localMaster, conn, ps, null);
		}
	}

	/**
	 * Adds row to metadata table ex localConceptID, key, value
	 * 
	 * @param engineId
	 * @param concept
	 * @param key
	 * @param value
	 * @return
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
		} catch (SQLException e) {
			classLogger.error(Constants.STACKTRACE, e);
		} catch (UnsupportedEncodingException e) {
			classLogger.error(Constants.STACKTRACE, e);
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
	 * 
	 * @param DB_DIRECTORY
	 * @param engineName
	 * @return
	 * @throws IOException
	 */
	private static Properties loadEngineProp(final String DB_DIRECTORY, String engineName) throws IOException {
		try (FileInputStream fis = new FileInputStream(new File(determineSmssPath(DB_DIRECTORY, engineName)))) {
			Properties prop = new Properties();
			prop.load(fis);
			return prop;
		}
	}

	/**
	 * 
	 * @param DB_DIRECTORY
	 * @param engineName
	 * @return
	 */
	private static String determineSmssPath(final String DB_DIRECTORY, String engineName) {
		return DB_DIRECTORY + "/" + engineName + ".smss";
	}

}
