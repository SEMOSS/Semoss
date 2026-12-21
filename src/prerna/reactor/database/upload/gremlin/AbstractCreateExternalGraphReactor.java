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
package prerna.reactor.database.upload.gremlin;

import java.io.File;
import java.io.IOException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import org.apache.commons.io.FileUtils;
import org.apache.logging.log4j.Logger;

import prerna.algorithm.api.SemossDataType;
import prerna.auth.User;
import prerna.auth.utils.AbstractSecurityUtils;
import prerna.auth.utils.CatalogAdminSettings;
import prerna.auth.utils.CatalogAdminSettings.Operation;
import prerna.auth.utils.CatalogAdminSettings.Resource;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.auth.utils.SecurityEngineUtils;
import prerna.auth.utils.SecurityQueryUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IEngine;
import prerna.engine.impl.owl.WriteOWLEngine;
import prerna.reactor.AbstractReactor;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.InternalUtility;
import prerna.util.UploadUtilities;

public abstract class AbstractCreateExternalGraphReactor extends AbstractReactor {

	protected static final String DIR_SEPARATOR = java.nio.file.FileSystems.getDefault().getSeparator();

	private Logger classLogger;

	protected transient String newDatabaseId;
	protected transient String newDatabaseName;
	protected transient IDatabaseEngine database;
	protected transient File databaseFolder;
	protected transient File tempSmss;
	protected transient File smssFile;

	protected Map<String, String> typeMap = new HashMap<>();
	protected Map<String, String> nameMap = new HashMap<>();

	@Override
	public NounMetadata execute() {
		User user = requireUser();

		// throw error is user doesn't have rights to publish new databases
		if (AbstractSecurityUtils.adminSetPublisher() && !SecurityQueryUtils.userIsPublisher(this.insight.getUser())) {
			throwUserNotPublisherError();
		}

		// When adding databases is kept for admins, a user who is not an admin is
		// refused
		if (CatalogAdminSettings.adminOnly(Resource.DATABASE, Operation.ADD) && !SecurityAdminUtils.userIsAdmin(user)) {
			throwFunctionalityOnlyExposedForAdminsError();
		}

		organizeKeys();

		this.classLogger = getLogger(this.getClass().getName());
		this.newDatabaseId = UUID.randomUUID().toString();
		// Each run of whitespace in the name becomes an underscore; the name also
		// names the database folder and smss file
		this.newDatabaseName = this.keyValue.get(ReactorKeysEnum.DATABASE.getKey()).trim().replaceAll("\\s+", "_");

		boolean error = false;
		try {
			// this does the database specific load
			generateNewDatabase(user);
			// generate the actual engine
			this.database = generateEngine();

			// add to DIHelper
			UploadUtilities.addEngineToDIHelper(this.newDatabaseId, this.newDatabaseName, this.database, this.smssFile);
			// synchronize the engine metadata
			InternalUtility.synchronizeEngineMetadata(this.newDatabaseId);

			// updateMetadata in generateNewDatabase adds the security row; this gives
			// the user the owner rows on it
			SecurityEngineUtils.addEngineOwner(user, this.newDatabaseId);

			ClusterUtil.pushEngine(this.newDatabaseId);
		} catch (Exception e) {
			classLogger.error("Failed to create external graph database {} ({})", this.newDatabaseName,
					this.newDatabaseId, e);
			error = true;
			if (e instanceof SemossPixelException) {
				throw (SemossPixelException) e;
			} else {
				NounMetadata noun = new NounMetadata(e.getMessage(), PixelDataType.CONST_STRING,
						PixelOperationType.ERROR);
				SemossPixelException err = new SemossPixelException(noun);
				err.setContinueThreadOfExecution(false);
				throw err;
			}
		} finally {
			if (error) {
				// need to delete everything...
				UploadUtilities.cleanUpCreateNewError(this.database, this.newDatabaseId, this.tempSmss, this.smssFile,
						this.databaseFolder);
			}
		}

		Map<String, Object> retMap = UploadUtilities.getEngineReturnData(this.insight.getUser(), newDatabaseId);
		return new NounMetadata(retMap, PixelDataType.UPLOAD_RETURN_MAP, PixelOperationType.MARKET_PLACE_ADDITION);
	}

	private void generateNewDatabase(User user) throws Exception {
		// start by validation
		classLogger.info("Start validating database");
		try {
			UploadUtilities.validateEngine(IEngine.CATALOG_TYPE.DATABASE, user, this.newDatabaseName,
					this.newDatabaseId);
		} catch (IOException e) {
			throw new IllegalArgumentException(e.getMessage());
		}
		classLogger.info("Done validating database");

		classLogger.info("Starting database creation");

		classLogger.info("1. Start generating database folder");
		this.databaseFolder = UploadUtilities.generateSpecificEngineFolder(IEngine.CATALOG_TYPE.DATABASE,
				this.newDatabaseId, this.newDatabaseName);
		classLogger.info("1. Complete");

		classLogger.info("Generate new database");
		classLogger.info("2. Create metadata for database...");
		File owlFile = UploadUtilities.generateOwlFile(IEngine.CATALOG_TYPE.DATABASE, this.newDatabaseId,
				this.newDatabaseName);
		classLogger.info("2. Complete");

		////////////////////////////////

		/*
		 * This is the portion where we validate user input And parse through the graph
		 * metadata
		 * 
		 * NOTE ::: Nothing before this step should use the typeMap or the nameMap
		 */

		validateUserInput();

		// check how to query the data using label or property name to get the type
		String nodeType = this.keyValue.get(ReactorKeysEnum.GRAPH_TYPE_ID.getKey());
		String nodeName = this.keyValue.get(ReactorKeysEnum.GRAPH_NAME_ID.getKey());
		boolean useLabel = useLabel();
		// Without labels, a node's type is read from the property the graph type
		// id names, so that key is required
		if (!useLabel && nodeType == null) {
			SemossPixelException exception = new SemossPixelException(new NounMetadata(
					"Requires graph type id to save.", PixelDataType.CONST_STRING, PixelOperationType.ERROR));
			exception.setContinueThreadOfExecution(false);
			throw exception;
		}
		if (nodeName == null) {
			SemossPixelException exception = new SemossPixelException(new NounMetadata(
					"Requires graph name id to save.", PixelDataType.CONST_STRING, PixelOperationType.ERROR));
			exception.setContinueThreadOfExecution(false);
			throw exception;
		}

		// get metamodel
		GenRowStruct grs = this.store.getGenRowStruct(ReactorKeysEnum.GRAPH_METAMODEL.getKey());
		Map<String, Object> metaMap = null;
		if (grs != null && !grs.isEmpty()) {
			metaMap = (Map<String, Object>) grs.get(0);
		}

		if (metaMap == null) {
			throw new NullPointerException("Must provide a graph metamodel to upload");
		}

		// grab metadata
		Map<String, Object> nodes = (Map<String, Object>) metaMap.get("nodes");
		Map<String, Object> edges = (Map<String, Object>) metaMap.get("edges");
		Set<String> concepts = nodes.keySet();
		Map<String, String> conceptTypes = new HashMap<>();
		Set<String> edgeLabels = new HashSet<>();
		if (edges != null) {
			edgeLabels = edges.keySet();
		}

		this.typeMap = new HashMap<>();
		this.nameMap = new HashMap<>();
		// create typeMap for smms
		for (String concept : concepts) {
			// if we use the label, we assue the concept is a string and only
			// need a name map
			if (useLabel) {
				conceptTypes.put(concept, SemossDataType.STRING.toString());
				this.nameMap.put(concept, nodeName);
			} else {
				// else we need to get type map
				Map<String, Object> propMap = (Map) nodes.get(concept);
				for (String prop : propMap.keySet()) {
					if (prop.equals(nodeType)) {
						conceptTypes.put(concept, propMap.get(nodeType).toString());
						this.typeMap.put(concept, nodeType);
						this.nameMap.put(concept, nodeName);
						break;
					}
				}
			}
		}

		/*
		 * End parsing metadata portion
		 */

		classLogger.info("3. Create properties file for database...");
		this.tempSmss = null;
		try {
			this.tempSmss = generateTempSmss(owlFile);
			UploadUtilities.addEngineToDIHelperToIgnoreEngineWatchers(this.newDatabaseId,
					this.tempSmss.getAbsolutePath());
		} catch (IOException e) {
			classLogger.error("Failed to create the smss file for new database {}", this.newDatabaseId, e);
			throw new IllegalArgumentException(e.getMessage());
		}
		classLogger.info("3. Complete");

		// create owl file
		classLogger.info("4. Start generating engine metadata...");
		try (WriteOWLEngine owlEngine = this.database.getOWLEngineFactory().getWriteOWL()) {
			// add concepts
			for (String concept : concepts) {
				String conceptType = conceptTypes.get(concept);
				owlEngine.addConcept(concept, conceptType);
				Map<String, Object> propMap = (Map<String, Object>) nodes.get(concept);
				// add properties
				for (String prop : propMap.keySet()) {
					// The type and name properties go into the smss type and name
					// maps instead, so they are not added as properties
					if (!prop.equals(nodeType) && !prop.equals(nodeName)) {
						String propType = propMap.get(prop).toString();
						owlEngine.addProp(concept, prop, propType);
					}
				}
			}
			// add relationships
			for (String label : edgeLabels) {
				// Each edge label maps to its start node and end node, in that order
				List<String> rels = (List<String>) edges.get(label);
				owlEngine.addRelation(rels.get(0), rels.get(1), label);
			}

			try {
				owlEngine.commit();
				owlEngine.export();
			} catch (IOException e) {
				classLogger.error("Failed to write the OWL of new database {}", this.newDatabaseId, e);
			}
		}
		classLogger.info("4. Complete");

		classLogger.info("5. Process database metadata to allow for traversing across databases	");
		try {
			UploadUtilities.updateMetadata(this.newDatabaseId, user);
		} catch (Exception e) {
			classLogger.error("Failed to process the metadata of new database {}", this.newDatabaseId, e);
		}
		classLogger.info("5. Complete");

		// rename .temp to .smss
		this.smssFile = new File(this.tempSmss.getAbsolutePath().replace(".temp", ".smss"));
		try {
			FileUtils.copyFile(this.tempSmss, this.smssFile);
		} catch (IOException e) {
			classLogger.error("Failed to copy the temp smss to {} for new database {}", this.smssFile.getName(),
					this.newDatabaseId, e);
		}
		this.tempSmss.delete();
	}

	/**
	 * Query the external db with a label to get the node
	 * 
	 * @return
	 */
	protected boolean useLabel() {
		GenRowStruct grs = this.store.getGenRowStruct(ReactorKeysEnum.USE_LABEL.getKey());
		if (grs != null && !grs.isEmpty()) {
			return (boolean) grs.get(0);
		}

		return false;
	}

	///////////////////////////////////////////////////////

	/*
	 * Execution methods This will be done by every implementation
	 */

	protected abstract void validateUserInput() throws IOException;

	protected abstract File generateTempSmss(File owlFile) throws IOException;

	protected abstract IDatabaseEngine generateEngine() throws Exception;

}
