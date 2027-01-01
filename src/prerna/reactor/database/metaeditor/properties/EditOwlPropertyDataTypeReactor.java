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
package prerna.reactor.database.metaeditor.properties;

import java.io.IOException;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.eclipse.rdf4j.model.vocabulary.RDFS;

import prerna.cluster.util.ClusterUtil;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.impl.owl.AbstractOWLEngine;
import prerna.engine.impl.owl.WriteOWLEngine;
import prerna.reactor.database.metaeditor.AbstractMetaEditorReactor;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.util.EngineSyncUtility;
import prerna.util.Utility;

/**
 * Changes the data type of a property, which is a column of a table, in the OWL
 * metadata of a database. Only the metadata changes, and not the data of the
 * database.
 * <p>
 * The parameters are {@code database}, the id of the database, {@code concept},
 * the name of the table, {@code column}, the name of the property,
 * {@code dataType}, the new data type, and the optional
 * {@code additionalDataType}, which gives the format of the type. The user
 * needs edit access to the database.
 * <p>
 * Returns true with a success message, or false with an error message when the
 * OWL cannot be written.
 */
public class EditOwlPropertyDataTypeReactor extends AbstractMetaEditorReactor {

	private static final Logger classLogger = LogManager.getLogger(EditOwlPropertyDataTypeReactor.class);

	/**
	 * Creates the reactor and sets its parameters: the database, the concept, the
	 * column, the data type and the additional data type.
	 */
	public EditOwlPropertyDataTypeReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.DATABASE.getKey(), ReactorKeysEnum.CONCEPT.getKey(),
				ReactorKeysEnum.COLUMN.getKey(), ReactorKeysEnum.DATA_TYPE.getKey(),
				ReactorKeysEnum.ADDITIONAL_DATA_TYPE.getKey() };
	}

	/**
	 * Replaces the data type of the property in the OWL, and the additional data
	 * type when one is given. An error is thrown when a required parameter is
	 * missing, the user cannot edit the database, or the concept or property does
	 * not exist.
	 */
	@Override
	public NounMetadata execute() {
		organizeKeys();

		String databaseId = this.keyValue.get(this.keysToGet[0]);
		// Throws an error when the user cannot edit the database
		databaseId = testDatabaseId(databaseId, true);

		String concept = this.keyValue.get(this.keysToGet[1]);
		if (concept == null || concept.isEmpty()) {
			throw new IllegalArgumentException("Must define the concept being modified in the database metadata");
		}

		String property = this.keyValue.get(this.keysToGet[2]);
		if (property == null || property.isEmpty()) {
			throw new IllegalArgumentException("Must define the property being modified in the database metadata");
		}

		String newDataType = this.keyValue.get(this.keysToGet[3]);
		if (newDataType == null || newDataType.isEmpty()) {
			throw new IllegalArgumentException("Must define the new data type");
		}
		// minor clean up
		newDataType = newDataType.trim();

		String newAdditionalDataType = this.keyValue.get(this.keysToGet[4]);

		IDatabaseEngine database = Utility.getDatabase(databaseId);
		// The write engine holds a lock on the OWL, which is released when the engine
		// is closed
		try (WriteOWLEngine owlEngine = database.getOWLEngineFactory().getWriteOWL()) {
			// In a cluster, start from the OWL in cloud storage
			ClusterUtil.pullOwl(databaseId, owlEngine);

			String parentPhysicalURI = database.getPhysicalUriFromPixelSelector(concept);
			if (parentPhysicalURI == null) {
				throw new IllegalArgumentException("Could not find the concept");
			}

			// A property is addressed as TABLE__COLUMN
			String propertyPhysicalURI = database.getPhysicalUriFromPixelSelector(concept + "__" + property);
			if (propertyPhysicalURI == null) {
				throw new IllegalArgumentException(
						"Could not find the property. Please define the property first before modifying the conceptual name");
			}

			// Remove the current data type. The value that is read has the TYPE: prefix, as
			// it is stored in the OWL
			String currentDataType = database.getDataTypes(propertyPhysicalURI);
			if (currentDataType != null) {
				owlEngine.removeFromBaseEngine(
						new Object[] { propertyPhysicalURI, RDFS.CLASS.stringValue(), currentDataType, true });
			}
			owlEngine.addToBaseEngine(
					new Object[] { propertyPhysicalURI, RDFS.CLASS.stringValue(), "TYPE:" + newDataType, true });

			if (newAdditionalDataType != null && !newAdditionalDataType.isEmpty()) {
				newAdditionalDataType = newAdditionalDataType.trim();
				String adtlTypeObject = "ADTLTYPE:" + newAdditionalDataType;

				// Remove the current additional data type. It is read without its prefix, so
				// the prefix is added to match the stored value
				String currentAdditionalDataType = database.getAdtlDataTypes(propertyPhysicalURI);
				if (currentAdditionalDataType != null) {
					currentAdditionalDataType = "ADTLTYPE:" + currentAdditionalDataType;
					owlEngine.removeFromBaseEngine(new Object[] { propertyPhysicalURI,
							AbstractOWLEngine.ADDITIONAL_DATATYPE_RELATION_URI, currentAdditionalDataType, false });
				}
				owlEngine.addToBaseEngine(new Object[] { propertyPhysicalURI,
						AbstractOWLEngine.ADDITIONAL_DATATYPE_RELATION_URI, adtlTypeObject, false });
			}

			try {
				owlEngine.commit();
				owlEngine.export();
			} catch (Exception e) {
				classLogger.error("Failed to save the data type of property {} of concept {} in the OWL of database {}",
						Utility.cleanLogString(property), Utility.cleanLogString(concept), databaseId, e);
				NounMetadata noun = new NounMetadata(false, PixelDataType.BOOLEAN);
				noun.addAdditionalReturn(new NounMetadata("An error occurred attempting to commit modifications",
						PixelDataType.CONST_STRING, PixelOperationType.ERROR));
				return noun;
			}
			// The cached metadata of the database is out of date, so it is removed. In a
			// cluster, the new OWL is sent to cloud storage
			EngineSyncUtility.clearEngineCache(databaseId);
			ClusterUtil.pushOwl(databaseId, owlEngine);

		} catch (IOException | InterruptedException e1) {
			classLogger.error("Failed to edit the data type of property {} of concept {} in the OWL of database {}",
					Utility.cleanLogString(property), Utility.cleanLogString(concept), databaseId, e1);
			NounMetadata noun = new NounMetadata(false, PixelDataType.BOOLEAN);
			noun.addAdditionalReturn(new NounMetadata("An error occurred attempting to modify the OWL",
					PixelDataType.CONST_STRING, PixelOperationType.ERROR));
			return noun;
		}

		NounMetadata noun = new NounMetadata(true, PixelDataType.BOOLEAN);
		noun.addAdditionalReturn(new NounMetadata("Successfully edited data type of " + property + " to " + newDataType,
				PixelDataType.CONST_STRING, PixelOperationType.SUCCESS));
		return noun;
	}

}
