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
package prerna.engine.impl.vector.interceptor.impl;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.commons.io.FilenameUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import com.google.gson.Gson;

import net.sf.cglib.proxy.MethodProxy;
import prerna.engine.api.IEngine;
import prerna.engine.api.IVectorDatabaseEngine;
import prerna.engine.impl.AbstractEngine;
import prerna.engine.impl.SmssFile;
import prerna.engine.impl.vector.AbstractVectorDatabaseEngine;
import prerna.engine.impl.vector.interceptor.AbstractDocumentSubsetInterceptor;
import prerna.query.querystruct.filters.AndQueryFilter;
import prerna.query.querystruct.filters.IQueryFilter;
import prerna.query.querystruct.filters.SimpleQueryFilter;
import prerna.sablecc2.om.PixelDataType;
import prerna.util.EngineUtility;
import prerna.util.Utility;


public class OpenSearchDocumentSubsetInterceptor extends AbstractDocumentSubsetInterceptor {
	
	private static final Logger classLogger = LogManager.getLogger(OpenSearchDocumentSubsetInterceptor.class);
	protected static final String FILE_SEPARATOR = "/";

	public static final Set<String> INTERCEPTED_METHOD_NAMES = Sets.newHashSet(
			"listAllRecords"
			, "listDocuments"
			, "nearestNeighbor"
			, "removeDocument"
			, "addDocument"
			, "getDocumentsFilesPath"
	);
	
	public OpenSearchDocumentSubsetInterceptor(IVectorDatabaseEngine proxyEngine, IVectorDatabaseEngine targetEngine, Object[] constructorArgs) {
		super(proxyEngine, targetEngine, constructorArgs);
	}
	
    @Override
    public Object intercept(Object obj, Method method, Object[] args, MethodProxy proxyMethod) throws Throwable {
        String methodName = method.getName();
        Object result;
        if (INTERCEPTED_METHOD_NAMES.contains(methodName)) {
        	// Customized interceptor logic!
            if ("removeDocument".equals(methodName)) {
                // Customized interceptor logic!
                List<?> toRemove = (List<?>) args[0];
                // TODO: support removing from * to get a not in condition
                boolean changed = documents != null && documents.removeAll(toRemove);
                if (changed) {
                    // Also remove from the persistent config file (TARGET_PARAMETERS) for the proxy
                    writeBackDocumentSubset((AbstractEngine) proxyEngine, documents);
                    classLogger.info("[OpenSearch Proxy] Removed from subset: {}", toRemove);
                }
                return null;
            } else if ("addDocument".equals(methodName)) {
                List<?> toAdd = (List<?>) args[0];
                boolean changed = false;
                for(Object file : toAdd) {
                	changed = documents != null && documents.add(FilenameUtils.getName((String) file)) || changed;
                }
                if (changed) {
                    // Also add to the persistent config file (TARGET_PARAMETERS) for the proxy
                    writeBackDocumentSubset((AbstractEngine) proxyEngine, documents);
                    classLogger.info("[OpenSearch Proxy] Added to subset: {}", toAdd);
                }
                return null;
            } else if ("getDocumentsFilesPath".equals(methodName)) {
            	return getDocumentsFilesPath((AbstractVectorDatabaseEngine) proxyEngine, null);
            }
            
            // Otherwise, standard filter+proxy call logic
            result = doIntercept(obj, method, args, proxyMethod);
        } else {
            result = proxyMethod.invokeSuper(obj, args);
        }
        return result;
    }
	
	public Object doIntercept(Object obj, Method method, Object[] args, MethodProxy proxy) throws Throwable {
		// null documents means no filter needed
		// empty documents means no files visible
		if (documents != null) {
			// The call gets its own copy of the parameters, with the document filter added,
			// so the caller's parameters stay as they were
			Map<Object, Object> parameters = new HashMap<>((Map<?, ?>) args[args.length - 1]);
			args[args.length - 1] = parameters;
			IQueryFilter documentFilter = SimpleQueryFilter.makeColToValFilter("Source", "==", documents,
					PixelDataType.FORMATTED_DATA_SET);
			List<?> givenFilters = (List<?>) parameters.get("filters");
			if (givenFilters == null) {
				parameters.put("filters", Lists.newArrayList(documentFilter));
			} else {
				List<IQueryFilter> filters = new ArrayList<>();
				for (Object givenFilter : givenFilters) {
					filters.add((IQueryFilter) givenFilter);
				}
				filters.add(documentFilter);
				parameters.put("filters", Lists.newArrayList(new AndQueryFilter(filters)));
			}
		}
		return proxy.invokeSuper(obj, args);
	}

	/**
	 * Saves the documents this proxy shows in its smss file, as the JSON array its
	 * TARGET_PARAMETERS hold.
	 *
	 * @param proxyEngine the proxy engine
	 * @param subset      the documents it shows
	 * @throws IOException when the smss file is missing or cannot be written
	 */
	private void writeBackDocumentSubset(AbstractEngine proxyEngine, Set<String> subset) throws IOException {
		Path smssFile = Path.of(proxyEngine.getSmssFilePath());
		if (!Files.exists(smssFile)) {
			throw new IOException("Cannot find .smss config file for proxy engine at " + smssFile);
		}
		SmssFile.update(smssFile, "TARGET_PARAMETERS", new Gson().toJson(subset));
	}

	public String getDocumentsFilesPath(AbstractVectorDatabaseEngine proxyEngine, String indexClass) {
		
		// highest directory (first layer inside vector db base folder)
		String engineDir = EngineUtility.getSpecificEngineAssetsFolder(IEngine.CATALOG_TYPE.VECTOR, proxyEngine.getEngineId(), proxyEngine.getEngineName());
		
		// second layer - This holds all the different "tables". The reason we want this is to easily and quickly grab the sub folders
		File schemaFolder = new File(engineDir, "schema");
		
				
		if(indexClass == null || (indexClass=indexClass.trim()).isEmpty()) {
			indexClass = "default";
		}

		return Utility.normalizePath(schemaFolder.getAbsolutePath() + FILE_SEPARATOR + indexClass + FILE_SEPARATOR + AbstractVectorDatabaseEngine.DOCUMENTS_FOLDER_NAME);
	}
	
}
