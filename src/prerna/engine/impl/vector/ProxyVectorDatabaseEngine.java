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
package prerna.engine.impl.vector;

import java.io.File;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import org.apache.commons.lang3.NotImplementedException;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import net.sf.cglib.proxy.Enhancer;
import net.sf.cglib.proxy.MethodInterceptor;
import prerna.auth.AccessPermissionEnum;
import prerna.auth.User;
import prerna.auth.access.EngineGrantee;
import prerna.auth.utils.SecurityCachedAccessUtils;
import prerna.engine.api.IEngine;
import prerna.engine.api.IVectorDatabaseEngine;
import prerna.engine.api.VectorDatabaseTypeEnum;
import prerna.engine.impl.CaseInsensitiveProperties;
import prerna.engine.impl.pipeline.AdminOperation;
import prerna.engine.impl.pipeline.PlatformOperation;
import prerna.engine.impl.vector.interceptor.AbstractInterceptor;
import prerna.engine.impl.vector.metadata.VectorDatabaseMetadataCSVTable;
import prerna.io.connector.secrets.SecretsUtility;
import prerna.om.Insight;
import prerna.om.ThreadStore;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.security.SecretRedactor;
import prerna.util.Constants;
import prerna.util.InternalUtility;
import prerna.util.Utility;

public class ProxyVectorDatabaseEngine extends AbstractVectorDatabaseEngine {

	private static final Logger classLogger = LogManager.getLogger(ProxyVectorDatabaseEngine.class);

	public static final String TARGET_ENGINE_ID = "TARGET_ENGINE_ID";
	private static final String TARGET_INTERCEPTOR = "TARGET_INTERCEPTOR";
	private static final String TARGET_PARAMETERS = "TARGET_PARAMETERS";

	private String targetEngineId;
	private String targetInterceptorType;
	private MethodInterceptor targetInterceptor;
	private Object[] targetParameters;
	private IVectorDatabaseEngine proxy;

	/*
	 * TARGET_ENGINE_ID e16b5d90-1901-46a1-828a-e32e1ce244e2 TARGET_INTERCEPTOR
	 * prerna.engine.impl.vector.facade.DocumentSubsetInterceptor
	 * TARGET_INTERCEPTOR_ARGS ["tomcat_performance_tuning.pdf"]
	 */
	@Override
	protected void openEngine(CaseInsensitiveProperties smssProp) throws Exception {
		// The proxy's own settings, with its secrets added and recorded so they are
		// masked in errors and logs
		this.engineId = this.smssProp.getProperty(Constants.ENGINE);
		this.engineName = this.smssProp.getProperty(Constants.ENGINE_ALIAS);

		this.smssProp.putAll(SecretsUtility.getEngineSettings(getCatalogType(), this.engineId, this.engineName));
		SecretRedactor.recordSecrets(this.engineId, this.smssProp);

		// The vector database it copies. getVectorDatabase loads it, which needs no
		// permission; opening the copy below does
		this.targetEngineId = this.smssProp.getProperty(TARGET_ENGINE_ID);
		if (targetEngineId == null || (targetEngineId = targetEngineId.trim()).isEmpty()) {
			throw new IllegalArgumentException(
					"Must define the target engine id for this vector database using " + TARGET_ENGINE_ID);
		}

		IVectorDatabaseEngine targetEngine = Utility.getVectorDatabase(targetEngineId);
		if (targetEngine == null) {
			throw new IllegalArgumentException(
					"Could not find the defined target engine id for this vector database with value = "
							+ this.targetEngineId);
		}

		// The interceptor every call to the copy goes through, such as one that keeps
		// it to some of the documents, and the arguments it is built with
		targetInterceptorType = this.smssProp.getProperty(TARGET_INTERCEPTOR);
		if (targetInterceptorType == null || (targetInterceptorType = targetInterceptorType.trim()).isEmpty()) {
			throw new IllegalArgumentException("TARGET_INTERCEPTOR property is required");
		}

		String targetParametersStr = this.smssProp.getProperty(TARGET_PARAMETERS);
		if (targetParametersStr != null && !(targetParametersStr = targetParametersStr.trim()).isEmpty()) {
			this.targetParameters = GSON.fromJson(targetParametersStr, Object[].class);
		}

		// Stops here unless this proxy may copy the target. Everything
		// after it uses the target's own settings, credentials
		// included, so the check comes before they are read
		requireEditorOnTarget(this.engineId, this.targetEngineId);
		String targetSmssFilePath = InternalUtility.getEngineSmssPath(this.targetEngineId);
		Properties targetSmssProp = targetSmssFilePath == null ? null : Utility.loadProperties(targetSmssFilePath);
		if (targetSmssProp == null) {
			throw new IllegalArgumentException(
					"Could not find the settings of the target vector database " + this.targetEngineId);
		}
		// The copy makes its embeddings with the same model as the target, or its
		// searches would not match what is stored
		String embedderEngineId = targetEngine.getEmbedderEngineId();
		if (embedderEngineId == null) {
			throw new IllegalArgumentException(
					"The target vector database " + this.targetEngineId + " names no " + Constants.EMBEDDER_ENGINE_ID);
		}
		this.smssProp.put(Constants.EMBEDDER_ENGINE_ID, embedderEngineId);

		try {
			targetInterceptor = AbstractInterceptor.buildInterceptor(targetInterceptorType, this, targetEngine,
					targetParameters);
		} catch (ClassNotFoundException | ClassCastException e) {
			throw new IllegalArgumentException("Unable to create interceptor for proxy vector database engine", e);
		}

		// The copy is an object of the target's own class whose every method goes
		// through the interceptor, opened with the target's settings file
		Enhancer enhancer = new Enhancer();
		Class<?> superClass = Class.forName(targetSmssProp.getProperty(Constants.ENGINE_TYPE));
		enhancer.setSuperclass(superClass);
		enhancer.setInterfaces(new Class[] { IVectorDatabaseEngine.class });
		enhancer.setCallback(targetInterceptor);

		try {
			proxy = (IVectorDatabaseEngine) enhancer.create();
			proxy.open(targetSmssFilePath);
		} catch (Exception e) {
			classLogger.error("Unable to create proxy for vector database", e);
			throw new IllegalArgumentException("Unable to create proxy for vector database", e);
		}

	}

	/**
	 * Refuses to copy the target vector database unless this one may: the target
	 * gives this proxy vector database Editor, the signed in user owns the target,
	 * or the platform or an admin is doing its own work. The copy opens with the
	 * target's settings, credentials included, so a Read-Only permission is not
	 * enough.
	 *
	 * @param proxyEngineId  this proxy vector database
	 * @param targetEngineId the vector database it copies
	 * @throws IllegalArgumentException if none of those holds
	 */
	static void requireEditorOnTarget(String proxyEngineId, String targetEngineId) {
		// 1. The target gives this proxy Editor. getDelegatedPermission reads the
		// permission in effect, or null, and a lower id is a higher level
		EngineGrantee proxyEngine = new EngineGrantee(proxyEngineId, IEngine.CATALOG_TYPE.VECTOR.name());
		AccessPermissionEnum granted = SecurityCachedAccessUtils.getDelegatedPermission(proxyEngine, targetEngineId);
		if (granted != null && granted.getId() <= AccessPermissionEnum.EDIT.getId()) {
			return;
		}
		// 2. The signed in user owns the target, themselves or through a team. An owner
		// can read the target's settings anyway, so the copy shows them nothing new
		User user = ThreadStore.getUser();
		if (user != null && SecurityCachedAccessUtils.getUserPermission(user, targetEngineId,
				false) == AccessPermissionEnum.OWNER) {
			return;
		}
		// 3. The platform is doing its own work for no user, or
		// an admin is acting through an admin reactor or
		// endpoint. Neither holds under a project's custom code
		if (PlatformOperation.covering() != null
				|| user != null && SecurityCachedAccessUtils.isAdmin(user) && AdminOperation.isRunning()) {
			return;
		}
		// None of the three, so the copy is not opened
		throw new IllegalArgumentException("Vector database " + targetEngineId + " does not give proxy vector database "
				+ proxyEngineId + " Editor access, which it needs to open a copy of it");
	}

	@Override
	protected void verifyModelProps() {
		this.modelPropsLoaded = true;
	}

	@Override
	public VectorDatabaseTypeEnum getVectorDatabaseType() {
		return VectorDatabaseTypeEnum.PROXY;
	}

	// call the proxy for the rest. let the interceptor/s decide how to handle
	@Override
	public List<FileEmbeddingStatus> addDocument(List<String> filePaths, Map<String, Object> parameters)
			throws Exception {
		return proxy.addDocument(filePaths, parameters);
	}

	@Override
	public void removeDocument(List<String> fileNames, Map<String, Object> parameters) throws Exception {
		proxy.removeDocument(fileNames, parameters);
	}

	@Override
	public List<FileEmbeddingStatus> addEmbeddings(List<String> vectorCsvFiles, Insight insight,
			Map<String, Object> parameters) throws Exception {
		return proxy.addEmbeddings(vectorCsvFiles, insight, parameters);
	}

	@Override
	public List<FileEmbeddingStatus> addEmbeddings(String vectorCsvFilePath, Insight insight,
			Map<String, Object> parameters) throws Exception {
		return proxy.addEmbeddings(vectorCsvFilePath, insight, parameters);
	}

	@Override
	public List<FileEmbeddingStatus> addEmbeddingFiles(List<File> vectorCsvFiles, Insight insight,
			Map<String, Object> parameters) throws Exception {
		return proxy.addEmbeddingFiles(vectorCsvFiles, insight, parameters);
	}

	@Override
	public List<FileEmbeddingStatus> addEmbeddingFile(File vectorCsvFile, Insight insight,
			Map<String, Object> parameters) throws Exception {
		return proxy.addEmbeddingFile(vectorCsvFile, insight, parameters);
	}

	@Override
	public List<FileEmbeddingStatus> addEmbeddings(VectorDatabaseCSVTable vectorCsvTable, Insight insight,
			Map<String, Object> parameters) throws Exception {
		return proxy.addEmbeddings(vectorCsvTable, insight, parameters);
	}

	@Override
	public void addEmbedding(List<? extends Number> embedding, String source, String modality, String divider,
			String part, int tokens, String content, Map<String, Object> additionalMetadata) throws Exception {
		proxy.addEmbedding(embedding, source, modality, divider, part, tokens, content, additionalMetadata);
	}

	@Override
	public List<Map<String, Object>> nearestNeighbor(Insight insight, String searchStatement, Number limit,
			Map<String, Object> parameters) {
		return proxy.nearestNeighbor(insight, searchStatement, limit, parameters);
	}

	@Override
	protected List<Map<String, Object>> nearestNeighborCall(Insight insight, String searchStatement, Number limit,
			Map<String, Object> parameters) {
		if (proxy instanceof AbstractVectorDatabaseEngine) {
			return ((AbstractVectorDatabaseEngine) proxy).nearestNeighborCall(insight, searchStatement, limit,
					parameters);
		} else {
			throw new NotImplementedException("Proxy type not compatible with this operation");
		}
	}

	@Override
	public void addMetadata(VectorDatabaseMetadataCSVTable metadataTable) {
		try {
			proxy.addMetadata(metadataTable);
		} catch (Exception e) {
			classLogger.error("Failed to add the metadata of documents to vector database {}", this.targetEngineId, e);
			throw new SemossPixelException(e);
		}
	}

	@Override
	public List<Map<String, Object>> listDocuments(Map<String, Object> parameters) {
		return proxy.listDocuments(parameters);
	}

	@Override
	public List<Map<String, Object>> listAllRecords(Map<String, Object> parameters) {
		return proxy.listAllRecords(parameters);
	}

	@Override
	public boolean userCanAccessEmbeddingModels(User user) {
		return proxy.userCanAccessEmbeddingModels(user);
	}

	@Override
	protected String getDefaultDistanceMethod() {
		if (proxy instanceof AbstractVectorDatabaseEngine) {
			return ((AbstractVectorDatabaseEngine) proxy).getDefaultDistanceMethod();
		} else {
			throw new NotImplementedException("Proxy type not compatible with this operation");
		}
	}

	@Override
	public String getIndexFilesPath(String indexClass) {
		return proxy.getIndexFilesPath(indexClass);
	}

	@Override
	public String getDocumentsFilesPath(String indexClass) {
		return proxy.getDocumentsFilesPath(indexClass);
	}

}
