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
package prerna.engine.impl.pipeline;

import java.io.File;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.engine.api.ICustomEmbeddingsFunctionEngine;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IEmbeddedRDBMSServerEngine;
import prerna.engine.api.IEngine;
import prerna.engine.api.IFunctionEngine;
import prerna.engine.api.IGuardrailReactorFunctionEngine;
import prerna.engine.api.IModelEngine;
import prerna.engine.api.IModelRouterEngine;
import prerna.engine.api.IOpenAIDecisionsEngine;
import prerna.engine.api.IRCloneStorage;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.api.IRDFDatabase;
import prerna.engine.api.IReactorFunctionEngine;
import prerna.engine.api.IRerankEngine;
import prerna.engine.api.IStorageEngine;
import prerna.engine.api.ITypeSafeEngine;
import prerna.engine.api.IVectorDatabaseEngine;
import prerna.engine.api.IVenvEngine;
import prerna.project.api.IProject;
import prerna.util.EngineUtility;
import prerna.util.Utility;

/**
 * Factory for creating a dynamic proxy that wraps an IEngine instance to apply
 * input and output processing pipelines.
 */
public class EngineProxyFactory {

	private static final Logger classLogger = LogManager.getLogger(EngineProxyFactory.class);

	/**
	 * 
	 * @param engine
	 * @return
	 */
	public static IModelEngine createGuardedModelEngine(IModelEngine engine) {
		return createGuardedModelEngine(engine, false);
	}

	/**
	 * Wraps a model for the platform's own use: a feature that uses a model a
	 * platform setting names, for every user of the feature. The model's pipeline
	 * runs as on any proxy, and the access check lets the platform's own calls
	 * through whoever the user is.
	 *
	 * @param engine the model, or null
	 * @return the proxy, or null for no model
	 */
	public static IModelEngine createPlatformModelEngine(IModelEngine engine) {
		return createGuardedModelEngine(engine, true);
	}

	private static IModelEngine createGuardedModelEngine(IModelEngine engine, boolean forPlatformUse) {
		if (engine == null) {
			return null;
		}

		File jsonFile = null;
		if (engine.getSmssProp().containsKey(IEngine.PIPELINE)) {
			String pipelineValue = engine.getSmssProp().getProperty(IEngine.PIPELINE);
			if (pipelineValue != null && !pipelineValue.isBlank()) {
				jsonFile = checkedPipelineFile(engine, pipelineValue);
			}
		}

		PipelineInvocationHandler handler = new PipelineInvocationHandler(engine, jsonFile, forPlatformUse);
		List<Class<?>> classes = new ArrayList<>();
		classes.add(IEngine.class);
		classes.add(IModelEngine.class);
		if (engine instanceof IModelRouterEngine) {
			classes.add(IModelRouterEngine.class);
		}
		if (engine instanceof ITypeSafeEngine) {
			classes.add(ITypeSafeEngine.class);
		}
		if (engine instanceof IOpenAIDecisionsEngine) {
			classes.add(IOpenAIDecisionsEngine.class);
		}
		if (engine instanceof IRerankEngine) {
			classes.add(IRerankEngine.class);
		}
		return (IModelEngine) Proxy.newProxyInstance(IEngine.class.getClassLoader(), classes.toArray(new Class<?>[0]),
				handler);
	}

	/**
	 * 
	 * @param engine
	 * @return
	 */
	public static IDatabaseEngine createGuardedDatabaseEngine(IDatabaseEngine engine) {
		if (engine == null) {
			return null;
		}

		File jsonFile = null;
		if (engine.getSmssProp().containsKey(IEngine.PIPELINE)) {
			String pipelineValue = engine.getSmssProp().getProperty(IEngine.PIPELINE);
			if (pipelineValue != null && !pipelineValue.isBlank()) {
				jsonFile = checkedPipelineFile(engine, pipelineValue);
			}
		}

		PipelineInvocationHandler handler = new PipelineInvocationHandler(engine, jsonFile);
		Class<?>[] classes = null;
		if (engine instanceof IEmbeddedRDBMSServerEngine) {
			classes = new Class<?>[] { IEngine.class, IDatabaseEngine.class, IRDBMSEngine.class,
					IEmbeddedRDBMSServerEngine.class };
		} else if (engine instanceof IRDBMSEngine) {
			classes = new Class<?>[] { IEngine.class, IDatabaseEngine.class, IRDBMSEngine.class };
		} else if (engine instanceof IRDFDatabase) {
			classes = new Class<?>[] { IEngine.class, IDatabaseEngine.class, IRDFDatabase.class };
		} else {
			classes = new Class<?>[] { IEngine.class, IDatabaseEngine.class };
		}
		return (IDatabaseEngine) Proxy.newProxyInstance(IEngine.class.getClassLoader(), classes, handler);
	}

	/**
	 * 
	 * @param engine
	 * @return
	 */
	public static IStorageEngine createGuardedStorageEngine(IStorageEngine engine) {
		if (engine == null) {
			return null;
		}

		File jsonFile = null;
		if (engine.getSmssProp().containsKey(IEngine.PIPELINE)) {
			String pipelineValue = engine.getSmssProp().getProperty(IEngine.PIPELINE);
			if (pipelineValue != null && !pipelineValue.isBlank()) {
				jsonFile = checkedPipelineFile(engine, pipelineValue);
			}
		}

		PipelineInvocationHandler handler = new PipelineInvocationHandler(engine, jsonFile);
		Class<?>[] classes = null;
		if (engine instanceof IRCloneStorage) {
			classes = new Class<?>[] { IEngine.class, IStorageEngine.class, IRCloneStorage.class };
		} else {
			classes = new Class<?>[] { IEngine.class, IStorageEngine.class };
		}
		return (IStorageEngine) Proxy.newProxyInstance(IEngine.class.getClassLoader(), classes, handler);
	}

	/**
	 * 
	 * @param engine
	 * @return
	 */
	public static IFunctionEngine createGuardedFunctionEngine(IFunctionEngine engine) {
		if (engine == null) {
			return null;
		}

		File jsonFile = null;
		if (engine.getSmssProp().containsKey(IEngine.PIPELINE)) {
			String pipelineValue = engine.getSmssProp().getProperty(IEngine.PIPELINE);
			if (pipelineValue != null && !pipelineValue.isBlank()) {
				jsonFile = checkedPipelineFile(engine, pipelineValue);
			}
		}

		List<Class<?>> classes = new ArrayList<>();
		classes.add(IEngine.class);
		classes.add(IFunctionEngine.class);
		if (engine instanceof IReactorFunctionEngine) {
			classes.add(IReactorFunctionEngine.class);
		}
		if (engine instanceof IGuardrailReactorFunctionEngine) {
			classes.add(IGuardrailReactorFunctionEngine.class);
		}
		if (engine instanceof ICustomEmbeddingsFunctionEngine) {
			classes.add(ICustomEmbeddingsFunctionEngine.class);
		}

		PipelineInvocationHandler handler = new PipelineInvocationHandler(engine, jsonFile);
		return (IFunctionEngine) Proxy.newProxyInstance(IEngine.class.getClassLoader(),
				classes.toArray(new Class<?>[0]), handler);
	}

	/**
	 * 
	 * @param engine
	 * @return
	 */
	public static IVectorDatabaseEngine createGuardedVectorEngine(IVectorDatabaseEngine engine) {
		if (engine == null) {
			return null;
		}

		File jsonFile = null;
		if (engine.getSmssProp().containsKey(IEngine.PIPELINE)) {
			String pipelineValue = engine.getSmssProp().getProperty(IEngine.PIPELINE);
			if (pipelineValue != null && !pipelineValue.isBlank()) {
				jsonFile = checkedPipelineFile(engine, pipelineValue);
			}
		}

		PipelineInvocationHandler handler = new PipelineInvocationHandler(engine, jsonFile);
		return (IVectorDatabaseEngine) Proxy.newProxyInstance(IEngine.class.getClassLoader(),
				new Class<?>[] { IEngine.class, IVectorDatabaseEngine.class }, handler);
	}

	/**
	 * 
	 * @param engine
	 * @return
	 */
	public static IProject createGuardedProject(IProject engine) {
		if (engine == null) {
			return null;
		}

		File jsonFile = null;
		if (engine != null && engine.getSmssProp().containsKey(IEngine.PIPELINE)) {
			String pipelineValue = engine.getSmssProp().getProperty(IEngine.PIPELINE);
			if (pipelineValue != null && !pipelineValue.isBlank()) {
				jsonFile = checkedPipelineFile(engine, pipelineValue);
			}
		}

		PipelineInvocationHandler handler = new PipelineInvocationHandler(engine, jsonFile);
		return (IProject) Proxy.newProxyInstance(IEngine.class.getClassLoader(),
				new Class<?>[] { IEngine.class, IProject.class }, handler);
	}

	/**
	 * 
	 * @param engine
	 * @return
	 */
	public static IVenvEngine createGuardedVenvEngine(IVenvEngine engine) {
		if (engine == null) {
			return null;
		}

		File jsonFile = null;
		if (engine != null && engine.getSmssProp().containsKey(IEngine.PIPELINE)) {
			String pipelineValue = engine.getSmssProp().getProperty(IEngine.PIPELINE);
			if (pipelineValue != null && !pipelineValue.isBlank()) {
				jsonFile = checkedPipelineFile(engine, pipelineValue);
			}
		}

		PipelineInvocationHandler handler = new PipelineInvocationHandler(engine, jsonFile);
		return (IVenvEngine) Proxy.newProxyInstance(IEngine.class.getClassLoader(),
				new Class<?>[] { IEngine.class, IVenvEngine.class }, handler);
	}

	/**
	 * The pipeline file an engine's PIPELINE smss key names, in the engine's assets
	 * folder.
	 *
	 * @param engine           the engine
	 * @param pipelineFileName the file name the PIPELINE key holds
	 * @return the file, which may not exist yet
	 */
	public static File pipelineFile(IEngine engine, String pipelineFileName) {
		String assetsFolder = EngineUtility.getSpecificEngineAssetsFolder(engine.getCatalogType(), engine.getEngineId(),
				engine.getEngineName());
		if (pipelineFileName == null) {
			throw new IllegalArgumentException("Not a valid pipeline file");
		}
		// the PIPELINE value is a path inside the assets folder (a leading slash was
		// always ignored)
		String relative = pipelineFileName.trim().replaceFirst("^[/\\\\]+", "");
		return new File(Utility.pathWithin(assetsFolder, relative, "pipeline file").replace("\\", "/"));
	}

	// a PIPELINE value that is not a file in the assets folder holds guardrails
	// that cannot be applied, so the engine is refused, as it is when its pipeline
	// file cannot be read
	private static File checkedPipelineFile(IEngine engine, String pipelineFileName) {
		try {
			return pipelineFile(engine, pipelineFileName);
		} catch (IllegalArgumentException e) {
			classLogger.error("The PIPELINE value of engine {} is not a file inside its assets folder: {}",
					engine.getEngineId(), Utility.cleanLogString(pipelineFileName));
			throw new IllegalStateException("The guardrail configuration for engine " + engine.getEngineId()
					+ " is not inside its assets folder, so it will not run without its guardrails", e);
		}
	}

}
