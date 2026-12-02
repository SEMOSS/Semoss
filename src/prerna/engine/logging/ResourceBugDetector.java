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
package prerna.engine.logging;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.SocketTimeoutException;
import java.sql.SQLException;
import java.sql.SQLTimeoutException;
import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.engine.api.IEngine;
import prerna.engine.impl.model.responses.AskErrorModelEngineResponse;
import prerna.engine.impl.model.usage.ModelUsageLimitException;
import prerna.engine.impl.pipeline.EngineAccessRefusedException;
import prerna.sablecc2.om.execptions.SemossModelEngineException;
import prerna.tcp.client.ResponseTimeoutException;
import prerna.util.SandboxedClassLoading;
import prerna.util.Utility;

/** Converts known failures into safe, resource-scoped evidence using fixed rules. */
public final class ResourceBugDetector {

	private static final Logger LOGGER = LogManager.getLogger(ResourceBugDetector.class);
	private static final String ENABLED = "RESOURCE_BUG_CAPTURE_ENABLED";
	private static final Set<String> TRACKED_METHODS = Set.of("ask", "askRoom", "evaluate", "embeddings",
			"execQuery", "insertData", "removeData", "execute", "list", "nearestNeighborCall",
			"setRepublish");
	private static final ThreadLocal<IdentityHashMap<Throwable, Boolean>> OBSERVED = new ThreadLocal<>();
	private static final Scope NO_SCOPE = () -> {};

	private ResourceBugDetector() {
	}

	static boolean isEnabled() {
		return Boolean.parseBoolean(Utility.getDIHelperProperty(ENABLED));
	}

	/** Restores the parent execution when a Pixel step or proxy invocation ends. */
	public interface Scope extends AutoCloseable {
		@Override
		void close();
	}

	/** Each Pixel step gets its own occurrence scope, including nested Pixel executions. */
	public static Scope openPixelStep() {
		return isEnabled() ? openScope() : NO_SCOPE;
	}

	/** Nested proxies share the current scope so they count one underlying exception. */
	public static Scope openProxyCall() {
		return isEnabled() && OBSERVED.get() == null ? openScope() : NO_SCOPE;
	}

	private static Scope openScope() {
		var parent = OBSERVED.get();
		var current = new IdentityHashMap<Throwable, Boolean>();
		OBSERVED.set(current);
		return () -> {
			if (parent == null) {
				OBSERVED.remove();
			} else {
				parent.putAll(current);
				OBSERVED.set(parent);
			}
		};
	}

	/** Records failures from the actual guarded method, after permission and input checks. */
	public static void observeProxyFailure(IEngine.CATALOG_TYPE type, String id, String method, Supplier<String> project,
			Throwable failure) {
		if (!isEnabled() || !TRACKED_METHODS.contains(method)) {
			return;
		}
		ResourceBugStore.Scope scope = type == IEngine.CATALOG_TYPE.PROJECT ? ResourceBugStore.Scope.PROJECT
				: ResourceBugStore.Scope.ENGINE;
		try {
			String impact = scope == ResourceBugStore.Scope.ENGINE ? project.get() : null;
			observeFailure(scope, id, impact, method, failure);
		} catch (RuntimeException e) {
			logCaptureFailure(e);
		}
	}

	/** A reactor loaded by a project gives a verified owner even outside the engine proxy. */
	public static void observePixelFailure(Class<?> reactor, Throwable failure) {
		if (!isEnabled() || reactor == null) {
			return;
		}
		try {
			String projectId = SandboxedClassLoading.projectIdOf(reactor);
			if (projectId != null) {
				observeFailure(ResourceBugStore.Scope.PROJECT, projectId, null, "CustomPixelReactor", failure);
			}
		} catch (RuntimeException e) {
			logCaptureFailure(e);
		}
	}

	/** Preserves the original cause when the build reactor turns a failure into a Pixel result. */
	public static void observeProjectBuildFailure(String projectId, Throwable failure) {
		if (isEnabled()) {
			try {
				observeFailure(ResourceBugStore.Scope.PROJECT, projectId, null, "BuildAndPublishApp", failure);
			} catch (RuntimeException e) {
				logCaptureFailure(e);
			}
		}
	}

	/** The generated portal entry points at an asset path that cannot resolve under its project URL. */
	public static void observeUnservablePortal(String projectId) {
		if (isEnabled()) {
			persist(ResourceBugStore.Scope.PROJECT, projectId, null, "BuildAndPublishApp",
					Reason.PORTAL_ASSET_PATH, "");
		}
	}

	private static void observeFailure(ResourceBugStore.Scope scope, String id, String impact, String operation,
			Throwable failure) {
		List<Throwable> chain = causeChain(failure);
		var seen = OBSERVED.get();
		if (seen != null) {
			boolean alreadyObserved = chain.stream().anyMatch(seen::containsKey);
			chain.forEach(cause -> seen.put(cause, Boolean.TRUE));
			if (alreadyObserved) {
				return;
			}
		}
		Reason reason = classify(chain);
		if (reason != null) {
			persist(scope, id, impact, operation, reason, failureSite(chain, reason));
		}
	}

	private static List<Throwable> causeChain(Throwable failure) {
		List<Throwable> chain = new ArrayList<>();
		var visited = new IdentityHashMap<Throwable, Boolean>();
		while (failure != null && chain.size() < 16 && visited.put(failure, Boolean.TRUE) == null) {
			chain.add(failure);
			failure = failure.getCause();
		}
		return chain;
	}

	static Reason classify(List<Throwable> chain) {
		for (Throwable cause : chain) {
			if (cause instanceof SecurityException
					|| cause instanceof EngineAccessRefusedException || cause instanceof IllegalAccessException
					|| cause instanceof CancellationException || cause instanceof InterruptedException
					|| (cause instanceof InterruptedIOException && !(cause instanceof SocketTimeoutException))) {
				return null;
			}
		}
		for (Throwable cause : chain) {
			if (cause instanceof ModelUsageLimitException limit) {
				return limit.isUnavailable() ? Reason.USAGE_CHECK_UNAVAILABLE : null;
			}
			if (cause instanceof SemossModelEngineException model
					&& model.getErrorResponse() instanceof AskErrorModelEngineResponse response) {
				return providerReason(response);
			}
		}
		Reason fallback = null;
		for (Throwable cause : chain.reversed()) {
			Reason reason = reasonOf(cause);
			if (reason == Reason.IO_FAILURE || reason == Reason.DATABASE_ERROR) {
				if (fallback == null) {
					fallback = reason;
				}
			} else if (reason != null) {
				return reason;
			}
		}
		if (fallback != null) {
			return fallback;
		}
		// Plain argument errors often come from existing validators. A wrapper around a
		// specific failure should not hide the underlying reason.
		return chain.isEmpty() || chain.getLast() instanceof IllegalArgumentException
				? null : Reason.UNCLASSIFIED_FAILURE;
	}

	private static Reason providerReason(AskErrorModelEngineResponse response) {
		if (response.isContextOverflow() || response.callDoesNotFit()) {
			return null;
		}
		int status = response.getCode();
		if (status == 429) {
			return Reason.PROVIDER_THROTTLED;
		}
		return status >= 500 && status < 600 ? Reason.PROVIDER_UNAVAILABLE : Reason.PROVIDER_ERROR;
	}

	private static Reason reasonOf(Throwable failure) {
		return switch (failure) {
		case NullPointerException ignored -> Reason.UNEXPECTED_NULL;
		case ClassCastException ignored -> Reason.UNEXPECTED_TYPE;
		case IndexOutOfBoundsException ignored -> Reason.UNEXPECTED_INDEX;
		case AssertionError ignored -> Reason.FAILED_ASSERTION;
		case TimeoutException ignored -> Reason.OPERATION_TIMEOUT;
		case ResponseTimeoutException ignored -> Reason.OPERATION_TIMEOUT;
		case SocketTimeoutException ignored -> Reason.OPERATION_TIMEOUT;
		case SQLTimeoutException ignored -> Reason.OPERATION_TIMEOUT;
		case SQLException sql -> sql.getSQLState() != null && sql.getSQLState().startsWith("08")
				? Reason.DATABASE_UNAVAILABLE : Reason.DATABASE_ERROR;
		case IOException ignored -> Reason.IO_FAILURE;
		default -> null;
		};
	}

	private static String failureSite(List<Throwable> chain, Reason reason) {
		Throwable source = chain.getLast();
		for (Throwable cause : chain.reversed()) {
			if (reason == reasonOf(cause)) {
				source = cause;
				break;
			}
		}
		StackTraceElement[] frames = source.getStackTrace();
		String site = frames.length == 0 ? "" : frames[0].getClassName() + "." + frames[0].getMethodName();
		return reason == Reason.UNCLASSIFIED_FAILURE ? source.getClass().getName() + ":" + site : site;
	}

	private static void persist(ResourceBugStore.Scope scope, String id, String impact, String operation, Reason reason,
			String site) {
		try {
			ResourceBugStore.record(scope, id, impact, operation, reason, site);
		} catch (Exception e) {
			logCaptureFailure(e);
		}
	}

	private static void logCaptureFailure(Exception e) {
		// Preserve the execution outcome and keep failure payloads out of this log.
		LOGGER.warn("Unable to capture resource bug evidence ({})", e.getClass().getSimpleName());
	}

	enum Reason {
		UNEXPECTED_NULL,
		UNEXPECTED_TYPE,
		UNEXPECTED_INDEX,
		FAILED_ASSERTION,
		PORTAL_ASSET_PATH,
		UNCLASSIFIED_FAILURE,
		PROVIDER_ERROR,
		DATABASE_ERROR,
		IO_FAILURE,
		OPERATION_TIMEOUT,
		USAGE_CHECK_UNAVAILABLE,
		PROVIDER_THROTTLED,
		PROVIDER_UNAVAILABLE,
		DATABASE_UNAVAILABLE;

		String classification() {
			return switch (this) {
			case PORTAL_ASSET_PATH -> "CONFIRMED";
			case OPERATION_TIMEOUT, USAGE_CHECK_UNAVAILABLE, PROVIDER_THROTTLED, PROVIDER_UNAVAILABLE,
					DATABASE_UNAVAILABLE -> "OPERATIONAL";
			default -> "NEEDS_REVIEW";
			};
		}
	}
}
