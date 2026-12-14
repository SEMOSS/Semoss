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
package prerna.reactor.model.runai;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.User;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.engine.impl.model.runai.RunaiModelService;
import prerna.reactor.AbstractReactor;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.usertracking.AuditEventType;
import prerna.usertracking.AuditStatus;
import prerna.usertracking.AuditTargetType;
import prerna.usertracking.UserAuditTrailUtils;
import prerna.usertracking.UserAuditTrailUtils.AuditEvent;
import prerna.util.runai.RunaiApiException;

/**
 * Shared base class for admin-only NVIDIA Run:ai Pixel reactors. Must stay
 * {@code public} so ClassGraph discovers concrete subclasses in
 * {@code ReactorFactory}.
 */
public abstract class AbstractRunaiReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(AbstractRunaiReactor.class);

	static final String WORKLOAD_ID = "workloadId";
	static final String NAME = "name";
	static final String PROJECT_ID = "projectId";
	static final String CLUSTER_ID = "clusterId";
	static final String NODE_POOL = "nodePool";
	static final String TEMPLATE_ID = "templateId";

	@Override
	public NounMetadata execute() {
		User user = requireAdmin();
		organizeKeys();
		try {
			return run(user, service());
		} catch (RunaiApiException e) {
			classLogger.warn("NVIDIA Run:ai API call failed for {}: {}", getClass().getSimpleName(), e.getMessage());
			throw new IllegalArgumentException(describe(e), e);
		}
	}

	protected abstract NounMetadata run(User user, RunaiModelService service);

	private User requireAdmin() {
		User user = this.insight.getUser();
		if (user == null) {
			NounMetadata noun = new NounMetadata("User must be signed in to manage NVIDIA Run:ai models",
					PixelDataType.CONST_STRING, PixelOperationType.ERROR, PixelOperationType.LOGGIN_REQUIRED_ERROR);
			SemossPixelException error = new SemossPixelException(noun);
			error.setContinueThreadOfExecution(false);
			throw error;
		}
		if (!SecurityAdminUtils.userIsAdmin(user)) {
			throw new IllegalArgumentException(
					"User is not an admin and does not have access to NVIDIA Run:ai model management. Please login as an admin");
		}
		return user;
	}

	private static RunaiModelService service() {
		try {
			return RunaiModelService.getInstance();
		} catch (IllegalStateException e) {
			throw new IllegalArgumentException(e.getMessage(), e);
		}
	}

	protected String getRequiredKey(String key, String hint) {
		String value = this.keyValue.get(key);
		if (value == null || value.isBlank()) {
			throw new IllegalArgumentException("Must define " + key + (hint == null ? "" : " (" + hint + ")"));
		}
		return value.strip();
	}

	protected String getOptionalKey(String key) {
		String value = this.keyValue.get(key);
		return value == null || value.isBlank() ? null : value.strip();
	}

	protected String getEngineId() {
		return getRequiredKey(ReactorKeysEnum.ENGINE.getKey(), "the SEMOSS model engine id");
	}

	protected boolean getBooleanKey(String key, boolean defaultValue) {
		String raw = this.keyValue.get(key);
		if (raw == null || raw.isBlank()) {
			return defaultValue;
		}
		return Boolean.parseBoolean(raw.strip());
	}

	protected Integer getIntegerKey(String key) {
		String raw = this.keyValue.get(key);
		if (raw == null || raw.isBlank()) {
			return null;
		}
		try {
			return Integer.parseInt(raw.strip());
		} catch (NumberFormatException e) {
			throw new IllegalArgumentException(key + " must be an integer; got " + raw);
		}
	}

	protected Double getDoubleKey(String key) {
		String raw = this.keyValue.get(key);
		if (raw == null || raw.isBlank()) {
			return null;
		}
		try {
			return Double.parseDouble(raw.strip());
		} catch (NumberFormatException e) {
			throw new IllegalArgumentException(key + " must be a number; got " + raw);
		}
	}

	@SuppressWarnings("unchecked")
	protected Map<String, Object> getMapArgument(String key) {
		GenRowStruct values = this.store.getGenRowStruct(key);
		if (values != null && !values.isEmpty()) {
			List<NounMetadata> maps = values.getNounsOfType(PixelDataType.MAP);
			if (maps != null && !maps.isEmpty()) {
				return (Map<String, Object>) maps.get(0).getValue();
			}
			throw new IllegalArgumentException(key + " must be a map");
		}
		return null;
	}

	protected List<String> getStringListArgument(String key) {
		GenRowStruct values = this.store.getGenRowStruct(key);
		if (values == null || values.isEmpty()) {
			String single = getOptionalKey(key);
			if (single == null) {
				return List.of();
			}
			List<String> split = new ArrayList<>();
			for (String part : single.split(",")) {
				if (!part.isBlank()) {
					split.add(part.strip());
				}
			}
			return split;
		}
		List<String> result = new ArrayList<>();
		for (int i = 0; i < values.size(); i++) {
			Object raw = values.get(i);
			if (raw instanceof List<?> nested) {
				for (Object item : nested) {
					if (item != null && !item.toString().isBlank()) {
						result.add(item.toString().strip());
					}
				}
			} else if (raw != null && !raw.toString().isBlank()) {
				String s = raw.toString().strip();
				if (s.contains(",") && values.size() == 1) {
					for (String part : s.split(",")) {
						if (!part.isBlank()) {
							result.add(part.strip());
						}
					}
				} else {
					result.add(s);
				}
			}
		}
		return result;
	}

	protected static NounMetadata result(Map<String, Object> map) {
		return new NounMetadata(map, PixelDataType.MAP, PixelOperationType.OPERATION);
	}

	protected static void auditModelAction(User user, AuditEventType eventType, String targetId, String targetName,
			Map<String, Object> details) {
		UserAuditTrailUtils.recordEvent(new AuditEvent().eventType(eventType).status(AuditStatus.SUCCESS)
				.actorUser(user).target(AuditTargetType.MODEL, targetId, targetName)
				.details(details == null ? Map.of() : details));
	}

	protected static void auditEngineLink(User user, String engineId, String engineName, String workloadId,
			String workloadName, boolean linked) {
		Map<String, Object> details = new LinkedHashMap<>();
		details.put("workloadId", workloadId);
		details.put("workloadName", workloadName);
		details.put("linked", linked);
		UserAuditTrailUtils.recordEvent(new AuditEvent().eventType(AuditEventType.MODEL_SERVING_ENGINE_LINK)
				.status(AuditStatus.SUCCESS).actorUser(user).target(AuditTargetType.ENGINE, engineId, engineName)
				.details(details));
	}

	static String describe(RunaiApiException e) {
		if (e.isUnreachable()) {
			return e.getMessage();
		}
		if (e.isUnauthorized()) {
			return "SEMOSS is not authorized for this NVIDIA Run:ai request (HTTP " + e.getCode()
					+ "); check RUNAI_CLIENT_ID / RUNAI_CLIENT_SECRET and its Run:ai access rules. Run:ai said: "
					+ e.getMessage();
		}
		return "NVIDIA Run:ai refused the request (HTTP " + e.getCode() + "): " + e.getMessage();
	}

	@Override
	protected String getDescriptionForKey(String key) {
		return switch (key) {
		case WORKLOAD_ID -> "Run:ai inference workload UUID (or workload name)";
		case NAME -> "Name of the Run:ai inference workload or template";
		case PROJECT_ID -> "Optional Run:ai project ID or name (defaults to RUNAI_DEFAULT_PROJECT_ID)";
		case CLUSTER_ID -> "Optional Run:ai cluster UUID (defaults to RUNAI_DEFAULT_CLUSTER_ID or single cluster)";
		case NODE_POOL -> "Optional Run:ai node pool name";
		case TEMPLATE_ID -> "Run:ai inference template UUID";
		default -> super.getDescriptionForKey(key);
		};
	}
}
