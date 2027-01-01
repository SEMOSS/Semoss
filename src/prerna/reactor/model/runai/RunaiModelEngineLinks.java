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

import java.io.IOException;
import java.io.StringReader;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import prerna.engine.impl.CaseInsensitiveProperties;
import prerna.engine.impl.SmssFile;
import prerna.engine.impl.model.runai.RunaiModelGuard;
import prerna.engine.impl.model.runai.RunaiModelStatus;
import prerna.query.parsers.PropertiesTextEditor;
import prerna.util.Constants;

/**
 * Reads, matches, and updates the {@code RUNAI_*} link properties inside SEMOSS
 * model engine {@code .smss} files while preserving all other lines, comments,
 * secrets, and line endings.
 */
final class RunaiModelEngineLinks {

	static final String MODEL = "MODEL";
	static final String ENDPOINT = "ENDPOINT";

	private static final List<String> LINK_KEYS = List.of(RunaiModelGuard.WORKLOAD_ID_PROPERTY,
			RunaiModelGuard.WORKLOAD_NAME_PROPERTY, RunaiModelGuard.PROJECT_ID_PROPERTY,
			RunaiModelGuard.CLUSTER_ID_PROPERTY, RunaiModelGuard.TEMPLATE_ID_PROPERTY,
			RunaiModelGuard.AUTH_REQUIRED_PROPERTY);

	/** Link metadata written into an engine's {@code .smss}. */
	record Link(String workloadId, String workloadName, String projectId, String clusterId, String templateId,
			boolean authRequired) {

		static Link fromStatus(RunaiModelStatus status, String templateIdOverride) {
			String templateId = templateIdOverride != null && !templateIdOverride.isBlank()
					? templateIdOverride.strip()
					: status.getTemplateId();
			return new Link(status.getWorkloadId(), status.getName(), status.getProjectId(), status.getClusterId(),
					templateId, status.isAuthRequired());
		}
	}

	/** A registered SEMOSS model engine read from its {@code .smss} file. */
	record ModelEngine(String engineId, String engineName, String endpoint, String model, String workloadId,
			String workloadName, String projectId, String clusterId, String templateId, boolean authRequired,
			Path smss) {

		boolean isLinked() {
			return this.workloadId != null || this.workloadName != null;
		}

		ModelEngine withLink(Link link) {
			if (link == null) {
				return new ModelEngine(this.engineId, this.engineName, this.endpoint, this.model, null, null, null,
						null, null, false, this.smss);
			}
			return new ModelEngine(this.engineId, this.engineName, this.endpoint, this.model, link.workloadId(),
					link.workloadName(), link.projectId(), link.clusterId(), link.templateId(), link.authRequired(),
					this.smss);
		}

		Map<String, Object> toMap(List<String> calls) {
			Map<String, Object> map = new LinkedHashMap<>();
			map.put("engineId", this.engineId);
			map.put("engineName", this.engineName);
			map.put("endpoint", this.endpoint);
			map.put("model", this.model);
			map.put("workloadId", this.workloadId);
			map.put("workloadName", this.workloadName);
			map.put("projectId", this.projectId);
			map.put("clusterId", this.clusterId);
			map.put("templateId", this.templateId);
			map.put("authRequired", this.authRequired);
			map.put("calls", List.copyOf(calls));
			return map;
		}
	}

	private RunaiModelEngineLinks() {
	}

	static ModelEngine read(String engineId, Path smss) throws IOException {
		CaseInsensitiveProperties props = new CaseInsensitiveProperties();
		props.load(new StringReader(SmssFile.read(smss)));
		String name = blankToNull(props.getProperty(Constants.ENGINE_DISPLAY_NAME));
		if (name == null) {
			name = blankToNull(props.getProperty(Constants.ENGINE_ALIAS));
		}
		return new ModelEngine(engineId, name == null ? engineId : name, blankToNull(props.getProperty(ENDPOINT)),
				blankToNull(props.getProperty(MODEL)), blankToNull(props.getProperty(RunaiModelGuard.WORKLOAD_ID_PROPERTY)),
				blankToNull(props.getProperty(RunaiModelGuard.WORKLOAD_NAME_PROPERTY)),
				blankToNull(props.getProperty(RunaiModelGuard.PROJECT_ID_PROPERTY)),
				blankToNull(props.getProperty(RunaiModelGuard.CLUSTER_ID_PROPERTY)),
				blankToNull(props.getProperty(RunaiModelGuard.TEMPLATE_ID_PROPERTY)),
				Boolean.parseBoolean(props.getProperty(RunaiModelGuard.AUTH_REQUIRED_PROPERTY)), smss);
	}

	/** Which Run:ai models this engine calls, by matching endpoint URL or model name. */
	static List<String> calls(ModelEngine engine, List<RunaiModelStatus> models) {
		List<String> calls = new ArrayList<>();
		String engineEp = normalizeUrl(engine.endpoint());
		for (RunaiModelStatus model : models) {
			String name = model.getName();
			boolean byName = name != null && name.equals(engine.model());
			boolean byEndpoint = false;
			if (engineEp != null) {
				if (sameUrl(engineEp, model.getEndpoint())) {
					byEndpoint = true;
				} else {
					for (RunaiModelStatus.EndpointInfo ep : model.getEndpoints()) {
						if (sameUrl(engineEp, ep.url())) {
							byEndpoint = true;
							break;
						}
					}
				}
			}
			if (byName || byEndpoint) {
				calls.add(name != null ? name : model.getWorkloadId());
			}
		}
		return calls;
	}

	static boolean sameUrl(String normalizedEngineUrl, String candidate) {
		String other = normalizeUrl(candidate);
		if (other == null) {
			return false;
		}
		return normalizedEngineUrl.equals(other) || normalizedEngineUrl.equals(other + "/v1")
				|| other.equals(normalizedEngineUrl + "/v1");
	}

	static String normalizeUrl(String url) {
		String text = blankToNull(url);
		if (text == null) {
			return null;
		}
		while (text.endsWith("/")) {
			text = text.substring(0, text.length() - 1);
		}
		return text.toLowerCase(Locale.ROOT);
	}

	/**
	 * Produce updated {@code .smss} text with Run:ai link properties set, or
	 * stripped when {@code link} is {@code null}. The link goes at the end of the
	 * text, and every other line stays as it was.
	 */
	static String withLink(String smss, Link link) {
		if (link != null) {
			if (blankToNull(link.workloadId()) == null && blankToNull(link.workloadName()) == null) {
				throw new IllegalArgumentException("A Run:ai link requires at least workloadId or workloadName");
			}
			validateSafe(link.workloadId(), "workloadId");
			validateSafe(link.workloadName(), "workloadName");
			validateSafe(link.projectId(), "projectId");
			validateSafe(link.clusterId(), "clusterId");
			validateSafe(link.templateId(), "templateId");
		}
		PropertiesTextEditor text = new PropertiesTextEditor(smss);
		LINK_KEYS.forEach(text::remove);
		if (link != null) {
			setIfPresent(text, RunaiModelGuard.WORKLOAD_ID_PROPERTY, link.workloadId());
			setIfPresent(text, RunaiModelGuard.WORKLOAD_NAME_PROPERTY, link.workloadName());
			setIfPresent(text, RunaiModelGuard.PROJECT_ID_PROPERTY, link.projectId());
			setIfPresent(text, RunaiModelGuard.CLUSTER_ID_PROPERTY, link.clusterId());
			setIfPresent(text, RunaiModelGuard.TEMPLATE_ID_PROPERTY, link.templateId());
			if (link.authRequired()) {
				text.set(RunaiModelGuard.AUTH_REQUIRED_PROPERTY, true);
			}
		}
		return text.text();
	}

	/**
	 * Write the link into an smss file, or remove it when it is {@code null}.
	 *
	 * @return false when the file already said so, and was left alone
	 */
	static boolean writeLink(Path smss, Link link) throws IOException {
		return SmssFile.write(smss, withLink(SmssFile.read(smss), link));
	}

	private static void setIfPresent(PropertiesTextEditor text, String key, String value) {
		String clean = blankToNull(value);
		if (clean != null) {
			text.set(key, clean);
		}
	}

	private static void validateSafe(String value, String field) {
		if (value == null) {
			return;
		}
		if (value.indexOf('\n') >= 0 || value.indexOf('\r') >= 0 || value.indexOf('\\') >= 0) {
			throw new IllegalArgumentException(field + " must be a single line without backslashes");
		}
	}

	private static String blankToNull(String value) {
		return value == null || value.isBlank() ? null : value.strip();
	}
}
