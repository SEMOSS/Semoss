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
package prerna.cluster.sync.impl;

import java.util.Arrays;
import java.util.List;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonParseException;

/**
 * A change that one node publishes to its peers, with the method they run to
 * pull it. The event is sent between the nodes as JSON.
 */
class ClusterSyncEvent {

	private static final Gson GSON = new GsonBuilder().disableHtmlEscaping().create();

	private String nodeId;
	private String path;
	private String methodName;
	private List<Object> params;

	public ClusterSyncEvent(String nodeId, String path, String methodName, Object... params) {
		this(nodeId, path, methodName, Arrays.asList(params));
	}

	public ClusterSyncEvent(String nodeId, String path, String methodName, List<Object> params) {
		this.nodeId = nodeId;
		this.path = path;
		this.methodName = methodName;
		this.params = params;
	}

	public String getNodeId() {
		return nodeId;
	}

	public String getMethodName() {
		return methodName;
	}

	public List<Object> getParams() {
		return params;
	}

	public String getPath() {
		return path;
	}

	/**
	 * Writes the event as JSON, which {@link #fromJson(String)} reads back.
	 *
	 * @return the event as JSON
	 */
	String toJson() {
		return GSON.toJson(this);
	}

	/**
	 * Reads an event that {@link #toJson()} wrote.
	 *
	 * @param json the event as JSON
	 * @return the event
	 * @throws JsonParseException if the text is empty or is not an event
	 */
	static ClusterSyncEvent fromJson(String json) {
		ClusterSyncEvent event = GSON.fromJson(json, ClusterSyncEvent.class);
		if (event == null) {
			throw new JsonParseException("The cluster sync event is empty");
		}
		return event;
	}
}
