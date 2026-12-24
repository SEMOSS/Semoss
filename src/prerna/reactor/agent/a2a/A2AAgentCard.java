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
package prerna.reactor.agent.a2a;

import java.net.URI;
import java.util.ArrayList;
import java.util.List;

import org.apache.commons.lang3.StringUtils;
import org.json.JSONArray;
import org.json.JSONObject;

import prerna.util.ValueUtils;

/**
 * What an external agent says about itself in its A2A agent card, and where its
 * messages go.
 *
 * @param name        the agent's name
 * @param description what it does, or null
 * @param version     its own version, or null
 * @param provider    who runs it, or null
 * @param skills      the names of its skills
 * @param url         where its JSON-RPC messages go
 * @param tenant      the tenant to name in each call, or null
 * @param streaming   whether it can send its reply as it writes it
 */
public record A2AAgentCard(String name, String description, String version, String provider, List<String> skills,
		URI url, String tenant, boolean streaming) {

	/** The protocol binding this platform speaks. */
	private static final String JSON_RPC = "JSONRPC";
	/** The most skills kept from a card. */
	private static final int MAX_SKILLS = 50;
	/** The most characters kept from each text of a card. */
	private static final int MAX_TEXT_CHARS = 2000;

	/**
	 * Reads a card.
	 *
	 * @param card    the card's JSON
	 * @param cardUrl where the card was read, which a relative url is under
	 * @return the card
	 * @throws A2AException when the card is not one of an A2A 1.0 agent that takes
	 *                      JSON-RPC messages
	 */
	static A2AAgentCard parse(JSONObject card, URI cardUrl) {
		JSONObject target = jsonRpcInterface(card);
		if (target == null) {
			throw new A2AException(unsupportedReason(card));
		}
		URI url;
		try {
			url = cardUrl.resolve(target.optString("url").trim());
		} catch (IllegalArgumentException e) {
			throw new A2AException("The agent's card holds an address that is not a valid url", e);
		}
		JSONObject capabilities = card.optJSONObject("capabilities");
		JSONObject provider = card.optJSONObject("provider");
		String name = text(card, "name");
		return new A2AAgentCard(name == null ? "External agent" : name, text(card, "description"),
				text(card, "version"), provider == null ? null : text(provider, "organization"), skillNames(card), url,
				text(target, "tenant"), capabilities != null && capabilities.optBoolean("streaming", false));
	}

	/** The first A2A 1.x JSON-RPC interface of a card, in its order, or null. */
	private static JSONObject jsonRpcInterface(JSONObject card) {
		JSONArray interfaces = card.optJSONArray("supportedInterfaces");
		for (int i = 0; interfaces != null && i < interfaces.length(); i++) {
			JSONObject candidate = interfaces.optJSONObject(i);
			if (candidate != null && JSON_RPC.equalsIgnoreCase(candidate.optString("protocolBinding").trim())
					&& isVersionOne(candidate.optString("protocolVersion").trim())
					&& !candidate.optString("url").isBlank()) {
				return candidate;
			}
		}
		return null;
	}

	private static boolean isVersionOne(String version) {
		return version.equals("1") || version.startsWith("1.");
	}

	/** Why a card cannot be used, for the person connecting the agent. */
	private static String unsupportedReason(JSONObject card) {
		JSONArray interfaces = card.optJSONArray("supportedInterfaces");
		// Cards before 1.0 have one url and the version beside it
		if (interfaces == null || interfaces.isEmpty()) {
			String version = text(card, "protocolVersion");
			return card.has("url") || version != null
					? "This agent uses an older A2A version" + (version == null ? "" : " (" + version + ")")
							+ ". Only A2A 1.0 can be connected for now"
					: "This is not the card of an A2A agent";
		}
		List<String> offered = new ArrayList<>();
		for (int i = 0; i < interfaces.length(); i++) {
			JSONObject candidate = interfaces.optJSONObject(i);
			if (candidate != null) {
				offered.add(StringUtils.abbreviate(candidate.optString("protocolBinding", "?") + " "
						+ candidate.optString("protocolVersion", "?"), 60));
			}
		}
		return "This agent takes " + String.join(", ", offered)
				+ ". Only A2A 1.0 over JSON-RPC can be connected for now";
	}

	private static List<String> skillNames(JSONObject card) {
		List<String> names = new ArrayList<>();
		JSONArray skills = card.optJSONArray("skills");
		for (int i = 0; skills != null && i < skills.length() && names.size() < MAX_SKILLS; i++) {
			JSONObject skill = skills.optJSONObject(i);
			String name = skill == null ? null : text(skill, "name");
			if (name != null) {
				names.add(name);
			}
		}
		return List.copyOf(names);
	}

	/** A text of the card, trimmed and cut to a length to keep, or null. */
	private static String text(JSONObject json, String key) {
		Object value = json.opt(key);
		String text = value instanceof String string ? ValueUtils.trimToNull(string) : null;
		return text == null ? null : StringUtils.abbreviate(text, MAX_TEXT_CHARS);
	}
}
