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
package prerna.project.impl;

import java.io.BufferedReader;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.StringReader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.DigestOutputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import java.util.Properties;

import prerna.engine.impl.SmssFile;
import prerna.project.api.IProject;
import prerna.util.Constants;

/** Selects one complete signing profile and binds the SMSS values to an administrator's approval. */
final class PrivateKeyJwtProfile {

	static final String APPROVAL_FILE = "mcp-private-key-jwt.approvals";
	static final List<String> SMSS_KEYS = List.of(IProject.MCP_ENDPOINT, IProject.MCP_TOKEN_ENDPOINT,
			IProject.MCP_CLIENT_ID, IProject.MCP_ASSERTION_AUDIENCE, IProject.MCP_TOKEN_AUDIENCE,
			IProject.MCP_PRIVATE_KEY_FILE, IProject.MCP_KEY_ID);

	private PrivateKeyJwtProfile() {
	}

	/** Even a partial RDF profile is authoritative. Never fill its gaps from the project. */
	static Properties fromRdf(String projectId, Properties rdf) {
		Properties profile = new Properties();
		if (rdf != null) {
			String prefix = "MCP_PRIVATE_KEY_JWT." + projectId + ".";
			for (String key : SMSS_KEYS) {
				String suffix = key.equals(IProject.MCP_ENDPOINT) ? key : key.substring("MCP_".length());
				String value = rdf.getProperty(prefix + suffix);
				if (value != null) {
					profile.setProperty(key, value);
				}
			}
		}
		return profile;
	}

	/** Only the verified snapshot can select a key or destination. Project properties are mutable. */
	static Properties approvedSmss(String projectId, Properties smss, String rdfFile) {
		Properties profile = new Properties();
		if (smss == null || rdfFile == null || rdfFile.isBlank()) {
			throw new IllegalArgumentException("The project's private_key_jwt SMSS profile requires server approval.");
		}
		for (String key : SMSS_KEYS) {
			profile.setProperty(key, smss.getProperty(key, "").trim());
		}
		Path approvals = Path.of(rdfFile).resolveSibling(APPROVAL_FILE);
		String expected = fingerprint(projectId, profile);
		try (BufferedReader reader = Files.newBufferedReader(approvals)) {
			String line;
			while ((line = reader.readLine()) != null) {
				if (expected.equals(line.trim())) {
					return profile;
				}
			}
		} catch (IOException e) {
			throw new IllegalArgumentException("Cannot read the server's " + APPROVAL_FILE + " file.");
		}
		throw new IllegalArgumentException("The project's private_key_jwt SMSS profile requires server approval.");
	}

	/** Length-prefixed fields keep the project and each setting unambiguous, including empty optional values. */
	static String fingerprint(String projectId, Properties smss) {
		try {
			MessageDigest digest = MessageDigest.getInstance("SHA-256");
			try (var output = new DataOutputStream(new DigestOutputStream(OutputStream.nullOutputStream(), digest))) {
				output.writeUTF("private_key_jwt");
				output.writeUTF(projectId);
				for (String key : SMSS_KEYS) {
					output.writeUTF(key);
					output.writeUTF(smss.getProperty(key, "").trim());
				}
			}
			return HexFormat.of().formatHex(digest.digest());
		} catch (NoSuchAlgorithmException e) {
			throw new IllegalStateException("SHA-256 is unavailable.", e);
		} catch (IOException e) {
			throw new IllegalArgumentException("The private_key_jwt profile contains an oversized setting.");
		}
	}

	/** Print the fingerprint of a reviewed project file without opening the key or granting approval. */
	public static void main(String[] args) throws IOException {
		if (args.length != 1) {
			throw new IllegalArgumentException("Expected a project .smss file.");
		}
		Properties smss = new Properties();
		smss.load(new StringReader(SmssFile.read(Path.of(args[0]))));
		String projectId = smss.getProperty(Constants.PROJECT, "").trim();
		String scheme = smss.getProperty(IProject.MCP_AUTH_SCHEME, "").trim();
		if (projectId.isEmpty() || !"private_key_jwt".equalsIgnoreCase(scheme)) {
			throw new IllegalArgumentException("Expected a project with MCP_AUTH_SCHEME=private_key_jwt.");
		}
		System.out.println(fingerprint(projectId, smss));
	}
}
