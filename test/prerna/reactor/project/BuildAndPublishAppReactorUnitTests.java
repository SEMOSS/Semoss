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
package prerna.reactor.project;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import prerna.util.Constants;
import prerna.util.InternalUtility;

/**
 * Covers the request BuildAndPublishApp sends to the build service, against a
 * local server that stands in for the service.
 */
class BuildAndPublishAppReactorUnitTests {

	private static final String CLIENT_SOURCE = "zipped client source";
	private static final String BUILT_PORTAL = "zipped portal files";

	@TempDir
	Path folder;

	private final AtomicReference<String> contentType = new AtomicReference<>();
	private final AtomicReference<String> query = new AtomicReference<>();
	private final AtomicReference<String> body = new AtomicReference<>();
	private HttpServer server;
	private String serviceUrl;
	private Path clientZip;
	private Path portalsZip;
	private Properties savedCoreProp;
	private Properties rdfMap;

	@BeforeEach
	void start() throws IOException {
		this.savedCoreProp = InternalUtility.getCoreProp();
		this.rdfMap = new Properties();
		InternalUtility.setCoreProp(this.rdfMap);

		this.server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
		this.server.createContext("/build", exchange -> {
			this.contentType.set(exchange.getRequestHeaders().getFirst("Content-Type"));
			this.query.set(exchange.getRequestURI().getRawQuery());
			this.body.set(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
			reply(exchange, 200, BUILT_PORTAL);
		});
		this.server.createContext("/failing/build", exchange -> {
			exchange.getRequestBody().readAllBytes();
			reply(exchange, 500, "Build failed: exit code 1");
		});
		this.server.start();
		this.serviceUrl = "http://localhost:" + this.server.getAddress().getPort();

		this.clientZip = Files.writeString(this.folder.resolve("client.zip"), CLIENT_SOURCE);
		this.portalsZip = this.folder.resolve("portals.zip");
	}

	@AfterEach
	void stop() {
		this.server.stop(0);
		InternalUtility.setCoreProp(this.savedCoreProp);
	}

	@Test
	void theConfiguredUrlIsReadWithoutSpacesOrATrailingSlash() {
		assertNull(BuildAndPublishAppReactor.findConfiguredUrl());

		this.rdfMap.setProperty(BuildAndPublishAppReactor.NODE_SERVER_ENDPOINT, " " + this.serviceUrl + "/ ");

		assertEquals(this.serviceUrl, BuildAndPublishAppReactor.findConfiguredUrl());
	}

	@Test
	void theClientSourceIsSentAndTheBuiltFilesAreSaved() throws Exception {
		BuildAndPublishAppReactor.postMultipart(this.serviceUrl + "/build?buildCmd=pnpm+run+build&outDir=portals",
				this.clientZip, this.portalsZip);

		assertEquals(BUILT_PORTAL, Files.readString(this.portalsZip));
		assertEquals("buildCmd=pnpm+run+build&outDir=portals", this.query.get());
		assertTrue(this.contentType.get().startsWith("multipart/form-data"));
		assertTrue(this.body.get().contains("name=\"source\""));
		assertTrue(this.body.get().contains("filename=\"client.zip\""));
		assertTrue(this.body.get().contains("Content-Type: application/zip"));
		assertTrue(this.body.get().contains(CLIENT_SOURCE));
	}

	@Test
	void theBuildServiceIsReachedWhenTheListsCloseItsHost() throws Exception {
		this.rdfMap.setProperty(BuildAndPublishAppReactor.NODE_SERVER_ENDPOINT, this.serviceUrl);
		this.rdfMap.setProperty(Constants.BLACK_LIST_DOMAINS, "localhost, 127.0.0.0/8, ::1");
		this.rdfMap.setProperty(Constants.WHITE_LIST_DOMAINS, "example.com");

		BuildAndPublishAppReactor.postMultipart(this.serviceUrl + "/build", this.clientZip, this.portalsZip);

		assertEquals(BUILT_PORTAL, Files.readString(this.portalsZip));
	}

	@Test
	void aFailedBuildReportsTheServicesAnswer() {
		IOException failed = assertThrows(IOException.class, () -> BuildAndPublishAppReactor
				.postMultipart(this.serviceUrl + "/failing/build", this.clientZip, this.portalsZip));

		assertEquals("Build service returned HTTP 500: Build failed: exit code 1", failed.getMessage());
		assertFalse(Files.exists(this.portalsZip));
	}

	private static void reply(HttpExchange exchange, int status, String body) throws IOException {
		byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
		exchange.sendResponseHeaders(status, bytes.length);
		try (OutputStream out = exchange.getResponseBody()) {
			out.write(bytes);
		}
	}
}
