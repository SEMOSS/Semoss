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
package prerna.reactor.qs.source;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import prerna.om.Insight;
import prerna.query.querystruct.CsvQueryStruct;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.security.HttpStatusException;
import prerna.util.Constants;
import prerna.util.InternalUtility;

class URLSourceReactorUnitTests {

	private static final String PEOPLE = "person,age\nAda,36\nGrace,45\n";

	@TempDir
	Path insightFolder;

	private final AtomicInteger requests = new AtomicInteger();
	private HttpServer server;
	private String baseUrl;
	private Properties savedCoreProp;
	private Properties rdfMap;

	@BeforeEach
	void setRdfMap() {
		this.savedCoreProp = InternalUtility.getCoreProp();
		this.rdfMap = new Properties();
		InternalUtility.setCoreProp(this.rdfMap);
	}

	@AfterEach
	void restoreRdfMap() {
		InternalUtility.setCoreProp(this.savedCoreProp);
	}

	@BeforeEach
	void startServer() throws IOException {
		this.server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
		this.server.createContext("/people.csv", exchange -> reply(exchange, 200, PEOPLE));
		this.server.createContext("/empty.csv", exchange -> reply(exchange, 200, ""));
		this.server.createContext("/missing.csv", exchange -> reply(exchange, 404, "no such file"));
		this.server.createContext("/moved.csv", exchange -> {
			// the same server by another name, so the host resolves and only the lists can
			// stop the redirect
			exchange.getResponseHeaders().add("Location",
					"http://localhost:" + this.server.getAddress().getPort() + "/people.csv");
			reply(exchange, 302, "");
		});
		this.server.start();
		this.baseUrl = "http://127.0.0.1:" + this.server.getAddress().getPort();
	}

	@AfterEach
	void stopServer() {
		this.server.stop(0);
	}

	@Test
	void aWebAddressIsSavedInTheInsightFolderForTheImportToDelete() throws IOException {
		CsvQueryStruct qs = read(this.baseUrl + "/people.csv");

		Path saved = Path.of(qs.getFilePath());
		assertEquals(this.insightFolder, saved.getParent());
		assertEquals(PEOPLE, Files.readString(saved));
		assertEquals(Set.of("person", "age"), qs.getColumnTypes().keySet());
		// the import deletes the file of an API call and keeps the file of an upload
		assertEquals(CsvQueryStruct.ORIG_SOURCE.API_CALL, qs.getSource());
	}

	@Test
	void aFileOnTheServerIsRefused(@TempDir Path elsewhere) throws IOException {
		Path secret = Files.writeString(elsewhere.resolve("secret.csv"), PEOPLE);

		assertRefused(secret.toUri().toString(), "must start with http:// or https://");
	}

	@ParameterizedTest
	@ValueSource(strings = { "FILE:/etc/hosts", "ftp://example.com/people.csv", "jar:file:/app.jar!/people.csv",
			"example.com/people.csv", "/etc/hosts" })
	void anAddressThatIsNotAWebAddressIsRefused(String url) {
		assertRefused(url, "must start with http:// or https://");
	}

	@Test
	void aBlankAddressIsRefused() {
		assertRefused("  ", "Need to specify the url");
	}

	@Test
	void aBlacklistedAddressIsNotCalled() {
		this.rdfMap.setProperty(Constants.BLACK_LIST_DOMAINS, "127.0.0.0/8");

		assertRefused(this.baseUrl + "/people.csv", "127.0.0.1");
		assertEquals(0, this.requests.get());
	}

	@Test
	void anAddressOutsideTheWhitelistIsNotCalled() {
		this.rdfMap.setProperty(Constants.WHITE_LIST_DOMAINS, "example.com");

		assertRefused(this.baseUrl + "/people.csv", "127.0.0.1");
		assertEquals(0, this.requests.get());
	}

	@Test
	void aRedirectToABlacklistedHostIsNotFollowed() {
		this.rdfMap.setProperty(Constants.BLACK_LIST_DOMAINS, "localhost");

		assertRefused(this.baseUrl + "/moved.csv", "not allowed to make requests to the host: localhost");
		// only the first address was called, not the one it redirects to
		assertEquals(1, this.requests.get());
	}

	@Test
	void aFailedStatusIsReportedAndLeavesNoFile() {
		HttpStatusException failed = assertThrows(HttpStatusException.class, () -> read(this.baseUrl + "/missing.csv"));

		assertEquals(404, failed.getStatusCode());
		assertNoFileIsLeft();
	}

	@Test
	void anEmptyFileIsReportedAndRemoved() {
		assertRefused(this.baseUrl + "/empty.csv", "empty file");
	}

	/**
	 * Runs the reactor for one address, with an insight that keeps its files in the
	 * test's folder.
	 */
	private CsvQueryStruct read(String url) {
		Insight insight = mock(Insight.class);
		when(insight.getInsightFolder()).thenReturn(this.insightFolder.toString());
		URLSourceReactor reactor = new URLSourceReactor();
		reactor.setInsight(insight);
		reactor.getNounStore().makeGenRowStruct(ReactorKeysEnum.URL.getKey()).addLiteral(url);
		return (CsvQueryStruct) reactor.execute().getValue();
	}

	/** Checks that the address fails with the message and leaves no file. */
	private void assertRefused(String url, String message) {
		IllegalArgumentException refused = assertThrows(IllegalArgumentException.class, () -> read(url));

		assertTrue(refused.getMessage().contains(message), refused.getMessage());
		assertNoFileIsLeft();
	}

	/** Checks that the insight folder is empty. */
	private void assertNoFileIsLeft() {
		assertEquals(0, this.insightFolder.toFile().list().length);
	}

	/** Counts the request and answers it with the text. */
	private void reply(HttpExchange exchange, int status, String body) throws IOException {
		this.requests.incrementAndGet();
		if (body.isEmpty()) {
			// -1 says there is no body, where 0 would start one of unknown length
			exchange.sendResponseHeaders(status, -1);
			exchange.close();
			return;
		}
		byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
		exchange.sendResponseHeaders(status, bytes.length);
		try (OutputStream out = exchange.getResponseBody()) {
			out.write(bytes);
		}
	}
}
