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
package prerna.util.git;

import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Base64;
import java.util.zip.GZIPInputStream;

import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.transport.PacketLineOut;
import org.eclipse.jgit.transport.ReceiveCommand.Result;
import org.eclipse.jgit.transport.ReceivePack;
import org.eclipse.jgit.transport.RefAdvertiser.PacketLineOutRefAdvertiser;
import org.eclipse.jgit.transport.UploadPack;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

/**
 * Serves one git repository over HTTP on this machine, for fetch, pull, push
 * and clone. It can ask for a login, and remembers the one it got.
 */
public final class LocalGitServer implements AutoCloseable {

	private final HttpServer server;
	private final Path repository;
	private volatile String requiredLogin;
	private volatile String login;
	private volatile String refusal;
	private volatile boolean asked;

	public LocalGitServer(Path repository) throws IOException {
		this.repository = repository;
		this.server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
		this.server.createContext("/", this::answer);
		this.server.start();
	}

	/** The address of the repository, which is named tools. */
	public String address() {
		return "http://127.0.0.1:" + this.server.getAddress().getPort() + "/team/tools.git";
	}

	/** Answers only requests with this login from now on. */
	public void requireLogin(String username, String password) {
		this.requiredLogin = "Basic "
				+ Base64.getEncoder().encodeToString((username + ":" + password).getBytes(StandardCharsets.UTF_8));
	}

	/** Answers every push with this reason from now on, and keeps nothing of it. */
	public void refusePushes(String reason) {
		this.refusal = reason;
	}

	/** Whether any request came in. */
	public boolean wasAsked() {
		return this.asked;
	}

	/** The login of the last request that had one, or null. */
	public String loginItGot() {
		return this.login;
	}

	private void answer(HttpExchange exchange) throws IOException {
		try (exchange) {
			this.asked = true;
			String sent = exchange.getRequestHeaders().getFirst("Authorization");
			if (sent != null) {
				this.login = sent;
			}
			if (this.requiredLogin != null && !this.requiredLogin.equals(sent)) {
				exchange.getResponseHeaders().set("WWW-Authenticate", "Basic realm=\"git\"");
				exchange.sendResponseHeaders(401, -1);
				return;
			}

			String path = exchange.getRequestURI().getPath();
			boolean isList = path.endsWith("/info/refs");
			boolean isPush = (isList ? exchange.getRequestURI().getQuery() : path).endsWith("git-receive-pack");
			String service = isPush ? "git-receive-pack" : "git-upload-pack";
			exchange.getResponseHeaders().set("Content-Type",
					"application/x-" + service + (isList ? "-advertisement" : "-result"));
			exchange.sendResponseHeaders(200, 0);
			try (Git git = Git.open(this.repository.toFile())) {
				if (isList) {
					PacketLineOut out = new PacketLineOut(exchange.getResponseBody());
					out.writeString("# service=" + service + "\n");
					out.end();
					list(git, isPush, new PacketLineOutRefAdvertiser(out));
				} else if (isPush) {
					receive(git).receive(requestBody(exchange), exchange.getResponseBody(), null);
				} else {
					upload(git).upload(requestBody(exchange), exchange.getResponseBody(), null);
				}
			}
		}
	}

	private void list(Git git, boolean isPush, PacketLineOutRefAdvertiser refs) throws IOException {
		if (isPush) {
			receive(git).sendAdvertisedRefs(refs);
		} else {
			upload(git).sendAdvertisedRefs(refs);
		}
	}

	private static UploadPack upload(Git git) {
		UploadPack upload = new UploadPack(git.getRepository());
		upload.setBiDirectionalPipe(false);
		return upload;
	}

	private ReceivePack receive(Git git) {
		ReceivePack receive = new ReceivePack(git.getRepository());
		receive.setBiDirectionalPipe(false);
		if (this.refusal != null) {
			receive.setPreReceiveHook((pack, commands) -> commands
					.forEach(command -> command.setResult(Result.REJECTED_OTHER_REASON, this.refusal)));
		}
		return receive;
	}

	private static InputStream requestBody(HttpExchange exchange) throws IOException {
		boolean isZipped = "gzip".equals(exchange.getRequestHeaders().getFirst("Content-Encoding"));
		return isZipped ? new GZIPInputStream(exchange.getRequestBody()) : exchange.getRequestBody();
	}

	@Override
	public void close() {
		this.server.stop(0);
	}
}
