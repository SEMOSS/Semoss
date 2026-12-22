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
package prerna.reactor.agent.screenshot;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HexFormat;
import java.util.Locale;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;
import java.util.zip.ZipOutputStream;

import org.apache.commons.codec.digest.DigestUtils;
import org.apache.commons.io.FileUtils;
import org.apache.hc.client5.http.classic.methods.HttpPost;
import org.apache.hc.client5.http.config.RequestConfig;
import org.apache.hc.client5.http.entity.mime.MultipartEntityBuilder;
import org.apache.hc.client5.http.impl.classic.HttpClients;
import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.util.Timeout;
import org.apache.logging.log4j.LogManager;
import org.json.JSONObject;
import org.jsoup.Jsoup;

import com.microsoft.playwright.Route;

import prerna.util.Utility;

/** Private to one harness invocation. The caller serializes capture and replacement. */
final class AppScreenshotPreview implements AutoCloseable {
	private static final String COMMAND = "pnpm install --no-frozen-lockfile && pnpm run build";
	private Path assets;
	private Path root;
	private String revision;

	Path root() {
		return root;
	}

	boolean requiresBuild() {
		return assets != null && source(assets).endsWith("client");
	}

	private static Path source(Path assets) {
		Path client = assets.resolve("client");
		return Files.isRegularFile(client.resolve("package.json")) || Files.isDirectory(client.resolve("src"))
				? client : assets.resolve("portals");
	}

	boolean current() throws IOException {
		return root != null && revision.equals(fingerprint(source(assets)));
	}

	Path prepare(Path assets, String projectId) throws IOException {
		Path source = source(assets);
		String hash = fingerprint(source);
		if (hash.equals(revision)) {
			return root;
		}
		close();
		Path temp = Files.createTempDirectory("semoss-screenshot-");
		try {
			if (source.endsWith("client")) {
				build(source, temp);
			} else {
				FileUtils.copyDirectory(source.toFile(), temp.toFile());
			}
			Path index = temp.resolve("index.html");
			if (!Files.isRegularFile(index)) {
				throw new IOException("The preview has no index.html.");
			}
			prepareIndex(index, projectId);
			if (!hash.equals(fingerprint(source(assets)))) {
				throw new IOException("Source changed during preview preparation. Retry ScreenshotApp.");
			}
			this.assets = assets;
			revision = hash;
			root = temp;
			return root;
		} finally {
			if (root == null) {
				FileUtils.deleteDirectory(temp.toFile());
			}
		}
	}

	private static String fingerprint(Path dir) throws IOException {
		if (!Files.isDirectory(dir) || Files.isSymbolicLink(dir)) {
			throw new IOException("Expected client/package.json or portals/index.html in the project.");
		}
		var digest = DigestUtils.getSha256Digest();
		digest.update(dir.getFileName().toString().getBytes(StandardCharsets.UTF_8));
		try (var paths = Files.walk(dir)) {
			for (Path path : paths.sorted().toList()) {
				if (Files.isSymbolicLink(path)) {
					throw new IOException("Preview source cannot contain symbolic links.");
				}
				if (Files.isRegularFile(path)) {
					digest.update(dir.relativize(path).toString().getBytes(StandardCharsets.UTF_8));
					digest.update((byte) 0);
					try (var in = Files.newInputStream(path)) {
						digest.update(DigestUtils.sha256(in));
					}
				}
			}
		}
		return HexFormat.of().formatHex(digest.digest());
	}

	private static void build(Path source, Path temp) throws IOException {
		if (!Files.isRegularFile(source.resolve("package.json"))) {
			throw new IOException("The client folder is missing package.json. Fix it before previewing.");
		}
		String endpoint = Utility.getDIHelperProperty("NODE_SERVER_ENDPOINT");
		if (endpoint == null || endpoint.isBlank()) {
			throw new IOException("NODE_SERVER_ENDPOINT is required for client previews.");
		}
		Path archive = Files.createTempFile("semoss-preview-source-", ".zip");
		try {
			try (var zip = new ZipOutputStream(Files.newOutputStream(archive)); var files = Files.walk(source)) {
				for (Path file : files.filter(Files::isRegularFile).toList()) {
					zip.putNextEntry(new ZipEntry(source.relativize(file).toString().replace('\\', '/')));
					Files.copy(file, zip);
					zip.closeEntry();
				}
			}
			var post = new HttpPost(endpoint.trim().replaceFirst("/$", "") + "/build?buildCmd="
					+ URLEncoder.encode(COMMAND, StandardCharsets.UTF_8) + "&outDir=portals");
			post.setConfig(RequestConfig.custom().setResponseTimeout(Timeout.ofMinutes(10)).build());
			post.setEntity(MultipartEntityBuilder.create()
					.addBinaryBody("source", archive.toFile(), ContentType.create("application/zip"), "client.zip").build());
			try (var client = HttpClients.custom().disableRedirectHandling().build()) {
				client.execute(post, response -> {
					if (response.getCode() != 200 || response.getEntity() == null) {
						String error = response.getEntity() == null ? "" :
								new String(response.getEntity().getContent().readNBytes(2000), StandardCharsets.UTF_8);
						throw new IOException("Preview build failed (HTTP " + response.getCode() + ") " + error);
					}
					extract(response.getEntity().getContent(), temp);
					return null;
				});
			}
		} finally {
			Files.deleteIfExists(archive);
		}
	}

	private static void extract(InputStream body, Path temp) throws IOException {
		try (var zip = new ZipInputStream(body)) {
			for (ZipEntry entry; (entry = zip.getNextEntry()) != null;) {
				if (entry.isDirectory()) {
					continue;
				}
				String name = entry.getName().replace('\\', '/').replaceFirst("^portals/", "");
				Path file = temp.resolve(name).normalize();
				if (!file.startsWith(temp)) {
					throw new IOException("Invalid preview archive path");
				}
				Files.createDirectories(file.getParent());
				Files.copy(zip, file);
			}
		}
	}

	private static void prepareIndex(Path index, String projectId) throws IOException {
		var doc = Jsoup.parse(index.toFile(), "UTF-8");
		doc.outputSettings().prettyPrint(false);
		for (var tag : doc.select("script[src],link[rel=stylesheet][href]")) {
			String url = tag.attr(tag.hasAttr("src") ? "src" : "href");
			if (url.matches("/[^/].*\\.(js|mjs|css)([?#].*)?")) {
				throw new IOException("Use relative asset URLs in the preview (Vite base './'). Found " + url);
			}
		}
		doc.select("#semoss-env, #semoss-sdk-importmap").remove();
		doc.head().prependElement("script").attr("id", "semoss-env").attr("type", "application/json")
				.html(new JSONObject().put("APP", projectId).put("MODULE", Utility.getApplicationRouteAndContextPath()).toString());
		if (doc.selectFirst("script[type=importmap]") == null) {
			String route = Utility.getApplicationOptionalRoutePath();
			String sdk = (route == null || route.isEmpty() ? "" : "/" + route) + "/" + Utility.getFEWebAppName()
					+ "/libs/sdk/dist/index.mjs";
			doc.head().prependElement("script").attr("id", "semoss-sdk-importmap").attr("type", "importmap")
					.html(new JSONObject().put("imports", new JSONObject().put("@semoss/sdk", sdk)).toString());
		}
		Files.writeString(index, doc.html());
	}

	static boolean serve(Route route, URI portal, Path root) {
		URI url = URI.create(route.request().url());
		if (!portal.getScheme().equalsIgnoreCase(url.getScheme()) || !portal.getHost().equalsIgnoreCase(url.getHost())
				|| AppScreenshotRouteGuard.effectivePort(portal.getScheme(), portal.getPort())
						!= AppScreenshotRouteGuard.effectivePort(url.getScheme(), url.getPort())
				|| !url.getPath().startsWith(portal.getPath())) {
			return false;
		}
		try {
			String relative = url.getPath().substring(portal.getPath().length());
			Path file = root.resolve(relative).normalize();
			if (relative.isEmpty() || relative.endsWith("/")) {
				file = file.resolve("index.html");
			}
			if (file.startsWith(root) && Files.isRegularFile(file) && file.toRealPath().startsWith(root.toRealPath())) {
				String type = switch (file.getFileName().toString().toLowerCase(Locale.ROOT).replaceFirst("^.*\\.", "")) {
					case "js", "mjs" -> "text/javascript";
					case "css" -> "text/css";
					case "html", "htm" -> "text/html; charset=utf-8";
					case "svg" -> "image/svg+xml";
					case "wasm" -> "application/wasm";
					default -> Files.probeContentType(file);
				};
				route.fulfill(new Route.FulfillOptions().setPath(file).setContentType(type == null ? "application/octet-stream" : type));
				return true;
			}
		} catch (IOException | IllegalArgumentException ignored) {
			// Missing preview files must never fall through to a published asset.
		}
		route.fulfill(new Route.FulfillOptions().setStatus(404).setBody("Preview asset unavailable"));
		return true;
	}

	@Override
	public void close() {
		if (root != null) {
			try {
				FileUtils.deleteDirectory(root.toFile());
			} catch (IOException e) {
				LogManager.getLogger(AppScreenshotPreview.class).warn("Could not remove screenshot preview", e);
			}
			root = null;
			revision = null;
		}
	}
}
