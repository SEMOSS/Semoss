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
package prerna.engine.impl.function.http;

import java.math.BigDecimal;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonParser;
import com.google.gson.ToNumberPolicy;
import com.google.gson.reflect.TypeToken;

/**
 * The reusable request a REST function engine makes: a method, a path, query
 * values, headers and a body, any of which can contain {@code {{name}}}
 * placeholders. Each placeholder is a parameter of the call.
 *
 * <p>
 * Parsing validates the template once; {@link #render(Map)} fills it in for one
 * call. Path and query values are percent-encoded, header values may not contain
 * line breaks, and in a JSON body a placeholder inside quotes inserts escaped
 * text while a bare placeholder inserts a typed JSON value.
 */
public final class HttpRequestTemplate {

	public static final String METHOD_KEY = "HTTP_METHOD";
	public static final String PATH_KEY = "REQUEST_PATH";
	public static final String QUERY_KEY = "REQUEST_QUERY";
	public static final String HEADERS_KEY = "REQUEST_HEADERS";
	public static final String BODY_TYPE_KEY = "BODY_TYPE";
	public static final String BODY_KEY = "REQUEST_BODY";
	public static final String TIMEOUT_KEY = "TIMEOUT_SECONDS";
	public static final String DEFAULTS_KEY = "PARAMETER_DEFAULTS";
	public static final String PARAMETERS_KEY = "FUNCTION_PARAMETERS";

	public static final int MIN_TIMEOUT_SECONDS = 1;
	public static final int MAX_TIMEOUT_SECONDS = 120;
	public static final int DEFAULT_TIMEOUT_SECONDS = 30;

	/** How the request body is built. */
	public enum BodyType {
		NONE, JSON, FORM, RAW
	}

	/** One parameter of the call. A parameter without a default is required. */
	public record ParameterSpec(String name, String type, String description, boolean required,
			Object defaultValue) {
	}

	/**
	 * One row of a query, header or form table. A disabled row is kept so it can
	 * be switched back on, but it is never sent and its placeholders are not
	 * parameters.
	 */
	public record Row(String name, String value, boolean enabled, String description) {
	}

	/** A call with every placeholder filled in, ready to send. */
	public record RenderedRequest(String method, String path, List<Map.Entry<String, String>> query,
			Map<String, String> headers, byte[] body, int timeoutSeconds) {
	}

	static final Set<String> METHODS = Set.of("GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS");
	static final Set<String> TYPES = Set.of("string", "integer", "number", "boolean", "array", "object");
	static final Pattern HEADER_NAME = Pattern.compile("^[A-Za-z0-9!#$%&'*+.^_`|~-]+$");
	/** Whether a header name carries a credential, by name or because the platform treats its name as a secret. */
	public static boolean isCredentialHeader(String name) {
		return name != null && (CREDENTIAL_HEADERS.contains(name.toLowerCase(Locale.ROOT))
				|| prerna.security.SensitiveKeys.isSensitiveKey(name));
	}

	/** Secrets belong in the engine's auth fields, never in a plain header. */
	static final Set<String> CREDENTIAL_HEADERS = Set.of("authorization", "proxy-authorization", "cookie",
			"x-api-key", "api-key", "apikey", "x-auth-token");
	private static final Pattern PLACEHOLDER = Pattern.compile("\\{\\{\\s*([A-Za-z_][A-Za-z0-9_]*)\\s*}}");
	private static final Logger classLogger = LogManager.getLogger(HttpRequestTemplate.class);
	/** Shared by the REST engine and the call runner: whole numbers stay whole (58, not 58.0). */
	public static final Gson GSON = new GsonBuilder().disableHtmlEscaping()
			.setObjectToNumberStrategy(ToNumberPolicy.LONG_OR_DOUBLE).create();

	private final String method;
	private final String path;
	private final List<Row> query;
	private final List<Row> headers;
	private final BodyType bodyType;
	private final String body;
	private final List<Row> formRows;
	private final int timeoutSeconds;
	private final Map<String, ParameterSpec> parameters;
	/** An engine written before templates existed: extra arguments are ignored and optional ones may be left out. */
	private final boolean legacy;

	private HttpRequestTemplate(String method, String path, List<Row> query, List<Row> headers, BodyType bodyType,
			String body, List<Row> formRows, int timeoutSeconds, Map<String, ParameterSpec> parameters,
			boolean legacy) {
		this.method = method;
		this.path = path;
		this.query = query;
		this.headers = headers;
		this.bodyType = bodyType;
		this.body = body;
		this.formRows = formRows;
		this.timeoutSeconds = timeoutSeconds;
		this.parameters = parameters;
		this.legacy = legacy;
	}

	public String method() {
		return this.method;
	}

	public String path() {
		return this.path;
	}

	/** @return every query row, including disabled ones */
	public List<Row> query() {
		return this.query;
	}

	/** @return every header row, including disabled ones */
	public List<Row> headers() {
		return this.headers;
	}

	/** @return every form-body row, including disabled ones; empty unless the body is a form */
	public List<Row> formRows() {
		return this.formRows;
	}

	/** @return true for an engine that still uses the original URL / HEADERS settings */
	public boolean isLegacy() {
		return this.legacy;
	}

	public BodyType bodyType() {
		return this.bodyType;
	}

	public String body() {
		return this.body;
	}

	public int timeoutSeconds() {
		return this.timeoutSeconds;
	}

	/** @return the call's parameters in the order they first appear */
	public List<ParameterSpec> parameters() {
		return List.copyOf(this.parameters.values());
	}

	/**
	 * Reads and validates the template from an engine's settings.
	 *
	 * @throws IllegalArgumentException when a value is missing or not allowed
	 */
	public static HttpRequestTemplate parse(Properties smss) {
		String method = text(smss, METHOD_KEY, "GET").toUpperCase(Locale.ROOT);
		if (!METHODS.contains(method)) {
			throw new IllegalArgumentException(METHOD_KEY + " must be one of " + new java.util.TreeSet<>(METHODS) + ".");
		}
		String path = text(smss, PATH_KEY, "/");
		validatePath(path);

		List<Row> query = rows(smss.getProperty(QUERY_KEY), QUERY_KEY);
		List<Row> headers = rows(smss.getProperty(HEADERS_KEY), HEADERS_KEY);
		Set<String> seenHeaders = new java.util.HashSet<>();
		for (Row row : headers) {
			if (!row.enabled()) {
				continue;
			}
			String name = row.name();
			if (!HEADER_NAME.matcher(name).matches()) {
				throw new IllegalArgumentException(HEADERS_KEY + " has an invalid header name '" + name + "'.");
			}
			if (CREDENTIAL_HEADERS.contains(name.toLowerCase(Locale.ROOT))) {
				throw new IllegalArgumentException(HEADERS_KEY + " cannot carry the credential header '" + name
						+ "'; use the authentication fields so the secret is stored safely.");
			}
			if (!seenHeaders.add(name.toLowerCase(Locale.ROOT))) {
				throw new IllegalArgumentException(HEADERS_KEY + " lists the header '" + name + "' more than once.");
			}
		}

		BodyType bodyType = bodyType(smss);
		String body = smss.getProperty(BODY_KEY) == null ? "" : smss.getProperty(BODY_KEY).trim();
		if (bodyType != BodyType.NONE && ("GET".equals(method) || "HEAD".equals(method))) {
			throw new IllegalArgumentException(method + " requests cannot send a body.");
		}
		List<Row> formRows = new ArrayList<>();
		if (bodyType == BodyType.NONE) {
			body = "";
		} else if (bodyType == BodyType.FORM) {
			formRows = rows(body, BODY_KEY);
			if (formRows.stream().noneMatch(Row::enabled)) {
				throw new IllegalArgumentException(BODY_KEY + " is required for a form body.");
			}
		} else if (body.isEmpty()) {
			throw new IllegalArgumentException(BODY_KEY + " is required for a " + bodyType.name().toLowerCase(Locale.ROOT)
					+ " body.");
		}

		int timeout = DEFAULT_TIMEOUT_SECONDS;
		String rawTimeout = smss.getProperty(TIMEOUT_KEY);
		if (rawTimeout != null && !rawTimeout.isBlank()) {
			try {
				timeout = Integer.parseInt(rawTimeout.trim());
			} catch (NumberFormatException e) {
				throw new IllegalArgumentException(TIMEOUT_KEY + " must be a whole number of seconds.");
			}
			if (timeout < MIN_TIMEOUT_SECONDS || timeout > MAX_TIMEOUT_SECONDS) {
				throw new IllegalArgumentException(TIMEOUT_KEY + " must be from " + MIN_TIMEOUT_SECONDS + " through "
						+ MAX_TIMEOUT_SECONDS + ".");
			}
		}

		// Placeholders, in first-use order. A disabled row contributes none.
		List<String> names = new ArrayList<>();
		collect(path, names);
		enabled(query).forEach(row -> collect(row.value(), names));
		enabled(headers).forEach(row -> collect(row.value(), names));
		enabled(formRows).forEach(row -> collect(row.value(), names));
		if (bodyType == BodyType.JSON || bodyType == BodyType.RAW) {
			collect(body, names);
		}
		rejectBrokenPlaceholders(PATH_KEY, path);
		enabled(query).forEach(row -> rejectBrokenPlaceholders(QUERY_KEY, row.value()));
		enabled(headers).forEach(row -> rejectBrokenPlaceholders(HEADERS_KEY, row.value()));
		enabled(formRows).forEach(row -> rejectBrokenPlaceholders(BODY_KEY, row.value()));
		if (bodyType == BodyType.JSON || bodyType == BodyType.RAW) {
			rejectBrokenPlaceholders(BODY_KEY, body);
		}

		Map<String, Map<String, Object>> declared = declared(smss);
		for (String name : declared.keySet()) {
			if (!names.contains(name)) {
				throw new IllegalArgumentException("Parameter '" + name + "' is declared but never used as {{" + name
						+ "}} in the request.");
			}
		}
		Map<String, Object> defaults = jsonObject(smss, DEFAULTS_KEY);
		for (String name : defaults.keySet()) {
			if (!names.contains(name)) {
				throw new IllegalArgumentException("A default is set for '" + name + "', which the request never uses.");
			}
		}
		Map<String, ParameterSpec> parameters = new LinkedHashMap<>();
		for (String name : names) {
			Map<String, Object> declaration = declared.getOrDefault(name, Map.of());
			String type = declaration.get("parameterType") instanceof String text && !text.isBlank()
					? text.trim().toLowerCase(Locale.ROOT)
					: "string";
			if (!TYPES.contains(type)) {
				throw new IllegalArgumentException("Parameter '" + name + "' has type '" + type + "'; use one of "
						+ new java.util.TreeSet<>(TYPES) + ".");
			}
			String description = declaration.get("parameterDescription") instanceof String text ? text.trim() : "";
			Object defaultValue = defaults.containsKey(name) ? coerce(name, type, defaults.get(name)) : null;
			parameters.put(name, new ParameterSpec(name, type, description, defaultValue == null, defaultValue));
		}

		HttpRequestTemplate template = new HttpRequestTemplate(method, path, List.copyOf(query), List.copyOf(headers),
				bodyType, body, List.copyOf(formRows), timeout, Collections.unmodifiableMap(parameters), false);
		template.validateBodyShape();
		return template;
	}

	/**
	 * Fills the template in for one call.
	 *
	 * @param arguments parameter values by name; text for number/boolean/array/object
	 *                  parameters is converted
	 * @throws IllegalArgumentException when a required parameter is missing, an
	 *                                  unknown one is given, or a value does not fit
	 */
	public RenderedRequest render(Map<String, Object> arguments) {
		Map<String, Object> given = arguments == null ? Map.of() : arguments;
		for (String name : given.keySet()) {
			if (!this.parameters.containsKey(name) && !this.legacy) {
				throw new IllegalArgumentException("Unknown parameter '" + name + "'. This call accepts: "
						+ (this.parameters.isEmpty() ? "no parameters" : String.join(", ", this.parameters.keySet()))
						+ ".");
			}
		}
		Map<String, Object> values = new LinkedHashMap<>();
		List<String> missing = new ArrayList<>();
		for (ParameterSpec spec : this.parameters.values()) {
			Object value = given.get(spec.name());
			boolean blank = value == null || (value instanceof String text && text.isBlank());
			if (blank) {
				if (spec.required()) {
					missing.add(spec.name());
					continue;
				}
				value = spec.defaultValue();
				if (value == null) {
					// An optional parameter with no default: leave it out of the request.
					continue;
				}
			}
			values.put(spec.name(), coerce(spec.name(), spec.type(), value));
		}
		if (!missing.isEmpty()) {
			throw new IllegalArgumentException("Must define required keys = " + missing);
		}

		String renderedPath = substitute(this.path, values, text -> encodeSegment(text), false);
		List<Map.Entry<String, String>> renderedQuery = new ArrayList<>();
		for (Row row : enabled(this.query)) {
			String filled = substituteRow(row.value(), values);
			if (filled != null) {
				renderedQuery.add(new AbstractMap.SimpleImmutableEntry<>(row.name(), filled));
			}
		}
		Map<String, String> renderedHeaders = new LinkedHashMap<>();
		for (Row row : enabled(this.headers)) {
			String filled = substituteRow(row.value(), values);
			if (filled == null) {
				continue;
			}
			if (filled.indexOf('\r') >= 0 || filled.indexOf('\n') >= 0) {
				throw new IllegalArgumentException("Header '" + row.name() + "' must not contain line breaks.");
			}
			renderedHeaders.put(row.name(), filled);
		}

		byte[] bytes = null;
		String contentType = null;
		switch (this.bodyType) {
		case JSON -> {
			String json = this.legacy ? GSON.toJson(values) : fillJson(this.body, values);
			bytes = json.getBytes(StandardCharsets.UTF_8);
			contentType = "application/json";
		}
		case FORM -> {
			StringBuilder form = new StringBuilder();
			for (Row row : enabled(this.formRows)) {
				String filled = substituteRow(row.value(), values);
				if (filled == null) {
					continue;
				}
				if (form.length() > 0) {
					form.append('&');
				}
				form.append(URLEncoder.encode(row.name(), StandardCharsets.UTF_8)).append('=')
						.append(URLEncoder.encode(filled, StandardCharsets.UTF_8));
			}
			bytes = form.toString().getBytes(StandardCharsets.UTF_8);
			contentType = "application/x-www-form-urlencoded";
		}
		case RAW -> {
			bytes = substitute(this.body, values, Function.identity(), true).getBytes(StandardCharsets.UTF_8);
			contentType = "text/plain";
		}
		case NONE -> {
			// no body
		}
		}
		if (contentType != null && renderedHeaders.keySet().stream().noneMatch(n -> n.equalsIgnoreCase("Content-Type"))) {
			renderedHeaders.put("Content-Type", contentType);
		}
		return new RenderedRequest(this.method, renderedPath, renderedQuery, renderedHeaders, bytes, this.timeoutSeconds);
	}

	/**
	 * Builds the template for an engine written before templates existed: its
	 * declared parameters go in the query (GET, HEAD) or the body (everything
	 * else), exactly as that engine always sent them.
	 *
	 * @param fixedQuery  values already on the engine's URL
	 * @param headers     the engine's HEADERS setting
	 * @param jsonBody    true for a JSON body, false for a form body
	 * @param declared    the engine's declared parameters
	 */
	public static HttpRequestTemplate fromLegacy(String method, String path, List<Row> fixedQuery,
			Map<String, String> headers, boolean jsonBody, List<ParameterSpec> declared) {
		String upper = method.toUpperCase(Locale.ROOT);
		if (!METHODS.contains(upper)) {
			throw new IllegalArgumentException(METHOD_KEY + " must be one of " + new java.util.TreeSet<>(METHODS) + ".");
		}
		Map<String, ParameterSpec> parameters = new LinkedHashMap<>();
		List<Row> parameterRows = new ArrayList<>();
		for (ParameterSpec spec : declared) {
			parameters.put(spec.name(), spec);
			if (PLACEHOLDER.matcher("{{" + spec.name() + "}}").matches()) {
				parameterRows.add(new Row(spec.name(), "{{" + spec.name() + "}}", true, spec.description()));
			}
		}
		boolean readOnly = upper.equals("GET") || upper.equals("HEAD");
		List<Row> query = new ArrayList<>(fixedQuery);
		if (readOnly) {
			query.addAll(parameterRows);
		}
		List<Row> headerRows = new ArrayList<>();
		headers.forEach((name, value) -> headerRows.add(new Row(name, value, true, "")));

		BodyType bodyType = readOnly ? BodyType.NONE : jsonBody ? BodyType.JSON : BodyType.FORM;
		String body = "";
		List<Row> formRows = new ArrayList<>();
		if (bodyType == BodyType.JSON) {
			StringBuilder text = new StringBuilder("{");
			for (Row row : parameterRows) {
				if (text.length() > 1) {
					text.append(", ");
				}
				text.append('"').append(row.name()).append("\": ").append(row.value());
			}
			body = text.append('}').toString();
		} else if (bodyType == BodyType.FORM) {
			formRows.addAll(parameterRows);
		}
		return new HttpRequestTemplate(upper, path, List.copyOf(query), List.copyOf(headerRows), bodyType, body,
				List.copyOf(formRows), DEFAULT_TIMEOUT_SECONDS, Collections.unmodifiableMap(parameters), true);
	}

	/** Maps the loose type names older engines used onto the supported ones. */
	public static String legacyType(String raw) {
		String type = raw == null ? "" : raw.trim().toLowerCase(Locale.ROOT);
		return switch (type) {
		case "integer", "int", "long" -> "integer";
		case "number", "double", "float", "decimal" -> "number";
		case "boolean", "bool" -> "boolean";
		case "array", "list" -> "array";
		case "object", "map", "json" -> "object";
		default -> "string";
		};
	}

	// ---- parsing helpers ---------------------------------------------------

	private void validateBodyShape() {
		// Fill every placeholder with a stand-in to prove the body is well formed.
		Map<String, Object> stand = new LinkedHashMap<>();
		this.parameters.keySet().forEach(name -> stand.put(name, "x"));
		if (this.bodyType == BodyType.JSON && !this.legacy) {
			fillJson(this.body, stand);
		}
	}

	private static void validatePath(String path) {
		if (!path.startsWith("/")) {
			throw new IllegalArgumentException(PATH_KEY + " must start with /.");
		}
		if (path.startsWith("//") || path.contains("://") || path.contains("?") || path.contains("#")
				|| path.chars().anyMatch(Character::isWhitespace)) {
			throw new IllegalArgumentException(PATH_KEY
					+ " must be a plain path; put query values in the query list and keep the host in the base URL.");
		}
	}

	private static void collect(String text, List<String> names) {
		Matcher matcher = PLACEHOLDER.matcher(text);
		while (matcher.find()) {
			String name = matcher.group(1);
			if (!names.contains(name)) {
				names.add(name);
			}
		}
	}

	private static void rejectBrokenPlaceholders(String key, String text) {
		if (PLACEHOLDER.matcher(text).replaceAll("").contains("{{")) {
			throw new IllegalArgumentException(key + " has a placeholder that is not written as {{name}}.");
		}
	}

	private static BodyType bodyType(Properties smss) {
		String raw = text(smss, BODY_TYPE_KEY, "none");
		try {
			return BodyType.valueOf(raw.toUpperCase(Locale.ROOT));
		} catch (IllegalArgumentException e) {
			throw new IllegalArgumentException(BODY_TYPE_KEY + " must be one of none, json, form, or raw.");
		}
	}

	private static String text(Properties smss, String key, String fallback) {
		String value = smss.getProperty(key);
		return value == null || value.isBlank() ? fallback : value.trim();
	}

	private static Map<String, Object> jsonObject(Properties smss, String key) {
		String json = smss.getProperty(key);
		if (json == null || json.isBlank()) {
			return new LinkedHashMap<>();
		}
		try {
			Map<String, Object> parsed = GSON.fromJson(json, new TypeToken<LinkedHashMap<String, Object>>() {
			}.getType());
			return parsed == null ? new LinkedHashMap<>() : parsed;
		} catch (RuntimeException e) {
			throw new IllegalArgumentException(key + " must be a JSON object.");
		}
	}

	/**
	 * Reads a table of rows: either a list of {@code {name, value, enabled,
	 * description}} objects, or the older plain object of names and values.
	 */
	public static List<Row> rows(String json, String key) {
		List<Row> result = new ArrayList<>();
		if (json == null || json.isBlank()) {
			return result;
		}
		String trimmed = json.trim();
		try {
			if (trimmed.startsWith("[")) {
				List<Map<String, Object>> list = GSON.fromJson(trimmed, new TypeToken<List<Map<String, Object>>>() {
				}.getType());
				if (list != null) {
					for (Map<String, Object> entry : list) {
						Object name = entry.get("name");
						if (!(name instanceof String text) || text.isBlank()) {
							continue;
						}
						Object value = entry.get("value");
						Object description = entry.get("description");
						result.add(new Row(text.trim(), value == null ? "" : String.valueOf(value),
								!Boolean.FALSE.equals(entry.get("enabled")),
								description instanceof String note ? note : ""));
					}
				}
			} else {
				Map<String, Object> parsed = GSON.fromJson(trimmed, new TypeToken<LinkedHashMap<String, Object>>() {
				}.getType());
				if (parsed != null) {
					parsed.forEach((name, value) -> {
						if (!name.isBlank()) {
							result.add(new Row(name.trim(), value == null ? "" : String.valueOf(value), true, ""));
						}
					});
				}
			}
		} catch (RuntimeException e) {
			throw new IllegalArgumentException(key + " must be a JSON list of rows or an object of names and values.");
		}
		return result;
	}

	private static List<Row> enabled(List<Row> rows) {
		return rows.stream().filter(Row::enabled).toList();
	}

	/** Like {@link #substitute} for a table value; null when it needs a parameter that was left out. */
	private static String substituteRow(String template, Map<String, Object> values) {
		Matcher matcher = PLACEHOLDER.matcher(template);
		while (matcher.find()) {
			if (!values.containsKey(matcher.group(1))) {
				return null;
			}
		}
		return substitute(template, values, Function.identity(), false);
	}

	private static Map<String, Map<String, Object>> declared(Properties smss) {
		Map<String, Map<String, Object>> result = new LinkedHashMap<>();
		String json = smss.getProperty(PARAMETERS_KEY);
		if (json == null || json.isBlank()) {
			return result;
		}
		List<Map<String, Object>> list;
		try {
			list = GSON.fromJson(json, new TypeToken<List<Map<String, Object>>>() {
			}.getType());
		} catch (RuntimeException e) {
			throw new IllegalArgumentException(PARAMETERS_KEY + " must be a JSON list of parameters.");
		}
		if (list != null) {
			for (Map<String, Object> entry : list) {
				Object name = entry.get("parameterName");
				if (name instanceof String text && !text.isBlank()) {
					result.put(text.trim(), entry);
				}
			}
		}
		return result;
	}

	// ---- substitution helpers ----------------------------------------------

	/** Converts a value to the type a parameter declares. */
	static Object coerce(String name, String type, Object value) {
		try {
			switch (type) {
			case "string":
				if (value instanceof Map<?, ?> || value instanceof List<?>) {
					throw new IllegalArgumentException();
				}
				return scalarText(value);
			case "integer": {
				if (value instanceof Number number) {
					if (number.doubleValue() != Math.rint(number.doubleValue())) {
						throw new IllegalArgumentException();
					}
					return number.longValue();
				}
				return Long.parseLong(String.valueOf(value).trim());
			}
			case "number": {
				if (value instanceof Number number) {
					return number;
				}
				BigDecimal parsed = new BigDecimal(String.valueOf(value).trim());
				return parsed.stripTrailingZeros().scale() <= 0 ? (Object) parsed.longValue() : (Object) parsed.doubleValue();
			}
			case "boolean": {
				if (value instanceof Boolean flag) {
					return flag;
				}
				String text = String.valueOf(value).trim().toLowerCase(Locale.ROOT);
				if (text.equals("true") || text.equals("false")) {
					return Boolean.parseBoolean(text);
				}
				throw new IllegalArgumentException();
			}
			case "array": {
				Object parsed = value instanceof String text ? GSON.fromJson(text, Object.class) : value;
				if (parsed instanceof List<?>) {
					return parsed;
				}
				throw new IllegalArgumentException();
			}
			default: {
				Object parsed = value instanceof String text ? GSON.fromJson(text, Object.class) : value;
				if (parsed instanceof Map<?, ?>) {
					return parsed;
				}
				throw new IllegalArgumentException();
			}
			}
		} catch (RuntimeException e) {
			throw new IllegalArgumentException("Parameter '" + name + "' must be a " + type + ".");
		}
	}

	private static String scalarText(Object value) {
		if (value instanceof Double number) {
			return BigDecimal.valueOf(number).stripTrailingZeros().toPlainString();
		}
		return String.valueOf(value);
	}

	private static String structuredText(String name, Object value, boolean allowStructured) {
		if (value instanceof Map<?, ?> || value instanceof List<?>) {
			if (!allowStructured) {
				throw new IllegalArgumentException("Parameter '" + name + "' is a list or object and cannot be used here.");
			}
			return GSON.toJson(value);
		}
		return scalarText(value);
	}

	/**
	 * An optional parameter with no value and no default is left out of a query,
	 * header or form row, but the other places have no row to drop, and sending
	 * the text "null" there would call the wrong address.
	 */
	static void requireValue(String name, Map<String, Object> values) {
		if (values.get(name) == null) {
			classLogger.warn("Parameter '{}' has no value and no default, but this part of the request needs one", name);
			throw new IllegalArgumentException("Parameter '" + name + "' has no value. Give it a value or a default.");
		}
	}

	private static String substitute(String template, Map<String, Object> values, Function<String, String> encoder,
			boolean allowStructured) {
		Matcher matcher = PLACEHOLDER.matcher(template);
		StringBuilder out = new StringBuilder();
		while (matcher.find()) {
			String name = matcher.group(1);
			requireValue(name, values);
			matcher.appendReplacement(out,
					Matcher.quoteReplacement(encoder.apply(structuredText(name, values.get(name), allowStructured))));
		}
		matcher.appendTail(out);
		return out.toString();
	}

	/** Path values keep every reserved character out of the path structure. */
	static String encodeSegment(String text) {
		return URLEncoder.encode(text, StandardCharsets.UTF_8).replace("+", "%20").replace("*", "%2A")
				.replace("%7E", "~");
	}

	/**
	 * Fills a JSON body. A placeholder inside quotes inserts escaped text; a bare
	 * one inserts a typed JSON value. The result must be valid JSON.
	 */
	static String fillJson(String template, Map<String, Object> values) {
		StringBuilder out = new StringBuilder();
		boolean inString = false;
		boolean escaped = false;
		int index = 0;
		while (index < template.length()) {
			char current = template.charAt(index);
			if (template.startsWith("{{", index)) {
				Matcher matcher = PLACEHOLDER.matcher(template);
				matcher.region(index, template.length());
				if (matcher.lookingAt()) {
					String name = matcher.group(1);
					Object value = values.get(name);
					if (inString) {
						requireValue(name, values);
						String quoted = GSON.toJson(structuredText(name, value, true));
						out.append(quoted, 1, quoted.length() - 1);
					} else {
						out.append(GSON.toJson(value));
					}
					index = matcher.end();
					continue;
				}
			}
			out.append(current);
			if (inString) {
				if (escaped) {
					escaped = false;
				} else if (current == '\\') {
					escaped = true;
				} else if (current == '"') {
					inString = false;
				}
			} else if (current == '"') {
				inString = true;
			}
			index++;
		}
		String filled = out.toString();
		try {
			JsonParser.parseString(filled);
		} catch (RuntimeException e) {
			throw new IllegalArgumentException(BODY_KEY + " is not valid JSON once the parameters are filled in.");
		}
		return filled;
	}
}
