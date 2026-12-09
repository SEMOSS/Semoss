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
package prerna.util.runai;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

/**
 * An NVIDIA Run:ai REST API call that returned an error status or could not
 * reach the control plane. {@link #getCode()} is the HTTP status (or 0 when the
 * server could not be reached), and {@link #getDetails()} carries the optional
 * {@code details} field from Run:ai's {@code Error} response schema.
 */
public class RunaiApiException extends RuntimeException {

	private static final long serialVersionUID = 1L;
	private static final int MAX_RAW_MESSAGE = 500;

	private final int code;
	private final String details;

	public RunaiApiException(int code, String message, String details) {
		super(message);
		this.code = code;
		this.details = details;
	}

	public RunaiApiException(String message, Throwable cause) {
		super(message, cause);
		this.code = 0;
		this.details = null;
	}

	/**
	 * Parse Run:ai's standard {@code Error} / OAuth2 error JSON payloads, falling
	 * back to a truncated raw body when the reply is not JSON.
	 */
	static RunaiApiException fromResponse(int code, String body) {
		String message = null;
		String details = null;
		if (body != null && !body.isBlank()) {
			try {
				JsonElement parsed = JsonParser.parseString(body);
				if (parsed.isJsonObject()) {
					JsonObject obj = parsed.getAsJsonObject();
					message = RunaiJson.str(obj, "message");
					details = RunaiJson.str(obj, "details");
					// OAuth2 /api/v2/token errors may use error / error_description
					if (message == null) {
						String oauthDesc = RunaiJson.str(obj, "error_description");
						String oauthErr = RunaiJson.str(obj, "error");
						if (oauthDesc != null && oauthErr != null) {
							message = oauthErr + ": " + oauthDesc;
						} else if (oauthDesc != null) {
							message = oauthDesc;
						} else if (oauthErr != null) {
							message = oauthErr;
						}
					}
				}
			} catch (RuntimeException e) {
				// non-JSON response: fall through to raw text
			}
			if (message == null) {
				String raw = body.strip();
				message = raw.length() > MAX_RAW_MESSAGE ? raw.substring(0, MAX_RAW_MESSAGE) + "..." : raw;
			}
		}
		if (message == null || message.isBlank()) {
			message = "HTTP " + code;
		}
		if (details != null && !details.isBlank() && !message.contains(details)) {
			return new RunaiApiException(code, message + " (" + details + ")", details);
		}
		return new RunaiApiException(code, message, details);
	}

	/** @return the HTTP status code, or 0 when the control plane could not be reached */
	public int getCode() {
		return this.code;
	}

	/** @return optional error details reported by Run:ai, or null */
	public String getDetails() {
		return this.details;
	}

	public boolean isNotFound() {
		return this.code == 404;
	}

	public boolean isUnauthorized() {
		return this.code == 401 || this.code == 403;
	}

	public boolean isConflict() {
		return this.code == 409;
	}

	public boolean isUnreachable() {
		return this.code == 0;
	}

	public boolean isTransient() {
		return this.code == 502 || this.code == 503 || this.code == 504;
	}
}
