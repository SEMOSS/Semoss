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

/** A failure of {@code ScreenshotApp} that the model can read and act on. */
public final class AppScreenshotException extends Exception {

	private static final long serialVersionUID = 1L;

	/** Why the call failed. The name is the code the model reads. */
	public enum Code {
		DISABLED, NO_PROJECT, NOT_PUBLISHED, AUTH_REQUIRED, TIMEOUT, BUSY, UNAVAILABLE, LIMIT_REACHED, BAD_ARGUMENT,
		CAPTURE_FAILED, PREVIEW_FAILED
	}

	private final Code code;

	public AppScreenshotException(Code code, String message) {
		super(message);
		this.code = code;
	}

	public AppScreenshotException(Code code, String message, Throwable cause) {
		super(message, cause);
		this.code = code;
	}

	public Code getCode() {
		return code;
	}

	/** The text the tool returns: it starts with Error: so the harness marks the call failed. */
	public String toToolText() {
		return "Error: ScreenshotApp " + code.name() + ": " + getMessage();
	}
}
