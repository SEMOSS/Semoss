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

/**
 * A call to an external agent that did not work, with a message a person can
 * act on. An error the agent answered with carries its JSON-RPC code.
 */
public final class A2AException extends RuntimeException {

	private static final long serialVersionUID = 1L;

	/** The code of an error that is not a JSON-RPC one. */
	private static final int NO_CODE = 0;

	/** The agent does not know the task, or it is gone. */
	private static final int TASK_NOT_FOUND = -32001;
	/** The agent does not do this, such as a message to a task that ended. */
	private static final int UNSUPPORTED_OPERATION = -32004;
	/** The agent refused the values sent. */
	private static final int INVALID_PARAMS = -32602;

	/** The JSON-RPC error code, or {@link #NO_CODE}. */
	private final int code;

	/** An error that did not come from the agent as a JSON-RPC error. */
	public A2AException(String message) {
		this(message, NO_CODE, null);
	}

	/** An error with what caused it. */
	public A2AException(String message, Throwable cause) {
		this(message, NO_CODE, cause);
	}

	/** An error the agent answered with. */
	A2AException(String message, int code, Throwable cause) {
		super(message, cause);
		this.code = code;
	}

	/**
	 * Whether the agent refused a message for the conversation or the task it
	 * names, before doing any work, so the message can be sent again without them.
	 */
	boolean refusesTheConversation() {
		return code == TASK_NOT_FOUND || code == UNSUPPORTED_OPERATION || code == INVALID_PARAMS;
	}
}
