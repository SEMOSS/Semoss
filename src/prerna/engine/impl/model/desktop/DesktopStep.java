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
package prerna.engine.impl.model.desktop;

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;
import java.util.function.Predicate;

/**
 * One model call that waits for the person's own computer to answer it. The
 * thread that makes the call waits in {@link #awaitAnswer}, and a client takes
 * the step, has the program answer and gives the answer.
 */
final class DesktopStep {

	private final String stepId = UUID.randomUUID().toString();
	private final DesktopSession session;
	private final String jobId;
	private final DesktopStepRequest request;
	private final long createdAtNanos;
	// Filled once, by a client, with the answer or a failure. The thread that makes
	// the call waits for it
	private final CompletableFuture<DesktopStepAnswer> answer = new CompletableFuture<>();
	/** The client answering the step, or null while none is; guarded by this */
	private String takenBy;
	/** Takes the answer while it is written, or null when nobody reads it */
	private Consumer<String> onText;
	/** How many characters of the answer the client has sent; guarded by this */
	private int textLength;

	/**
	 * @param session        the session the call was started from
	 * @param jobId          the pixel job or agent run that makes the call, or null
	 * @param request        what the program is asked
	 * @param onText         takes the text of the answer part by part while the
	 *                       program writes it, or null when nobody reads it
	 * @param createdAtNanos when the call was made, on the registry's clock
	 */
	DesktopStep(DesktopSession session, String jobId, DesktopStepRequest request, Consumer<String> onText,
			long createdAtNanos) {
		this.session = session;
		this.jobId = jobId;
		this.request = request;
		this.onText = onText;
		this.createdAtNanos = createdAtNanos;
	}

	/**
	 * Gives the step to a client, unless another open client has it.
	 *
	 * @param clientId the client that asks for it
	 * @param isOpen   whether a client, by its id, is still open
	 * @return whether the client has the step now
	 */
	synchronized boolean take(String clientId, Predicate<String> isOpen) {
		// Another open client has it. The client that has it can ask again, as it does
		// when the first response was lost
		if (!isWaiting(isOpen) && !isTakenBy(clientId)) {
			return false;
		}
		this.takenBy = clientId;
		if (this.textLength > 0) {
			// The program starts over, and the text it wrote before was passed on
			this.onText = null;
		}
		return true;
	}

	/**
	 * Whether the step waits for a client to take it.
	 *
	 * @param isOpen whether a client, by its id, is still open
	 * @return whether no open client has the step
	 */
	synchronized boolean isWaiting(Predicate<String> isOpen) {
		// A step whose client was closed waits again, so that another one can answer it
		return this.takenBy == null || !isOpen.test(this.takenBy);
	}

	/**
	 * Whether a client has the step.
	 *
	 * @param clientId the client
	 * @return whether that client took the step and still has it
	 */
	synchronized boolean isTakenBy(String clientId) {
		return clientId.equals(this.takenBy);
	}

	/**
	 * Whether the answer is read while the program writes it.
	 *
	 * @return whether the client should send the text as it comes
	 */
	synchronized boolean streams() {
		return this.onText != null;
	}

	/**
	 * Takes the text the program wrote since the client last sent some. Text that
	 * was sent before, as after a request whose response was lost, is passed over.
	 *
	 * @param from how many characters of the answer come before this text
	 * @param text the text
	 * @throws IllegalArgumentException when text before this one is missing
	 */
	synchronized void addText(int from, String text) {
		// How much of this part was taken before
		int known = this.textLength - from;
		// A gap would lose words in the middle of the answer
		if (from < 0 || known < 0) {
			throw new IllegalArgumentException("The text before this part of the answer is missing");
		}
		// Only what is new is passed on
		if (known < text.length()) {
			this.textLength = from + text.length();
			if (this.onText != null) {
				this.onText.accept(text.substring(known));
			}
		}
	}

	/**
	 * Gives the waiting call its answer.
	 *
	 * @param given the program's answer
	 * @return whether the call was still waiting for one
	 */
	boolean answer(DesktopStepAnswer given) {
		// The first answer or failure counts, and any that comes later changes nothing
		return this.answer.complete(given);
	}

	/**
	 * Ends the waiting call with an error.
	 *
	 * @param message what went wrong, for the person
	 * @return whether the call was still waiting
	 */
	boolean fail(String message) {
		// Thrown in awaitAnswer, on the thread that makes the call
		return this.answer.completeExceptionally(new IllegalStateException(message));
	}

	/**
	 * Waits for the answer.
	 *
	 * @param longest how long to wait
	 * @return the answer
	 * @throws TimeoutException      when there is none in that time
	 * @throws InterruptedException  when the call is stopped
	 * @throws IllegalStateException when the step failed, with the reason
	 */
	DesktopStepAnswer awaitAnswer(Duration longest) throws TimeoutException, InterruptedException {
		try {
			return this.answer.get(longest.toMillis(), TimeUnit.MILLISECONDS);
		} catch (ExecutionException e) {
			// The future wraps the failure, and the message inside is the
			// one for the person
			throw new IllegalStateException(e.getCause().getMessage(), e.getCause());
		}
	}

	String getStepId() {
		return this.stepId;
	}

	DesktopSession getSession() {
		return this.session;
	}

	String getJobId() {
		return this.jobId;
	}

	DesktopStepRequest getRequest() {
		return this.request;
	}

	long getCreatedAtNanos() {
		return this.createdAtNanos;
	}
}
