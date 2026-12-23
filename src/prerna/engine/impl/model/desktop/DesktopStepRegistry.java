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

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;
import java.util.function.Predicate;

import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Ticker;

import prerna.util.Utility;
import prerna.util.ValueUtils;

/**
 * The model calls of this server that wait for a person's own computer to
 * answer them. Each call is a step:
 * <ol>
 * <li>the engine's thread adds the step and waits in
 * {@link #waitForAnswer};</li>
 * <li>a client of the same signed in session sees it in {@link #poll} and takes
 * it with {@link #start}, which gives the client the prompt and the files;</li>
 * <li>the client has the program answer, and sends its text with
 * {@link #progress} while it writes;</li>
 * <li>the client sends {@link #answer} or {@link #fail}, which lets the thread
 * go on.</li>
 * </ol>
 * <p>
 * Polling also shows that a client is open. A step fails with a message for the
 * person when no client of its session polls, and a step taken by a client that
 * was closed is offered to the others again. Steps are held in memory, on the
 * server that runs the work and holds its session.
 * </p>
 */
public final class DesktopStepRegistry {

	private static final Logger classLogger = LogManager.getLogger(DesktopStepRegistry.class);

	/** How long a new step waits for the first client to poll */
	static final Duration FIRST_POLL_WAIT = Duration.ofSeconds(20);
	/**
	 * How long a client counts as open after it polled. Longer than the minute some
	 * browsers hold the timers of a hidden page for
	 */
	static final Duration OPEN_AFTER_POLL = Duration.ofSeconds(90);
	/** The longest one step may take, the program's own work included */
	static final Duration LONGEST_STEP = Duration.ofMinutes(15);
	private static final Duration CHECK_INTERVAL = Duration.ofSeconds(1);
	private static final long MAX_CLIENTS = 100_000;
	private static final DesktopStepRegistry INSTANCE = new DesktopStepRegistry(Ticker.systemTicker(), CHECK_INTERVAL);

	private final Ticker clock;
	private final Duration checkInterval;
	private final Map<String, DesktopStep> steps = new ConcurrentHashMap<>();
	/** The clients that polled in the last {@link #OPEN_AFTER_POLL} */
	private final Cache<DesktopClient, Boolean> openClients;

	/**
	 * @param clock         tells the time
	 * @param checkInterval how often a waiting call checks that a client is still
	 *                      open
	 */
	DesktopStepRegistry(Ticker clock, Duration checkInterval) {
		this.clock = clock;
		this.checkInterval = checkInterval;
		// A client leaves the list by itself once it stops calling, so nothing has to
		// tell the server that a computer was closed
		this.openClients = Caffeine.newBuilder().ticker(clock).maximumSize(MAX_CLIENTS)
				.expireAfterWrite(OPEN_AFTER_POLL).build();
	}

	/**
	 * Returns the registry of this server.
	 *
	 * @return the registry
	 */
	public static DesktopStepRegistry get() {
		return INSTANCE;
	}

	/**
	 * Offers a step to the clients of a session and waits for its answer.
	 *
	 * @param session the session the call was started from
	 * @param jobId   the pixel job or agent run that makes the call, or null
	 * @param request what the program is asked
	 * @param onText  takes the text of the answer part by part while the program
	 *                writes it, on the thread of a client's request, or null when
	 *                nobody reads it
	 * @return the program's answer
	 * @throws InterruptedException  when the call is stopped while it waits
	 * @throws IllegalStateException when no client answers, or the program failed,
	 *                               with a message for the person
	 */
	public DesktopStepAnswer waitForAnswer(DesktopSession session, String jobId, DesktopStepRequest request,
			Consumer<String> onText) throws InterruptedException {
		DesktopStep step = new DesktopStep(session, jobId, request, onText, this.clock.read());
		// From here on the next poll of the session finds the step. Nothing is sent
		// to a client: a server cannot reach a person's computer, so the computer
		// asks for its work
		this.steps.put(step.getStepId(), step);
		try {
			while (true) {
				try {
					// The thread sleeps here until a client answers or fails the step, the call is
					// stopped, or the next check is due
					return step.awaitAnswer(this.checkInterval);
				} catch (TimeoutException e) {
					// An answer that arrives during this check counts: failing the step then does
					// nothing, and the next turn of the loop returns the answer
					String problem = findProblem(step);
					if (problem != null) {
						step.fail(problem);
					}
				}
			}
		} finally {
			// Answered, failed or stopped, the step is offered to nobody any more
			this.steps.remove(step.getStepId());
		}
	}

	/**
	 * Works out why a step should not wait any longer.
	 *
	 * @param step a step without an answer
	 * @return the message for the person, or null while it can still be answered
	 */
	private String findProblem(DesktopStep step) {
		Duration age = Duration.ofNanos(this.clock.read() - step.getCreatedAtNanos());
		String program = step.getRequest().program().getLabel();
		// A client may still be open, but its program is taking too long
		if (age.compareTo(LONGEST_STEP) > 0) {
			return StringUtils.capitalize(program) + " on your computer did not answer within "
					+ LONGEST_STEP.toMinutes() + " minutes";
		}
		// The first client has some time to start. After that, a session with no open
		// client has nobody to answer the step
		if (age.compareTo(FIRST_POLL_WAIT) > 0 && !hasOpenClient(step.getSession())) {
			return "This model answers through " + program
					+ " on your own computer, and no SEMOSS client is running there for this sign in. Start the client"
					+ " and keep it running until the answer arrives";
		}
		return null;
	}

	/**
	 * Tells a client which steps of its session wait to be answered, and keeps the
	 * client counted as open.
	 *
	 * @param client the client
	 * @return {@code waiting}, the steps no open client has, oldest first, each
	 *         with its {@code stepId}, {@code jobId}, {@code program},
	 *         {@code model} and number of {@code attachments}; and {@code active},
	 *         the ids of the steps this client has. A step that left {@code active}
	 *         without an answer was stopped, and its program can be stopped too
	 */
	public Map<String, Object> poll(DesktopClient client) {
		// Each poll is also the sign that the client is still there
		markOpen(client);
		List<Map<String, Object>> waiting = new ArrayList<>();
		List<String> active = new ArrayList<>();
		// This is where a step finds its computer: a client is shown only the steps of
		// its own session, oldest first
		this.steps.values().stream().filter(step -> step.getSession().equals(client.session()))
				.sorted((a, b) -> Long.compare(a.getCreatedAtNanos(), b.getCreatedAtNanos())).forEach(step -> {
					if (step.isTakenBy(client.clientId())) {
						// This client took the step and is working on it
						active.add(step.getStepId());
					} else if (step.isWaiting(isOpenIn(client.session()))) {
						// Nobody has the step, or the client that took it was closed
						waiting.add(summarize(step));
					}
				});
		Map<String, Object> result = new LinkedHashMap<>();
		result.put("waiting", waiting);
		result.put("active", active);
		return result;
	}

	/**
	 * Gives a step to a client, with everything the program needs to answer it.
	 *
	 * @param client the client that answers it
	 * @param stepId the step
	 * @return the step as {@link #poll} gives it, with {@code stream}, which says
	 *         whether to send the answer with {@link #progress}, and what the
	 *         program is asked, as {@link IDesktopRunner#describeForClient} of its
	 *         runner writes it
	 * @throws IllegalArgumentException when the step is not waiting in the client's
	 *                                  session, or another open client has it
	 * @throws IllegalStateException    when an attached file cannot be read, which
	 *                                  fails the step
	 */
	public Map<String, Object> start(DesktopClient client, String stepId) {
		markOpen(client);
		DesktopStep step = findStep(client, stepId);
		// Clients of one session can all see the step, and the first to ask
		// for it gets it
		if (!step.take(client.clientId(), isOpenIn(client.session()))) {
			throw new IllegalArgumentException("Another client is answering this step");
		}
		DesktopStepRequest request = step.getRequest();
		Map<String, Object> result = summarize(step);
		result.put("stream", step.streams());
		try {
			// What the program is asked, in the form this program takes. Attached files are
			// read now, so a step that waits does not hold them
			result.putAll(request.program().newRunner().describeForClient(request));
		} catch (IOException e) {
			// No client can answer without the file, so the call ends with the reason
			step.fail(e.getMessage());
			throw new IllegalStateException(e.getMessage(), e);
		}
		return result;
	}

	/**
	 * Takes the part of the answer the program wrote since the client last sent
	 * some. The parts in order are the text of the {@link #answer}, which is sent
	 * whole when the program is done.
	 *
	 * @param client the client that has the step
	 * @param stepId the step
	 * @param from   how many characters of the answer come before this part, so a
	 *               part that is sent twice counts once
	 * @param text   the part
	 * @throws IllegalArgumentException when the client does not have the step, it
	 *                                  no longer waits, or an earlier part is
	 *                                  missing
	 */
	public void progress(DesktopClient client, String stepId, int from, String text) {
		findTakenStep(client, stepId).addText(from, text);
	}

	/**
	 * Gives a step the program's answer.
	 *
	 * @param client the client that has the step
	 * @param stepId the step
	 * @param answer the program's answer
	 * @throws IllegalArgumentException when the client does not have the step, or
	 *                                  it no longer waits
	 */
	public void answer(DesktopClient client, String stepId, DesktopStepAnswer answer) {
		// False when the call ended in the meantime, such as when it was stopped
		if (!findTakenStep(client, stepId).answer(answer)) {
			throw noLongerWaiting();
		}
	}

	/**
	 * Ends a step the program could not answer, such as when it is not signed in.
	 *
	 * @param client  the client that has the step
	 * @param stepId  the step
	 * @param message what went wrong, which the person sees
	 * @throws IllegalArgumentException when the client does not have the step, or
	 *                                  it no longer waits
	 */
	public void fail(DesktopClient client, String stepId, String message) {
		DesktopStep step = findTakenStep(client, stepId);
		// Names the program in front of the client's message, and cuts a long one short
		String failure = step.getRequest().program().describeFailure(message);
		classLogger.warn("A step of job {} failed: {}", step.getJobId(), Utility.cleanLogString(failure));
		if (!step.fail(failure)) {
			throw noLongerWaiting();
		}
	}

	/** The fields {@link #poll} and {@link #start} both give for a step */
	private static Map<String, Object> summarize(DesktopStep step) {
		DesktopStepRequest request = step.getRequest();
		// The prompt and the files are left out, as a poll comes every second or two
		Map<String, Object> summary = new LinkedHashMap<>();
		summary.put("stepId", step.getStepId());
		summary.put("jobId", step.getJobId());
		summary.put("program", request.program().getProgramName());
		summary.put("model", request.model());
		summary.put("attachments", request.attachments().size());
		return summary;
	}

	/**
	 * Finds a step of a client's session. A step of any other session reads as one
	 * that is not waiting.
	 */
	private DesktopStep findStep(DesktopClient client, String stepId) {
		DesktopStep step = this.steps.get(ValueUtils.requireNonBlank(stepId, "The stepId is required"));
		// A step that ended and a step of another session get the same answer, so
		// nobody can find out that another person's step exists
		if (step == null || !step.getSession().equals(client.session())) {
			throw noLongerWaiting();
		}
		return step;
	}

	/** Finds a step the client has, and keeps the client counted as open */
	private DesktopStep findTakenStep(DesktopClient client, String stepId) {
		markOpen(client);
		DesktopStep step = findStep(client, stepId);
		// A client that was quiet for too long can lose its step to another one
		if (!step.isTakenBy(client.clientId())) {
			throw new IllegalArgumentException("This client did not start the step, or another client took it over");
		}
		return step;
	}

	private void markOpen(DesktopClient client) {
		this.openClients.put(client, Boolean.TRUE);
	}

	/** Tells, by a client's id, whether that client of the session is open */
	private Predicate<String> isOpenIn(DesktopSession session) {
		return clientId -> this.openClients.getIfPresent(new DesktopClient(session, clientId)) != null;
	}

	private boolean hasOpenClient(DesktopSession session) {
		return this.openClients.asMap().keySet().stream().anyMatch(client -> client.session().equals(session));
	}

	private static IllegalArgumentException noLongerWaiting() {
		return new IllegalArgumentException("This step is not waiting for an answer");
	}
}
