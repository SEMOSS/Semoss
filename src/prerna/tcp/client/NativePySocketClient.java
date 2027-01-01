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
package prerna.tcp.client;

import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.IOException;
import java.net.SocketException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.ThreadContext;

import com.google.gson.JsonElement;
import com.google.gson.JsonParser;

import jakarta.ws.rs.core.StreamingOutput;
import prerna.auth.User;
import prerna.logging.SemossLogUtils;
import prerna.om.Insight;
import prerna.om.InsightStore;
import prerna.om.ThreadStore;
import prerna.sablecc2.PixelRunner;
import prerna.sablecc2.PixelStreamUtility;
import prerna.sablecc2.comm.PixelJobManager;
import prerna.sablecc2.comm.PixelJobRunner;
import prerna.sablecc2.comm.PixelJobStatus;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.tcp.PayloadStruct;
import prerna.tcp.client.workers.NativePyEngineWorker;
import prerna.util.Constants;
import prerna.util.SafeClassNameValidator;
import prerna.util.Utility;

public class NativePySocketClient extends SocketClient implements Runnable, Closeable {

	/** The logger for this class. */
	private static final Logger classLogger = LogManager.getLogger(NativePySocketClient.class);
	/** The logger for Python's log messages and what its scripts print. */
	private static final Logger pyLogger = LogManager.getLogger(Constants.PY_LOGGER_NAME);

	// Connection polling: try frequently at first so a fast machine connects almost
	// immediately, easing off with a capped backoff, and keep trying until a
	// generous deadline so a slow / loaded machine still succeeds.
	/** The first wait between connection attempts, in milliseconds. */
	private static final int CONNECT_INITIAL_INTERVAL_MS = 100;
	/** The longest wait between connection attempts, in milliseconds. */
	private static final int CONNECT_MAX_INTERVAL_MS = 500;
	/** How long to keep trying to connect, in milliseconds. */
	private static final long CONNECT_TIMEOUT_MS = 30_000L;
	// how a matplotlib figure rendered inline by smss_inline_display.py arrives on
	// the stdout stream
	/** The start of printed output that is an inline image as a data URI. */
	private static final String INLINE_IMAGE_PREFIX = "<img src='data:image/";

	/**
	 * Set while this client is asking the worker for its change set, so the reply
	 * to that query does not trigger another fetch-back.
	 */
	private static final ThreadLocal<Boolean> IN_CHANGE_QUERY = ThreadLocal.withInitial(() -> Boolean.FALSE);

	public NativePySocketClient() {
		this.startMdc = new HashMap<>();
	}

	public NativePySocketClient(Map<String, String> startMdc) {
		if (startMdc == null) {
			startMdc = new HashMap<>();
		}
		this.startMdc = startMdc;
	}

	/**
	 * Connects to the Python process, then reads each payload it sends until the
	 * connection ends. A reply wakes the request waiting on its epoc; printed and
	 * streamed output go to that request's job; pixel and engine calls from Python
	 * are run and answered.
	 */
	@Override
	public void run() {
		// The logging context the client was made with stays on this thread
		try (var startCtx = org.apache.logging.log4j.CloseableThreadContext.putAll(startMdc)) {

			// if we aren't already running in some span context, add one to correlate
			// events on this thread
			if (!ThreadContext.containsKey(SemossLogUtils.SPAN_ID)) {
				startCtx.put(SemossLogUtils.SPAN_ID,
						this.cpw == null ? "UNK_" + Utility.getRandomString(5) : cpw.getPrefix());
			}

			// there is 2 portions to the run, one is before connect and one is after. The
			// reason this is done is to avoid an extra handler for information

			if (!connected && !killAll) {
				// Poll at a short interval so a fast machine connects almost immediately,
				// then ease off with a capped backoff, and keep trying until a generous
				// deadline so a slow / loaded machine still succeeds. SLEEP_TIME (if set)
				// overrides the initial interval for backwards compatibility.
				int intervalMs = CONNECT_INITIAL_INTERVAL_MS;
				if (Utility.getDIHelperProperty("SLEEP_TIME") != null) {
					try {
						intervalMs = Integer.parseInt(Utility.getDIHelperProperty("SLEEP_TIME"));
					} catch (NumberFormatException e) {
						classLogger.error("Invalid SLEEP_TIME property value: {}",
								Utility.getDIHelperProperty("SLEEP_TIME"), e);
					}
				}
				int curIntervalMs = intervalMs;
				long deadline = System.currentTimeMillis() + CONNECT_TIMEOUT_MS;

				classLogger.info("Connecting to python server: polling every {}ms (cap {}ms) for up to {}ms",
						intervalMs, CONNECT_MAX_INTERVAL_MS, CONNECT_TIMEOUT_MS);
				int attempt = 0;
				while (!connected && !killAll && System.currentTimeMillis() < deadline) {
					attempt++;
					try {
						// Once connected, the client is ready, and callers waiting in
						// awaitReadyOrKill are woken
						openConnection();
						classLogger.info("CLIENT Connection complete after {} attempt(s) !!!!!!!", attempt);
						connected = true;
						ready = true;
						killAll = false;
						signalReadinessChanged();
					} catch (Exception ex) {
						// fail fast if the process already died - no point waiting out the
						// deadline, and it lets the caller surface the real startup error
						Process proc = (this.cpw != null) ? this.cpw.getProcess() : null;
						if (proc != null && !proc.isAlive()) {
							classLogger.error("Python process exited before accepting a connection (attempt {})",
									attempt);
							break;
						}
						try {
							Thread.sleep(curIntervalMs);
						} catch (InterruptedException ex2) {
							Thread.currentThread().interrupt();
							break;
						}
						// gentle capped backoff: stay responsive but ease off if it drags
						curIntervalMs = Math.min(curIntervalMs * 2, CONNECT_MAX_INTERVAL_MS);
					}
				}

				// No connection: the client is closed, and the error ends this thread
				if (!connected) {
					classLogger.error("CLIENT Connection Failed after {} attempt(s) !!!!!!!", attempt);
					ready = false;
					killAll = true;
					signalReadinessChanged();
					close();
					throw new IllegalArgumentException("Failed to connect to your isolated analytics engine");
				}
			}

			// this is the read portion
			if (connected) {
				// One frame per pass, until the client is closed or the connection ends
				SOCKET_LISTENER: while (!killAll) {
					classLogger.debug("Starting new read iteration in run() loop");
					try {
						String threadName = Thread.currentThread().getName();
						long threadId = Thread.currentThread().threadId();
						classLogger.debug("Socket read thread [{}:{}] attempting to read next message", threadName,
								threadId);

						// Each frame from Python is a 4-byte big-endian length, then that many
						// bytes of JSON
						byte[] length = new byte[4];
						classLogger.debug("Socket read thread [{}:{}] blocking on read()", threadName, threadId);

						// required read to populate the length buffer before wrapping
						@SuppressWarnings("unused") // bytesRead is necessary for proper socket reading
						int bytesRead = is.read(length);

						int size = ByteBuffer.wrap(length).getInt();
						classLogger.debug("Socket read thread [{}:{}] completed read of size header: {} bytes",
								threadName, threadId, size);
						// System.err.println("Incoming data is of size " + size);

						if (size > 0) {
							byte[] msg = new byte[size];
							int size_read = 0;
							classLogger.debug("Starting to read message of size {}", size);
							// The body can arrive over several reads, so read until all of it is in
							while (size_read < size) {
								int to_read = size - size_read;
								byte[] newMsg = new byte[to_read];
								int cur_size = is.read(newMsg);
								classLogger.debug("Read chunk of {} bytes, total so far: {}/{}", cur_size,
										size_read + cur_size, size);
								System.arraycopy(newMsg, 0, msg, size_read, cur_size);
								size_read = size_read + cur_size;
								// System.out.println("incoming size " + size + " read size.. " + size_read);
							}

							// The body is a PayloadStruct as JSON
							String message = new String(msg);
							classLogger.debug("Raw message from Python: {}", message);
							// System.err.print(message);
							PayloadStruct ps = GSON.fromJson(message, PayloadStruct.class);
							classLogger.debug("Parsed message - epoc: {}, operation: {}, response: {}, interim: {}",
									ps.epoc, ps.operation, ps.response, ps.interim);

							// The request waiting on this epoc, if any. Printed and streamed output go
							// to its job, so that output is dropped once no request waits on the epoc
							PayloadStruct lock = requestMap.get(ps.epoc);
							classLogger.debug("Incoming payload {}", ps);
							classLogger.debug("Found lock for epoc {}: {}", ps.epoc, lock != null);

							// cancelled operations
							// Python's reply for an execution it stopped is only logged: a cancel
							// releases the waiter here before it asks Python to stop
							if (ps.operation == PayloadStruct.OPERATION.CANCELLED) {
								classLogger.debug("User cancelled request for epoc: {}", ps.epoc);
							}
							// std out
							else if (ps.operation == PayloadStruct.OPERATION.STDOUT && ps.payload != null
									&& !ps.response) {
								// What the script prints while it runs goes to the waiting request's job
								String logMessage = (String) ps.payload[0];
								if (lock != null) {
									exposeLog(logMessage, lock.jobId);
								}
							}
							// explicit log output goes to py logger
							else if (ps.operation == PayloadStruct.OPERATION.LOG && ps.payload != null
									&& !ps.response) {
								String logMessage = (String) ps.payload[0];
								pyLogger.info(logMessage);
							}

							// A chunk the script sends through smss_stream. addStreamOut passes an
							// agent run's chunks, keyed by its run id, to the run's live stream
							else if (ps.operation == PayloadStruct.OPERATION.STRUCTURED_STREAM) {
								if (ps.payload != null && ps.payload[0] != null) {
									classLogger.debug("Structed stream: {}", ps.payload[0]);
									if (lock != null && lock.jobId != null) {
										PixelJobManager.getManager().addStreamOut(lock.jobId, (Map) ps.payload[0]);
									}
								}
							}
							// need some way to say this is the output from the actual python vs. something
							// that is a classLogger
							// this is done through interim and operations
							// partial stdout
							// i.e. response is true and it is being sent as a stdout
							else if (ps.operation == PayloadStruct.OPERATION.STDOUT && ps.interim && ps.response) {
								if (ps.payload != null && !((String) ps.payload[0]).equalsIgnoreCase("NONE")) {
									if (lock != null && lock.jobId != null) {
										PixelJobManager.getManager().addPartialOut(lock.jobId, ps.payload[0] + "");
									}
								}
							}
							// this is the response.. i.e. the full response
							else if (ps.response) {
								ps.epoc = ps.epoc.trim();
								classLogger.debug("Processing response for epoc: {}", ps.epoc);
								// Removing the request claims it, so a reply is delivered once, and a
								// request that stopped waiting gets none
								lock = requestMap.remove(ps.epoc);
								classLogger.debug("Found and removed request lock for epoc {}: {}", ps.epoc,
										lock != null);

								// try to convert it into a full object
								try {
									if (ps.payload[0] != null && ps.payload[0] instanceof String
											&& !((String) ps.payload[0]).isBlank()) {
										Object obj = GSON.fromJson((String) ps.payload[0], Object.class);
										ps.payload[0] = obj;
									}
								} catch (Exception ignored) {
									classLogger.warn("Ignoring unable to gson.fromJson() of {}", ps.payload[0]);
								}

								// The reply is stored before the signal, so the waiter finds it in
								// responseMap when it wakes
								if (lock != null) {
									responseMap.put(ps.epoc, ps);
									classLogger.debug("Added response to responseMap for epoc: {}", ps.epoc);
									classLogger.debug("About to notify waiters for epoc: {}", ps.epoc);
									lock.signalResponse();
									classLogger.debug("Notified waiters for epoc: {}", ps.epoc);
								} else {
									classLogger.debug("Dropping the response for epoc {}: no request is waiting for it",
											ps.epoc);
								}
							}
							// this is a request for a reactor
							else if (ps.operation == PayloadStruct.OPERATION.REACTOR) {
								// Python asks this server to run a pixel, under the job, session and log
								// context in the payload; the route id is this reader thread's
								final PayloadStruct finalPs = ps;
								final String jobId = ps.jobId;
								final String sessionId = ps.sessionId;
								final String routeId = ThreadStore.getRouteId();
								final String insightId = finalPs.insightId;
								final String executionInsightId = finalPs.executionInsightId;
								Map<String, String> parentMDC = finalPs.mdc;
								// I'm creating a new thread to run the pixel
								Thread.ofVirtual().start(() -> {
									try (var ctx = org.apache.logging.log4j.CloseableThreadContext.putAll(parentMDC)) {
										classLogger.debug("Starting reactor operation for epoc: {}", finalPs.epoc);
										ByteArrayOutputStream output = new ByteArrayOutputStream();
										String pixelOp = null;
										try {
											Insight insight = InsightStore.getInstance().get(insightId);
											if (insight == null) {
												throw new IllegalArgumentException("Could not find the insight id");
											}
											// set in thread
											ThreadStore.setInsightId(insight.getInsightId());
											ThreadStore.setSessionId(sessionId);
											ThreadStore.setRouteId(routeId);
											ThreadStore.setJobId(jobId);
											// set user based on execution thread if defined
											if (executionInsightId != null) {
												Insight executionInsight = InsightStore.getInstance()
														.get(executionInsightId);
												if (executionInsight != null) {
													ThreadStore.setUser(executionInsight.getUser());
												}
											}
											// default to the user for the insight space
											if (ThreadStore.getUser() == null) {
												ThreadStore.setUser(insight.getUser());
											}

											// The pixel text, ended with a semicolon
											pixelOp = (String) finalPs.payload[0];
											if (!(pixelOp = pixelOp.trim()).endsWith(";")) {
												pixelOp += ";";
											}
											// Run it and send its result back as JSON, in a reply with Python's epoc
											PixelRunner pixelRunner = insight.runPixel(pixelOp);
											StreamingOutput streamedOutput = PixelStreamUtility
													.collectPixelData(pixelRunner, null);
											streamedOutput.write(output);
											JsonElement json = JsonParser
													.parseString(new String(output.toByteArray(), "UTF-8"));
											finalPs.payload = new Object[] { json };
											finalPs.response = true;
											executeCommand(finalPs);
										} catch (Exception e) {
											classLogger.error(
													"Error executing pixel operation in reactor thread for epoc: {}",
													finalPs.epoc, e);
											// A failed pixel still answers Python, with the error in ex
											finalPs.response = true;
											String errorMessage = "An error occurred running the pixel = " + pixelOp;
											if (e.getMessage() != null) {
												errorMessage += ". Error message = " + e.getMessage();
											}
											finalPs.ex = errorMessage;
											executeCommand(finalPs);
										} finally {
											try {
												output.close();
											} catch (IOException e) {
												classLogger.error(
														"Error closing output stream in reactor thread for epoc: {}",
														finalPs.epoc, e);
											}
										}
									}
								});
							}
							// this is a request
							else if (ps.operation == PayloadStruct.OPERATION.ENGINE) {
								// classLogger.info("reverse request for data");
								// this is a request we need to process
								// need a way here to also push the payload classes
								// will come to it in a bit
								// clean up the payload struct a little
								ps = convertPayloadClasses(ps);
								// The query runs on this reader thread, so no other payload is read until
								// it is answered
								processEngineRequest(ps);
							}
							// unhandled pieces.. nothing we can do here.. just give the response back
							// so we dont choke the thread
							else {
								classLogger.info("Message not handled by py server");
								lock = requestMap.remove(ps.epoc);
								if (lock != null) {
									responseMap.put(ps.epoc, ps);
									lock.signalResponse();
								}
							}
						} else {
							// A length of zero or less ends the connection; an ended stream leaves
							// the length buffer at zero
							connectionEnded(null);
							break SOCKET_LISTENER;
						}
					} catch (SocketException ex1) {
						// The socket failed. Unless the client was stopped or closed, this is a
						// crash, which releases every waiting request
						connectionEnded(ex1);
						break SOCKET_LISTENER;
					} catch (Exception ex) {
						// Any other error with one frame is logged, and reading goes on
						classLogger.error("Unexpected error in socket listener loop", ex);
					}
				}
			}
		} finally {
			// Reading is over. After a stop this client asked for, that is expected;
			// otherwise the Python process is shut down
			if (this.stopRequested) {
				classLogger.debug("Stopped reading from the python server after it was stopped");
			} else {
				classLogger.info("Attemping to gracefully shutdown the socket server");
				if (this.cpw != null) {
					this.cpw.shutdown(true);
				}
				classLogger.warn("NativePySocketClient is disconnected");
			}
			// this will set connected to false
			// note shutdown must happen before we flip to connected false
			// in order to properly force cleanup of streams
			this.close();
		}
	}

	/**
	 * Runs a database query the Python process asks for, as the user of the
	 * execution insight when there is one, or else as the insight's user.
	 *
	 * @param ps the request from the Python process
	 */
	void processEngineRequest(PayloadStruct ps) {
		String insightId = ps.insightId;
		if (insightId == null || (insightId = insightId.trim()).isEmpty() || insightId.equals("${i}")) {
			ps.response = true;
			ps.ex = "Insight Id is undefined or null";
			// return the error
			executeCommand(ps);
			return;
		}
		Insight insight = InsightStore.getInstance().get(insightId);
		if (insight == null) {
			ps.response = true;
			ps.ex = "Could not find the insight id";
			// return the error
			executeCommand(ps);
			return;
		}
		User user = insight.getUser();
		String executionInsightId = ps.executionInsightId;
		if (executionInsightId != null) {
			Insight executionInsight = InsightStore.getInstance().get(executionInsightId);
			if (executionInsight != null && executionInsight.getUser() != null) {
				user = executionInsight.getUser();
			}
		}
		if (user == null) {
			ps.response = true;
			ps.ex = "There is no user associated with this insight id";
			// return the error
			executeCommand(ps);
			return;
		}
		NativePyEngineWorker worker = new NativePyEngineWorker(user, ps, insight);
		worker.setSandbox(this.cpw);
		// a per-user engine such as MultiRDBMSNativeEngine picks its database from the
		// thread's user, and this is the socket's reader thread, which every user of
		// the
		// process shares
		ThreadStore.setUser(user);
		try {
			worker.run();
		} finally {
			ThreadStore.remove();
		}
		executeCommand(worker.getOutput());
	}

	/**
	 * 
	 * @param input
	 * @return
	 */
	private PayloadStruct convertPayloadClasses(PayloadStruct input) {
		// Python cannot send Java classes, so it names each argument's class
		if (input.payloadClassNames != null) {
			input.payloadClasses = new Class[input.payloadClassNames.length];
			for (int classIndex = 0; classIndex < input.payloadClassNames.length; classIndex++) {
				try {
					String className = input.payloadClassNames[classIndex];
					if (!SafeClassNameValidator.isAllowed(className)) {
						classLogger.error("Refusing to resolve disallowed payload class '{}'", className);
						continue;
					}
					input.payloadClasses[classIndex] = Class.forName(className);
					// An Insight argument is the insight in the store with the payload's id
					if (input.payloadClasses[classIndex] == Insight.class) {
						String insightId = input.insightId;
						Insight insight = InsightStore.getInstance().get(insightId);
						input.payload[classIndex] = insight;
					}
				} catch (ClassNotFoundException e) {
					// An unknown class is logged, and its slot stays null
					classLogger.error("Could not find class: {}", input.payloadClassNames[classIndex], e);
				}
			}
		}
		return input;
	}

	/**
	 * This is the method that pushes to the front end when output happens
	 * 
	 * @param data
	 * @param jobId
	 */
	private void exposeLog(String data, String jobId) {
		// an inlined matplotlib figure is a multi-MB base64 data URI. It still goes to
		// the front end in full, but writing it to the logs is pure noise
		boolean inlineImage = data != null && data.startsWith(INLINE_IMAGE_PREFIX);
		if (inlineImage) {
			classLogger.debug("Exposing inline image of {} chars to jobId = '{}'", data.length(), jobId);
		} else {
			classLogger.debug("Exposing log to jobId = '{}' with data = {}", jobId, data);
		}
		// Logged unless it is an inline image, and added to the job's stdout in
		// PixelJobManager
		if (jobId != null && data != null) {
			if (!inlineImage) {
				pyLogger.info(data);
			}
			PixelJobManager.getManager().addStdOut(jobId, data);
		} else {
			// No job to show the output to, or no output
			classLogger.debug("JobId = '{}' is not in insight store", jobId);
		}
	}

	/**
	 * Hands the insight to {@link #interruptInsightJob(String, String)} with no job
	 * id.
	 *
	 * @param insightId the insight
	 */
	@Override
	public void interruptInsight(String insightId) {
		// The insight with no job
		interruptInsightJob(insightId, null);
	}

	/**
	 * Releases the calls on this client that wait for the job, then asks the Python
	 * process to stop the job's executions. The request to Python is written
	 * without waiting.
	 *
	 * @param insightId the insight, or null
	 * @param jobId     the job, or null
	 */
	@Override
	public void interruptInsightJob(String insightId, String jobId) {
		// Always cancel local waiters first.
		super.interruptInsightJob(insightId, jobId);

		// Nothing names what to stop
		if ((insightId == null || insightId.isBlank()) && (jobId == null || jobId.isBlank())) {
			return;
		}
		// No live connection to send the request on
		if (!this.connected || this.killAll) {
			return;
		}

		// Best-effort remote interrupt so the Python process can stop the currently
		// running execution without killing the socket server process.
		PayloadStruct ps = new PayloadStruct();
		ps.epoc = "pi" + count.getAndIncrement();
		ps.operation = PayloadStruct.OPERATION.INSIGHT;
		ps.methodName = "interruptInsight";
		ps.payload = new Object[] { "INTERRUPT_INSIGHT" };
		ps.hasReturn = false;
		ps.longRunning = false;
		// Python stops the job's executions, or the insight's when no job is given:
		// at the next traced line, or with no cancel trace at the next streamed chunk
		ps.insightId = insightId;
		ps.executionInsightId = insightId;
		ps.jobId = jobId;
		// Written without waiting: no request waits on this epoc, so the reader
		// drops Python's acknowledgment
		writePayload(ps);
	}

	/**
	 * Releases the calls that wait for the job and asks Python to stop it, the same
	 * as {@link #interruptInsightJob(String, String)}.
	 *
	 * @param insightId the insight, or null
	 * @param jobId     the job, or null
	 */
	@Override
	public void interruptInsight(String insightId, String jobId) {
		// The same as interruptInsightJob
		interruptInsightJob(insightId, jobId);
	}

	/**
	 * Ask the sandbox worker which files changed since its last snapshot.
	 *
	 * <p>
	 * The worker watches the project, room and user roots with inotify and answers
	 * from its event queue, so this costs one round trip on the socket that is
	 * already open rather than a stat-walk of the tree or a process spawn. Returns
	 * null when the worker cannot answer (no watcher, an image that predates the
	 * verb, or a malformed reply) so the caller falls back to a full reconcile.
	 *
	 * @return the worker's change snapshot, or null
	 */
	@SuppressWarnings("unchecked")
	public Map<String, Object> getFileChanges() {
		PayloadStruct ps = new PayloadStruct();
		ps.operation = PayloadStruct.OPERATION.CHANGES;
		ps.methodName = "GET_CHANGES";
		ps.payload = new Object[] {};
		ps.hasReturn = true;
		ps.longRunning = false;
		IN_CHANGE_QUERY.set(Boolean.TRUE);
		try {
			Object reply = executeCommand(ps);
			if (!(reply instanceof PayloadStruct replyStruct) || replyStruct.payload == null
					|| replyStruct.payload.length == 0) {
				return null;
			}
			Object first = replyStruct.payload[0];
			return first instanceof Map ? (Map<String, Object>) first : null;
		} finally {
			IN_CHANGE_QUERY.remove();
		}
	}

	/**
	 * Writes a payload to the Python process. A request is given an epoc, and the
	 * calling thread waits for the reply with that epoc, which the reader thread
	 * stores and signals. A response to a call Python made is written with Python's
	 * epoc, without waiting. A cancel, an interrupt, the end of the process or the
	 * wait limit ends the wait with an exception.
	 *
	 * @param ps the request, or the response to a call from Python
	 * @return Python's reply, or null when there is none
	 */
	@Override
	public Object executeCommand(PayloadStruct ps) {
		String threadName = Thread.currentThread().getName();
		long threadId = Thread.currentThread().threadId();
		classLogger.debug("Entering executeCommand for epoc: {} on thread: {} (ID: {})", ps.epoc, threadName, threadId);
		// A client that is closed, or not connected yet, refuses the call
		if (killAll) {
			throw new SemossPixelException(ENGINE_UNAVAILABLE_MESSAGE);
		}

		if (!connected) {
			throw new SemossPixelException(ENGINE_NOT_CONNECTED_MESSAGE);
		}

		// A request is given an epoc from the counter, which the reply carries back.
		// A response keeps the epoc of Python's call, so Python can match it
		String id = ps.epoc;
		if (!ps.response || id == null) {
			id = "ps" + count.getAndIncrement();
			ps.epoc = id;
		}
		// The epoc is listed under its insights and job, so interruptInsight and
		// interruptInsightJob can find this call
		if (ps.insightId != null) {
			addEpocForInsight(ps.insightId, ps.epoc);
		}
		if (ps.executionInsightId != null && !ps.executionInsightId.equals(ps.insightId)) {
			addEpocForInsight(ps.executionInsightId, ps.epoc);
		}
		if (ps.jobId != null) {
			addEpocForJob(ps.jobId, ps.epoc);
		}
		// Always long-running: the count of polls never ends the wait below
		ps.longRunning = true;
		// The other half of the execution boundary: before a block runs, host-side
		// changes
		// (another user's write-back, a cluster pull, the UI) are copied into the
		// sandbox, so
		// the block sees what the platform holds now rather than its first-use copy.
		if (!ps.response && this.cpw != null && !Boolean.TRUE.equals(IN_CHANGE_QUERY.get())
				&& (ps.operation == PayloadStruct.OPERATION.PYTHON || ps.operation == PayloadStruct.OPERATION.CMD)) {
			try {
				this.cpw.refreshTransportedRoots();
			} catch (Exception refreshError) {
				classLogger.warn("Refresh before execution failed", refreshError);
			}
		}

		try {
			// ReentrantLock + Condition (not synchronized/wait) so a virtual thread
			// blocked here while python works unmounts its carrier cleanly instead of
			// pinning it.
			ps.lockResponse();
			try {
				classLogger.debug("Inside response lock for epoc: {} on thread: {} (ID: {})", ps.epoc, threadName,
						threadId);

				// The request is listed while this thread holds its lock. The reader's
				// signal takes the same lock, so it cannot come before this thread waits
				if (!ps.response) {
					this.requestMap.put(id, ps);
				}
				writePayload(ps);
				classLogger.debug("outgoing payload {}", ps.epoc);

				// send the message
				// if this is a request wait for it

				// The number of short polls before one wait for the rest of the time
				int maxWait = 1_000;
				if (!ps.response) // a request, which waits for its reply
				{
					// The payload's own maxWait when it is shorter than MAX_RESPONSE_WAIT
					Duration responseWait = ps.maxWait != null && ps.maxWait.compareTo(MAX_RESPONSE_WAIT) < 0
							? ps.maxWait
							: MAX_RESPONSE_WAIT;
					long waitDeadline = System.nanoTime() + responseWait.toNanos();
					int pollNum = 1;
					// Wait until the reply is stored, the client is closed, this epoc is
					// cancelled, or the deadline passes
					while (!responseMap.containsKey(ps.epoc) && (pollNum < maxWait || ps.longRunning) && !killAll
							&& !cancelledEpocs.contains(ps.epoc) && System.nanoTime() < waitDeadline) {
						classLogger.debug("Thread {} waiting for response to epoc: {} (poll #{})",
								Thread.currentThread().threadId(), ps.epoc, pollNum);
						try {
							classLogger.debug("I'm looking for epoc{}", ps.epoc);
							// Short polls of averageMillis recheck those conditions. A reply, cancel,
							// crash or stop also signals the wait and wakes it early
							if (pollNum < maxWait) {
								ps.awaitResponse(this.averageMillis, TimeUnit.MILLISECONDS);
							} else {
								classLogger.debug("Waiting for long-running epoc {} (up to the max wait)", ps.epoc);
								// wait for the response, but no longer than the time remaining
								// until the cap - we don't know how long load operations take,
								// but we don't wait forever either
								long remainingNanos = waitDeadline - System.nanoTime();
								if (remainingNanos > 0) {
									ps.awaitResponse(remainingNanos, TimeUnit.NANOSECONDS);
								}
							}
							pollNum++;
						} catch (InterruptedException e) {
							// An interrupt is a cancel when this epoc is already cancelled, or when
							// its job is a pixel job marked CANCELED
							boolean cancelled = cancelledEpocs.contains(ps.epoc);
							if (!cancelled && ps.jobId != null) {
								PixelJobRunner jobRunner = PixelJobManager.getManager().getJob(ps.jobId);
								cancelled = jobRunner != null
										&& jobRunner.getPixelJobStatus() == PixelJobStatus.CANCELED;
								if (cancelled) {
									// Release the job's waiting calls and ask Python to stop the job
									interruptInsightJob(null, ps.jobId);
								}
							}

							// A cancel leaves the loop with the interrupt flag cleared, and the cancel
							// check below ends the call
							if (cancelled) {
								classLogger.debug("Interrupted due to cancel for epoc {}", ps.epoc);
								break; // let existing cancelledEpocs/job handling throw cancel response
							}

							// An interrupt with no cancel record still means this thread was told
							// to stop. An agent run cancel is the common case: it interrupts the
							// run's thread without touching the epoc maps, because the model call
							// runs on an engine-owned python process the canceller has no handle
							// on. Going back to waiting would ignore the stop, so abandon the epoc
							// and hand the interrupt back to the caller, whose cooperative cancel
							// checks are what end the work.
							Thread.currentThread().interrupt();
							classLogger.warn("Interrupted while waiting for epoc {} {}; abandoning the wait", ps.epoc,
									ps.methodName);
							this.requestMap.remove(ps.epoc);
							throw new SemossPixelException("The request was interrupted", e);
						}
					}
					// A cancelled epoc fails the call, and its cancel mark is removed
					if (cancelledEpocs.contains(ps.epoc)) {
						cancelledEpocs.remove(ps.epoc);
						classLogger.info("Cancelled epoc {} {}", ps.epoc, ps.methodName);
						throw new SemossPixelException("The request was cancelled by the user");
					} else if (!responseMap.containsKey(ps.epoc) && killAll) {
						// The client closed with no reply: the error is the reason set when the
						// waiters were released, or the crash message
						this.requestMap.remove(ps.epoc);
						if (this.stopRequested) {
							classLogger.info("The python server was stopped before answering epoc {} {}", ps.epoc,
									ps.methodName);
						} else {
							classLogger.warn("The python server stopped before answering epoc {} {}", ps.epoc,
									ps.methodName);
						}
						throw new SemossPixelException(ps.ex != null ? ps.ex : SERVER_CRASHED_MESSAGE);
					} else if (!responseMap.containsKey(ps.epoc) && System.nanoTime() >= waitDeadline) {
						// hit the hard cap - stop waiting but leave python running so a script
						// that persists its own results can still finish
						this.requestMap.remove(ps.epoc);
						classLogger.warn(
								"Stopped waiting for epoc {} method {} after {} seconds; python continues running in the background",
								ps.epoc, ps.methodName, responseWait.toSeconds());
						if (ps.maxWaitMessage != null) {
							throw new ResponseTimeoutException(ps.maxWaitMessage);
						}
						throw new ResponseTimeoutException("This execution exceeded the maximum wait time of "
								+ MAX_RESPONSE_WAIT.toHours()
								+ " hours. The python process is still running in the background - if your script persists its results, you can retrieve them later.");
					} else if (!responseMap.containsKey(ps.epoc) && ps.hasReturn) {
						classLogger.info("Timed out for epoc {} {}", ps.epoc, ps.methodName);
					}
				}

				// Take the reply the reader stored; a response written to Python has none
				PayloadStruct reply = responseMap.remove(ps.epoc);
				// Execution boundary: a file the block wrote inside the sandbox becomes
				// visible to the platform here -- asset browser, git, MCP generation --
				// instead of waiting for logout, where it used to be lost entirely.
				if (reply != null && this.cpw != null && !Boolean.TRUE.equals(IN_CHANGE_QUERY.get())
						&& (ps.operation == PayloadStruct.OPERATION.PYTHON
								|| ps.operation == PayloadStruct.OPERATION.CMD)) {
					try {
						this.cpw.fetchBackChangedPaths();
					} catch (Exception fetchError) {
						classLogger.warn("Fetch-back after execution failed", fetchError);
					}
				}
				return reply;
			} finally {
				ps.unlockResponse();
			}
		} finally {
			// The epoc is taken off its insights and job, so later interrupts skip it
			removeEpocForInsight(ps.insightId, ps.epoc);
			if (ps.executionInsightId != null && !ps.executionInsightId.equals(ps.insightId)) {
				removeEpocForInsight(ps.executionInsightId, ps.epoc);
			}
			removeEpocForJob(ps.jobId, ps.epoc);
		}
	}

	/**
	 * 
	 * @param ps
	 */
	private void writePayload(PayloadStruct ps) {
		classLogger.debug("Starting writePayload for epoc: {}", ps.epoc);
		// Class objects do not serialize to JSON, so they are cleared first
		ps.payloadClasses = null;
		try {
			String jsonPS = GSON.toJson(ps);
			// The frame: a 4-byte length of the JSON, the epoc in 20 bytes, then the JSON
			byte[] psBytes = pack(jsonPS, ps.epoc);
			// One writer at a time, so frames from different threads never interleave
			WRITE_LOCK.lock();
			try {
				classLogger.debug("About to write to output stream for epoc: {}", ps.epoc);
				os.write(psBytes);
				classLogger.debug("Successfully wrote to output stream for epoc: {}", ps.epoc);
			} catch (IOException ex) {
				// A failed write is only logged; a request's caller keeps waiting until
				// a cancel, an interrupt, the end of the connection or its wait limit
				classLogger.error("Failed to write payload to output stream for epoc: {}", ps.epoc, ex);
			} finally {
				WRITE_LOCK.unlock();
			}
		} catch (Exception ex) {
			// A payload that cannot be serialized or packed is logged and not sent
			classLogger.error("Unexpected error serializing payload for epoc: {}", ps.epoc, ex);
		}
	}

	/**
	 * 
	 * @param message
	 * @param epoc
	 * @return
	 */
	public byte[] pack(String message, String epoc) {
		byte[] psBytes = message.getBytes(StandardCharsets.UTF_8);

		// get the length
		int length = psBytes.length;

		// System.err.println("Packing with length " + length);

		// make this into array
		byte[] lenBytes = ByteBuffer.allocate(4).putInt(length).array();

		byte[] epocBytes = ByteBuffer.allocate(20).put(epoc.getBytes(StandardCharsets.UTF_8)).array();

		// pack both of these
		byte[] finalByte = new byte[psBytes.length + lenBytes.length + epocBytes.length];

		for (int lenIndex = 0; lenIndex < lenBytes.length; lenIndex++) {
			finalByte[lenIndex] = lenBytes[lenIndex];
		}

		// write the epoc bytes
		for (int lenIndex = 0; lenIndex < epocBytes.length; lenIndex++) {
			finalByte[lenIndex + lenBytes.length] = epocBytes[lenIndex];
		}

		for (int lenIndex = 0; lenIndex < psBytes.length; lenIndex++) {
			finalByte[lenIndex + lenBytes.length + epocBytes.length] = psBytes[lenIndex];
		}

		return finalByte;
	}

	/**
	 * 
	 */
	@Override
	public void writeReleaseAllPayload() {
		PayloadStruct ps = new PayloadStruct();
		ps.epoc = Utility.getRandomString(8);
		ps.methodName = "RELEASE_ALL";
		writePayload(ps);
	}

	/**
	 * Asks the python server to stop, then releases every caller still waiting on a
	 * response and closes the connection.
	 *
	 * @return true when the stop request was sent, or there was no connection
	 */
	@Override
	public boolean stopServer() {
		this.stopRequested = true;
		try {
			if (isConnected()) {
				try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
					Callable<Boolean> callableTask = () -> {
						PayloadStruct ps = new PayloadStruct();
						ps.epoc = "stop_all";
						ps.hasReturn = false;
						ps.methodName = "CLOSE_ALL_LOGOUT<o>";
						ps.payload = new String[] { "CLOSE_ALL_LOGOUT<o>" };
						ps.operation = PayloadStruct.OPERATION.CMD;
						writePayload(ps);
						return true;
					};

					Future<Boolean> future = executor.submit(callableTask);
					try {
						boolean result = future.get(5, TimeUnit.SECONDS);
						classLogger.info("Stop socket result = {}", result);
						return result;
					} catch (TimeoutException e) {
						classLogger.warn("Not able to release the payload structs within a timely fashion");
						future.cancel(true);
						return false;
					} catch (InterruptedException | ExecutionException e) {
						Thread.currentThread().interrupt();
						classLogger.error("Interrupted or execution failure during stop server", e);
						return false;
					}
				}
			} else {
				return true;
			}
		} finally {
			this.killAll = true;
			this.connected = false;
			releasePendingRequests(SERVER_STOPPED_MESSAGE);
			close();
		}
	}

	/**
	 * Marks the python server as lost and releases every caller waiting on a
	 * response, so each one fails with the crash message, then closes the
	 * connection.
	 */
	@Override
	public void crash() {
		classLogger.warn("NativePySocketClient lost the connection to the python server");
		this.killAll = true;
		this.connected = false;
		releasePendingRequests(SERVER_CRASHED_MESSAGE);
		this.close();
	}

}
