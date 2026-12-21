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
package prerna.reactor.agent.runtime;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongSupplier;

import org.apache.logging.log4j.LogManager;

import prerna.reactor.agent.AgentRunContext;
import prerna.reactor.agent.run.AgentRunStore;
import prerna.reactor.agent.stream.AgentRunStreamService;

/**
 * The live measurement of one agent run: what it is doing now, how much of its
 * round budget it has used, and where its time went. The harness reports each
 * model call and each tool call to it as the call starts and ends.
 * <p>
 * Every change publishes a {@link #snapshot()}: to the run's live stream, as
 * one progress item that each snapshot replaces, and to the run's
 * {@code AGENT_RUN} row, in {@code PROGRESS_JSON}. Reads of a run executing on
 * this server use {@link #activeSnapshot(String)} in place of the saved copy.
 * The model reads the run's budget and phase in {@link #guidance()}, which
 * opens the runtime status note each model call carries.
 * <p>
 * Model time excludes tool execution, including parallel batches. A resumed run
 * restores the counts and times its row saved, so its budget and times go on
 * across a pause for input.
 */
public final class AgentRunProgress {

	/** The progress of each run executing on this server, by run id. */
	private static final Map<String, AgentRunProgress> ACTIVE = new ConcurrentHashMap<>();

	/**
	 * A nanosecond clock: {@code System.nanoTime} in a run, a set clock in tests.
	 */
	private final LongSupplier clock;
	/**
	 * The clock reading when the record was created; elapsed time counts from it.
	 */
	private final long started;
	/** The run's budget of tool rounds. */
	private final int maxTurns;
	/**
	 * How many of the last rounds are the finishing phase, where the guidance asks
	 * the model to verify and deliver; 0 has no finishing phase.
	 */
	private final int finishingTurns;
	/** The run; null for a record that publishes nothing. */
	private final String runId;
	/**
	 * Each tool and target whose latest call failed, keyed by the tool's name and
	 * the target, with its failure count and last error. A success on the same tool
	 * and target removes it.
	 */
	private final Map<String, Map<String, Object>> failures = new LinkedHashMap<>();
	/** The tool rounds completed, as the loop state counts them. */
	private int turnsCompleted;
	/** The model calls started. */
	private int modelCalls;
	/** The tool calls ended, failed ones included. */
	private int toolCalls;
	/** The tool calls that failed. */
	private int toolFailures;
	/** The tools running now; more than one in a parallel batch. */
	private int activeTools;
	/**
	 * The clock reading when the running model call started; -1 with none running.
	 */
	private long modelStarted = -1;
	/**
	 * The clock reading when the first of the running tools started; -1 with none
	 * running.
	 */
	private long toolsStarted = -1;
	/** The time in finished model calls, in nanoseconds. */
	private long modelNanos;
	/**
	 * The time with at least one tool running, in nanoseconds: a parallel batch
	 * counts once, from its first tool's start to its last tool's end.
	 */
	private long toolNanos;
	/**
	 * The sum of each tool call's own duration, in milliseconds: a parallel batch
	 * counts every tool, so this can be more than the tool wall time.
	 */
	private long toolTotalMs;
	/** The clock reading when the record closed; -1 while the run goes on. */
	private long stopped = -1;
	/** The elapsed time a resumed run had before its pause, in milliseconds. */
	private long elapsedOffsetMs;
	/**
	 * What the run is working on, such as starting, using_tools, editing or
	 * finishing; once closed, the run's outcome.
	 */
	private String phase = "starting";
	/** What runs now: model, tool or idle. */
	private String activity = "idle";
	/** The tool that started last while tools run; null otherwise. */
	private String currentTool;
	/** Set by {@link #close(String)}; a closed record publishes nothing more. */
	private boolean closed;
	/** A workflow's own state, set by {@link #workflow(Map)}; null until then. */
	private Map<String, Object> workflow;
	/**
	 * Whether the run reads what its person sends while it works; false for a
	 * routine's unattended run and while a workflow drives the run's steps.
	 */
	private boolean steerable = true;
	/** How many messages waited in the run's room when it last looked. */
	private int waiting;
	/**
	 * The messages the run read while it worked, oldest first: each with its run
	 * id, the id of the room message that holds it, and when it was read.
	 */
	private final List<Map<String, Object>> steers = new ArrayList<>();

	/**
	 * A record with no run id, which measures but publishes nothing: the loop
	 * state's stand-in before its run starts, and tests.
	 *
	 * @param maxTurns       the run's budget of tool rounds
	 * @param finishingTurns how many of the last rounds are the finishing phase
	 * @param clock          a nanosecond clock
	 */
	AgentRunProgress(int maxTurns, int finishingTurns, LongSupplier clock) {
		this(null, maxTurns, finishingTurns, clock);
	}

	/**
	 * A record for one run; with a null run id, it publishes nothing.
	 *
	 * @param runId          the run, or null
	 * @param maxTurns       the run's budget of tool rounds
	 * @param finishingTurns how many of the last rounds are the finishing phase
	 * @param clock          a nanosecond clock
	 */
	private AgentRunProgress(String runId, int maxTurns, int finishingTurns, LongSupplier clock) {
		this.runId = runId;
		this.maxTurns = maxTurns;
		this.finishingTurns = finishingTurns;
		this.clock = clock;
		this.started = clock.getAsLong();
	}

	/**
	 * Starts a run's progress record. A resumed run restores the progress its row
	 * saved. A run with an id is registered for {@link #activeSnapshot(String)},
	 * and the first snapshot is published.
	 *
	 * @param ctx the run
	 * @return the run's progress record
	 */
	static AgentRunProgress start(AgentRunContext ctx) {
		// The budget and the finishing rounds come from the run's settings
		var progress = new AgentRunProgress(ctx.getRunId(), ctx.getMaxTurns(), ctx.getAgentConfig().getFinishingTurns(),
				System::nanoTime);
		// A run resuming after a pause for input goes on from the progress its row
		// saved, so the rounds it used and its times carry over
		if (ctx.isResumeMode() && ctx.getRunId() != null) {
			var run = AgentRunStore.getRunMap(ctx.getRunId(), ctx.getInsight());
			if (run != null && run.get("progress") instanceof Map<?, ?> saved) {
				progress.restore(saved);
			}
		}
		// Run reads on this server use this record in place of the row's copy
		// while the run executes
		if (ctx.getRunId() != null) {
			ACTIVE.put(ctx.getRunId(), progress);
		}
		// The first snapshot: the stream and the row show the run starting
		progress.publish();
		return progress;
	}

	/**
	 * Restores the counts, times and failures a saved snapshot holds, so a resumed
	 * run goes on from them. Times come back to the millisecond.
	 *
	 * @param saved a snapshot read from the run's row
	 */
	synchronized void restore(Map<?, ?> saved) {
		turnsCompleted = (int) numeric(saved, "turnsCompleted");
		modelCalls = (int) numeric(saved, "modelCalls");
		toolCalls = (int) numeric(saved, "toolCalls");
		toolFailures = (int) numeric(saved, "toolFailures");
		// The snapshot carries milliseconds; the model and tool clocks count
		// nanoseconds
		modelNanos = numeric(saved, "modelTimeMs") * 1_000_000;
		toolNanos = numeric(saved, "toolWallTimeMs") * 1_000_000;
		toolTotalMs = numeric(saved, "toolTimeMs");
		// The time before the pause; the time since the resume counts on top of it
		elapsedOffsetMs = numeric(saved, "elapsedMs");
		// A snapshot keeps only repeated failures, so those are the ones that come
		// back, under the same tool and target key endTool uses
		if (saved.get("repeatedFailures") instanceof Iterable<?> entries) {
			for (Object entry : entries) {
				// An entry that is not a map is skipped
				if (!(entry instanceof Map<?, ?> f)) {
					continue;
				}
				String tool = String.valueOf(f.get("tool")), target = String.valueOf(f.get("target"));
				failures.put(tool + "\n" + target, Map.of("tool", tool, "target", target, "count",
						(int) numeric(f, "count"), "error", String.valueOf(f.get("error"))));
			}
		}
		// The messages read before the pause stay listed
		if (saved.get("steers") instanceof Iterable<?> entries) {
			for (Object entry : entries) {
				if (entry instanceof Map<?, ?> steer) {
					Map<String, Object> copy = new LinkedHashMap<>();
					steer.forEach((key, value) -> copy.put(String.valueOf(key), value));
					steers.add(copy);
				}
			}
		}
	}

	/**
	 * The tool rounds completed so far.
	 *
	 * @return the rounds completed, restored ones included
	 */
	synchronized int completedTurns() {
		return turnsCompleted;
	}

	/**
	 * Reads a whole number from a saved snapshot.
	 *
	 * @param values the snapshot
	 * @param key    the key to read
	 * @return the value, or 0 when it is missing, not a number or below 0
	 */
	private static long numeric(Map<?, ?> values, String key) {
		return values.get(key) instanceof Number n ? Math.max(0, n.longValue()) : 0;
	}

	/**
	 * The live progress of a run executing on this server. It checks no access:
	 * call it only after authorizing access to the durable run record.
	 *
	 * @param runId the run
	 * @return a snapshot, or null when the run is not executing on this server
	 */
	public static Map<String, Object> activeSnapshot(String runId) {
		// No record means the run is not executing here: it waits, it ended, or it
		// runs on another server
		var progress = runId == null ? null : ACTIVE.get(runId);
		return progress == null ? null : progress.snapshot();
	}

	/**
	 * Records a workflow's own state: snapshots carry it under {@code workflow},
	 * and its {@code phase} value becomes the run's phase.
	 *
	 * @param value the workflow's state, with a {@code phase} entry
	 */
	synchronized void workflow(Map<String, Object> value) {
		// A copy, so later changes to the caller's map do not show
		workflow = new LinkedHashMap<>(value);
		// The workflow's phase replaces the one the last tool set
		phase = String.valueOf(value.get("phase"));
		publish();
	}

	/**
	 * Records, before a model call that follows tool results, whether the run reads
	 * what its person sends while it works, and how many messages wait in its
	 * room. It publishes only when one of the two changed, so a run with nothing
	 * waiting publishes what it always did.
	 *
	 * @param canSteer whether the run reads messages as it works
	 * @param count    how many messages wait in the room
	 */
	synchronized void queue(boolean canSteer, int count) {
		if (steerable == canSteer && waiting == count) {
			return;
		}
		steerable = canSteer;
		waiting = count;
		publish();
	}

	/**
	 * Records the messages the run just read, and how many still wait, and
	 * publishes, so the screens can show each message where the run read it.
	 *
	 * @param read  each message read: its run id, the id of the room message that
	 *              holds it, and when it was read
	 * @param count how many messages still wait in the room
	 */
	synchronized void steersRead(List<Map<String, Object>> read, int count) {
		steers.addAll(read);
		waiting = count;
		publish();
	}

	/**
	 * Marks a model call as started: counts it, sets the activity to model, and
	 * moves the phase to finishing once the rounds left are within the finishing
	 * rounds. Each call has a matching {@link #endModel()} in a finally.
	 */
	synchronized void beginModel() {
		// The model clock starts; endModel stops it
		modelStarted = clock.getAsLong();
		modelCalls++;
		activity = "model";
		// In the last rounds the phase reads finishing during model calls; each tool
		// still sets its own phase
		if (finishingTurns > 0 && remaining() <= finishingTurns) {
			phase = "finishing";
		}
		publish();
	}

	/**
	 * Marks the running model call as ended, however it ended: adds its time to the
	 * model time and sets the activity back to idle. The model clock stops here, so
	 * the time the harness then spends on tools never counts as model time.
	 */
	synchronized void endModel() {
		// A model call that never began, or one already ended, adds no time
		if (modelStarted >= 0) {
			modelNanos += clock.getAsLong() - modelStarted;
		}
		modelStarted = -1;
		activity = "idle";
		publish();
	}

	/**
	 * Marks a tool call as started. The first tool running starts the tool wall
	 * clock, and the tool's name sets the phase, such as editing for file edits,
	 * delegating for agent tools and using_tools for the rest.
	 *
	 * @param name the tool's raw name
	 */
	synchronized void beginTool(String name) {
		// The first tool running starts the tool wall clock; the other tools of a
		// parallel batch start while it runs and share it
		if (activeTools++ == 0) {
			toolsStarted = clock.getAsLong();
		}
		currentTool = name;
		activity = "tool";
		// The tool's name says what the run is working on; agent_ tools hand work
		// to another agent
		phase = switch (name) {
		case "LoadSkill" -> "loading_instructions";
		case "WriteFile", "EditFile", "MultiEdit" -> "editing";
		case "ExecuteNodeCode" -> "executing_code";
		case "InspectPptx" -> "visual_review";
		case "WaitForSubAgent" -> "waiting_for_subagent";
		default -> name.startsWith("agent_") ? "delegating" : "using_tools";
		};
		publish();
	}

	/**
	 * Marks a tool call as ended. It counts the call and its own duration; when it
	 * was the last tool running, it adds the batch's wall time and sets the
	 * activity back to idle. A failure counts against the tool and its target, and
	 * a second one on the same pair shows as a repeated failure; a success on the
	 * pair clears it.
	 *
	 * @param name      the tool's raw name
	 * @param args      the call's arguments; its path, or else its command, is the
	 *                  target
	 * @param success   whether the call succeeded
	 * @param output    the tool's output, kept as the error of a failure; null
	 *                  reads as "Tool failed"
	 * @param elapsedMs the call's own duration
	 */
	synchronized void endTool(String name, Map<String, Object> args, boolean success, String output, long elapsedMs) {
		toolCalls++;
		// Each call adds its own duration, so every tool of a parallel batch counts
		toolTotalMs += elapsedMs;
		// The last tool running stops the wall clock, so the batch counts once
		if (--activeTools == 0) {
			toolNanos += clock.getAsLong() - toolsStarted;
			toolsStarted = -1;
			activity = "idle";
			currentTool = null;
		}
		// A failure is kept by the tool and what it worked on: the file's path, or
		// else the command
		String target = String.valueOf(args.getOrDefault("path", args.getOrDefault("command", "")));
		String key = name + "\n" + target;
		// A success on the same tool and target clears its failures
		if (success) {
			failures.remove(key);
		} else {
			toolFailures++;
			// Each failure on the same tool and target adds one; from two on, the
			// snapshot and the guidance show it as repeated
			var previous = failures.get(key);
			int count = previous == null ? 1 : ((Number) previous.get("count")).intValue() + 1;
			failures.put(key, Map.of("tool", name, "target", bounded(target), "count", count, "error",
					bounded(output == null ? "Tool failed" : output)));
		}
		publish();
	}

	/**
	 * Sets the tool rounds completed, as the loop state counts them. It publishes
	 * nothing; the next change carries the count.
	 *
	 * @param value the rounds completed
	 */
	synchronized void completedTurn(int value) {
		turnsCompleted = value;
	}

	/**
	 * The run's status as the model reads it: the rounds used and left, and the
	 * phase. In the finishing rounds it asks the model to verify and deliver, with
	 * no rounds left it asks for the final response, and each repeated failure asks
	 * the model to change approach.
	 *
	 * @return the status text
	 */
	synchronized String guidance() {
		// The budget and the phase, always
		String text = "Run budget: " + turnsCompleted + " of " + maxTurns + " tool rounds used; " + remaining()
				+ " remaining. Current phase: " + phase + ".";
		// In the finishing rounds the model is told to keep the rounds left for
		// checks and delivery
		if (finishingTurns > 0 && remaining() <= finishingTurns) {
			text += " Reserve remaining rounds for essential verification and delivery. End with the saved artifact and disclose unresolved work; do not start optional repairs.";
		}
		// With no rounds left the model is told to give its final response now
		if (remaining() == 0) {
			text += " No tool rounds remain. Give the final response now, describing actual completion and any unresolved errors. Do not claim checks that did not run.";
		}
		// Each tool and target that failed twice or more gets its own line
		for (var failure : failures.values()) {
			if (((Number) failure.get("count")).intValue() >= 2) {
				text += " Repeated failure: " + failure.get("tool") + " on " + failure.get("target") + " ("
						+ failure.get("count")
						+ " attempts). Change approach instead of retrying the same failing edit or command.";
			}
		}
		return text;
	}

	/**
	 * The run's progress now, as the stream, the run's row and run reads carry it:
	 * phase, workflow (when set), activity, currentTool, maxTurns, turnsCompleted,
	 * turnsRemaining, modelCalls, modelTimeMs, toolTimeMs, toolWallTimeMs,
	 * elapsedMs, toolCalls, toolFailures and repeatedFailures. Times include the
	 * running model call or tool batch so far; once closed, they stop at the close.
	 * Three more keys are there only when they say something: steerable, false
	 * when the run reads no messages as it works; waiting, how many messages wait
	 * in its room; and steers, the messages it read.
	 *
	 * @return a new map the caller can keep
	 */
	synchronized Map<String, Object> snapshot() {
		// A closed record measures up to its close, so its times stop growing
		long now = stopped < 0 ? clock.getAsLong() : stopped;
		var result = new LinkedHashMap<String, Object>();
		result.put("phase", phase);
		// The workflow's state is copied, so the caller can keep the map
		if (workflow != null) {
			result.put("workflow", new LinkedHashMap<>(workflow));
		}
		result.put("activity", activity);
		result.put("currentTool", currentTool);
		result.put("maxTurns", maxTurns);
		result.put("turnsCompleted", turnsCompleted);
		result.put("turnsRemaining", remaining());
		result.put("modelCalls", modelCalls);
		// The times are in milliseconds, and a model call or tool batch still
		// running counts up to now
		result.put("modelTimeMs", (modelNanos + (modelStarted < 0 ? 0 : now - modelStarted)) / 1_000_000);
		result.put("toolTimeMs", toolTotalMs);
		result.put("toolWallTimeMs", (toolNanos + (toolsStarted < 0 ? 0 : now - toolsStarted)) / 1_000_000);
		// A resumed run's elapsed time is the time before its pause plus the time
		// since this record started
		result.put("elapsedMs", elapsedOffsetMs + (now - started) / 1_000_000);
		result.put("toolCalls", toolCalls);
		result.put("toolFailures", toolFailures);
		// Only the failures that repeated, each copied
		result.put("repeatedFailures", failures.values().stream().filter(f -> ((Number) f.get("count")).intValue() >= 2)
				.map(LinkedHashMap::new).toList());
		// Only when they say something, so a run nobody wrote to reads as it always did
		if (!steerable) {
			result.put("steerable", false);
		}
		if (waiting > 0) {
			result.put("waiting", waiting);
		}
		if (!steers.isEmpty()) {
			result.put("steers", steers.stream().map(LinkedHashMap::new).toList());
		}
		return result;
	}

	/**
	 * Ends the record: adds the time of a model call or tool batch still running,
	 * sets the phase to the run's outcome and publishes the last snapshot. Run
	 * reads then use the row's copy, and later calls do nothing.
	 *
	 * @param status the run's outcome: completed, incomplete, input_required,
	 *               cancelled or failed
	 */
	synchronized void close(String status) {
		// The record closes once; the harness closes it in its finally
		if (closed) {
			return;
		}
		// A model call or tool batch still running, as when a stop cut it short,
		// counts up to now
		if (modelStarted >= 0) {
			modelNanos += clock.getAsLong() - modelStarted;
		}
		if (toolsStarted >= 0) {
			toolNanos += clock.getAsLong() - toolsStarted;
		}
		modelStarted = toolsStarted = -1;
		activity = "idle";
		currentTool = null;
		// The phase shows the run's outcome from here on
		phase = status;
		stopped = clock.getAsLong();
		// The last snapshot goes out before the record closes, since a closed record
		// publishes nothing
		publish();
		closed = true;
		// Only this record leaves: a resume of the same run registers a record of
		// its own, which stays
		if (runId != null) {
			ACTIVE.remove(runId, this);
		}
	}

	/**
	 * The tool rounds left.
	 *
	 * @return the rounds left, never below 0
	 */
	private int remaining() {
		return Math.max(0, maxTurns - turnsCompleted);
	}

	/**
	 * Cuts a failure's target or error to its first 300 characters.
	 *
	 * @param text the text
	 * @return the text, at most 300 characters long
	 */
	private static String bounded(String text) {
		return text.length() <= 300 ? text : text.substring(0, 300);
	}

	/**
	 * Sends the current snapshot to the run's live stream and saves it on the run's
	 * row. The save runs on the calling thread with its interrupt flag cleared, and
	 * the flag is set again after, so the run's cancel checks still see a stop. A
	 * failed save is logged and the run goes on. A record with no run id, or a
	 * closed one, publishes nothing.
	 */
	private void publish() {
		// The loop state's stand-in has no run id, and a closed record already
		// published the run's outcome
		if (runId == null || closed) {
			return;
		}
		var snapshot = snapshot();
		// The live stream first: it is in memory, and replaces the last progress
		// item with this one
		AgentRunStreamService.get().publishProgress(runId, snapshot);
		// A stop interrupts the run's virtual thread, and a virtual thread that waits
		// on a socket with its interrupt flag set closes that socket. The save would
		// close its database connection, which every other caller shares when the
		// database is not pooled, such as the stop's own write. The flag is cleared
		// for the save and set again after

		// Thread.interrupted() Reads the flag and clears it: true when a stop
		// interrupted this thread
		boolean interrupted = Thread.interrupted();
		try {
			AgentRunStore.updateProgress(runId, snapshot);
		} catch (RuntimeException e) {
			// The next change saves a newer snapshot, so a failed save is only logged
			LogManager.getLogger(AgentRunProgress.class).warn("Cannot persist progress for run {}", runId, e);
		} finally {
			if (interrupted) {
				// Sets the flag again, so the harness still sees the stop
				Thread.currentThread().interrupt();
			}
		}
	}
}
