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

import java.lang.reflect.Type;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import org.apache.logging.log4j.CloseableThreadContext;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.ThreadContext;

import com.google.gson.Gson;
import com.google.gson.reflect.TypeToken;

import prerna.auth.User;
import prerna.collaboration.CollaborationAgentTools;
import prerna.collaboration.CollaborationRunMode;
import prerna.collaboration.CollaborationUtils;
import prerna.collaboration.WorkExecutiveEmailRoutine;
import prerna.engine.api.ToolExecutionResult;
import prerna.engine.impl.model.IRoomWriteGuard;
import prerna.engine.impl.model.Room;
import prerna.engine.impl.model.RoomMessageStore;
import prerna.engine.impl.model.message.MessageUtils;
import prerna.engine.impl.model.message.ResponseMessage;
import prerna.engine.impl.model.responses.AskErrorModelEngineResponse;
import prerna.engine.impl.model.responses.AskModelEngineResponse;
import prerna.engine.impl.pipeline.AgentRunOperation;
import prerna.om.ThreadStore;
import prerna.reactor.agent.AgentHarnessResult;
import prerna.reactor.agent.AgentRunContext;
import prerna.reactor.agent.AgentRunTarget;
import prerna.reactor.agent.IToolHook;
import prerna.reactor.agent.config.AgentConfig;
import prerna.reactor.agent.config.SubAgentSpec;
import prerna.reactor.agent.exceptions.AgentCancelledException;
import prerna.reactor.agent.exceptions.AgentInputRequiredException;
import prerna.reactor.agent.mcp.MCPUtility;
import prerna.reactor.agent.mcp.RunMCPToolReactor;
import prerna.reactor.agent.run.AgentRunSteering;
import prerna.reactor.agent.run.DeferredAgentTools;
import prerna.reactor.agent.run.HumanDelegationService;
import prerna.reactor.agent.screenshot.AppScreenshotVerification;
import prerna.reactor.agent.stream.AgentRunStreamService;
import prerna.reactor.agent.stream.AgentStreamItems;
import prerna.reactor.agent.subagent.SubAgentDispatcher;
import prerna.reactor.agent.subagent.SubAgentToolSynthesizer;
import prerna.sablecc2.comm.PixelJobManager;
import prerna.sablecc2.om.GenRowStruct;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.execptions.SemossModelEngineException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.security.SecretRedactor;
import prerna.util.Constants;
import prerna.util.ValueUtils;

/**
 * Tool dispatch utilities for {@link SemossAgentHarness}.
 *
 * <p>
 * Handles parallel execution of one or more tool calls from a single model
 * response, submits results back to the Room, and returns the next model
 * {@link ResponseMessage}.
 */
final class HarnessToolExecutor {

	/** The logger for tool batches. */
	private static final Logger logger = LogManager.getLogger(HarnessToolExecutor.class);

	/** The status a result is saved with when its tool succeeded. */
	private static final String TOOL_STATUS_SUCCESS = "success";
	/** The status a result is saved with when its tool failed. */
	private static final String TOOL_STATUS_ERROR = "error";

	/** Parses arguments sent as JSON text, and writes the rejection JSON. */
	private static final Gson GSON = new Gson();
	/** The type tool arguments are parsed into: a map by argument name. */
	private static final Type TOOL_ARGUMENTS_TYPE = new TypeToken<Map<String, Object>>() {
	}.getType();
	/**
	 * The most characters of a tool's output or error that a live stream event
	 * carries. The room saves the whole result.
	 */
	static final int MAX_LIVE_TOOL_RESULT_CHARS = 12_000;

	/** How often the parallel-batch wait polls for cancellation. */
	private static final long CANCEL_POLL_MS = 100L;

	/** No instances: the class holds only static methods. */
	private HarnessToolExecutor() {
	}

	/**
	 * Executes all tool calls in {@code toolResponse} - single-threaded when there
	 * is one, parallel otherwise - records results on {@code state}, and returns
	 * the next {@link ResponseMessage} from the model, or {@code null} if the Room
	 * produced no follow-up.
	 */
	static ResponseMessage executeToolBatch(ResponseMessage toolResponse, AgentLoopState state,
			Map<String, Object> paramMap, AgentRunContext ctx) {

		// The run's room, and the id of the reply holding the tool calls, which
		// their results are saved under
		Room room = ctx.getRoom();
		String parentMsgId = toolResponse.getMessageId();
		// Only the calls the platform runs: a tool the provider runs itself, such
		// as its web search, already has its result inside the reply
		List<Map<String, Object>> allToolCalls = toolResponse.getToolResponses();
		List<Map<String, Object>> toolCalls = new ArrayList<>();
		for (Map<String, Object> toolCall : allToolCalls) {
			if (MessageUtils.isServerToolCall(toolCall)) {
				continue;
			}
			toolCalls.add(toolCall);
		}
		if (toolCalls.size() < allToolCalls.size()) {
			logger.info("HarnessToolExecutor: skipping {} provider-executed server tool call(s) iter={} room={}",
					allToolCalls.size() - toolCalls.size(), state.getIterations(), room.getId());
		}
		// Nothing for the platform to run: the reply is handed back as it is
		if (toolCalls.isEmpty()) {
			return toolResponse;
		}
		if (Constants.AGENT_APP_BUILDER.equals(ctx.getAgentConfig().getWorkspaceId())
				&& SemossAgentHarness.screenshotToolAvailable(ctx)) {
			for (int i = 0; i < toolCalls.size(); i++) {
				ParsedToolCall call = new ParsedToolCall(toolCalls.get(i));
				ResolvedMcpTool resolved = resolveMcpTool(call);
				String name = resolved == null ? call.rawToolName : resolved.toolName;
				if (AppScreenshotVerification.publishes(name) && (toolCalls.size() != 1
						|| !ctx.getAgentTarget().getProjectId().equals(call.toolParams.get("project"))
						|| !ctx.screenshots().readyToPublish(name))) {
					call.toolCall.put("_previewRequired", true);
					toolCalls.set(i, call.toolCall);
				}
			}
		}
		// A run that starts the managed PPTX workflow on demand starts it at the
		// first call to one of the workflow's tools
		if (state.pptxWorkflow() == null && PptxWorkflow.onDemand(ctx)
				&& toolCalls.stream()
						.anyMatch(c -> Set.of(PptxWorkflow.TOOL, PptxEditSession.TOOL, PptxStructuredEdits.TOOL)
								.contains(new ParsedToolCall(c).rawToolName))) {
			state.startPptxWorkflow(ctx, false);
		}
		// The workflow's tools are each called alone. In a batch with other calls,
		// every call is marked, and executeOneTool answers each with the error
		// instead of running it
		if (state.pptxWorkflow() != null && toolCalls.size() > 1
				&& toolCalls.stream()
						.anyMatch(c -> Set.of(PptxWorkflow.TOOL, PptxEditSession.TOOL, PptxStructuredEdits.TOOL)
								.contains(new ParsedToolCall(c).rawToolName))) {
			for (var call : toolCalls)
				call.put("_pptxBatchError",
						"BuildPptx, PreparePptxEdit and ApplyPptxEdits must each be called alone; no tools in this batch were executed.");
		}
		// Read on the run's thread and passed to each call: a call's stream events
		// and the sub-agents it starts are addressed to this job
		String jobId = ThreadStore.getJobId();
		// The follow-up model response, once the batch's results are saved
		AskModelEngineResponse<?> nextModelResp = null;

		// Per-turn spawn cap - shared across the batch. Only spawn-kind calls
		// decrement.
		int spawnsPerTurnCap = ctx.getAgentConfig().getSpawnPolicy().getMaxSpawnsPerTurn();
		AtomicInteger spawnsRemainingInBatch = new AtomicInteger(spawnsPerTurnCap);

		// An agent can name a result tool, whose output ends the run as its answer
		// with no further model call; a batch that calls it holds no other call
		String resultTool = ctx.getAgentConfig().getResultTool();
		boolean returnsToolResult = resultTool != null
				&& toolCalls.stream().anyMatch(call -> resultTool.equals(new ParsedToolCall(call).rawToolName));
		if (returnsToolResult && toolCalls.size() != 1) {
			throw new IllegalArgumentException("The final result tool " + resultTool + " must be called alone");
		}

		// --- Human-in-the-loop pause: split SMSS_MCP_EXECUTION=ask tools ---
		// Non-ask tools still execute immediately and write their tool results to the
		// room. Only ask tools become AGENT_RUN_ACTION rows and pause the run.
		// a routine run has nobody to approve; its ask tools are refused in
		// executeToolSafely instead
		List<Map<String, Object>> askToolCalls = CollaborationRunMode.isRoutine(room) ? List.of()
				: getAskToolCalls(toolCalls);
		if (!askToolCalls.isEmpty()) {
			// The batch's other calls, which run before the pause
			List<Map<String, Object>> autoToolCalls = new ArrayList<>();
			for (Map<String, Object> toolCall : toolCalls) {
				if (!isAskTool(toolCall)) {
					autoToolCalls.add(toolCall);
				}
			}
			if (!autoToolCalls.isEmpty()) {
				logger.info(
						"HarnessToolExecutor: executing {} non-ask tool(s) before pausing for {} ask tool(s) iter={} room={}",
						autoToolCalls.size(), askToolCalls.size(), state.getIterations(), room.getId());
				executeToolCalls(autoToolCalls, state, paramMap, parentMsgId, ctx, jobId, spawnsRemainingInBatch);
			}
			// Pause: the harness saves the ask calls as pending actions, and the run
			// waits as INPUT_REQUIRED until the user decides on each
			throw new AgentInputRequiredException(parentMsgId, askToolCalls);
		}

		// The result tool runs on this thread. The room saves its output as the
		// tool's result and as the run's final reply, with no model call
		if (returnsToolResult) {
			ParsedToolCall tc = new ParsedToolCall(toolCalls.getFirst());
			ToolExecResult result = executeOneTool(tc, state, state.getIterations(), paramMap, parentMsgId, ctx, jobId,
					spawnsRemainingInBatch);
			// Record the call, and count the batch as one round of the loop
			state.addToolCallRecord(result.record);
			state.incrementIterations();
			// The reply the room saved is its last message: its text is the run's
			// answer, and the loop ends
			ResponseMessage finalResponse = (ResponseMessage) room.getMessages().getLast();
			state.setFinalText(finalResponse.getContent());
			state.setTerminal(true);
			return finalResponse;
		}

		// Run every call and save its result, then count the batch as one round of
		// the loop
		executeToolCalls(toolCalls, state, paramMap, parentMsgId, ctx, jobId, spawnsRemainingInBatch);
		state.incrementIterations();
		// The PPTX workflow checks its repair and turn budgets after each round.
		// Once it has finished, its final text ends the run
		if (state.pptxWorkflow() != null) {
			var workflow = state.pptxWorkflow();
			workflow.afterRound(state.getIterations(), ctx.getMaxTurns());
			if (workflow.isTerminal()) {
				// The final text is saved after the results as a reply the platform wrote,
				// with no model call
				ResponseMessage delivery = ResponseMessage.text(workflow.finalText());
				delivery.setPlatformGenerated(true);
				room.continueAfterToolExecutionResults(new HashMap<>(paramMap), parentMsgId, ctx.getModelEngine(),
						ctx.getInsight(), null, delivery);
				// It is the run's answer, and the loop ends with the reply the room saved
				state.setFinalText(workflow.finalText());
				state.setTerminal(true);
				return (ResponseMessage) room.getMessages().getLast();
			}
		}
		// tool results are stored; prune older tool payloads if the context is near
		// full
		SemossAgentHarness.pruneToolsBeforeContinuation(ctx, parentMsgId);
		// A copy of the model parameters for the follow-up call
		Map<String, Object> nextParams = new HashMap<>(paramMap);
		// With finishing turns set, the call at the turn limit lets the model call
		// no tools, so it answers
		if (ctx.getAgentConfig().getFinishingTurns() > 0 && state.getIterations() >= ctx.getMaxTurns()) {
			nextParams.put("tool_choice", "none");
		}
		// What the person sent while the run worked, when this call can read it
		AgentRunSteering waiting = SemossAgentHarness.waitingMessages(ctx, state);
		// The live stream closes the previous call's text, and the progress shows
		// a model call running
		AgentRunStreamService.get().beginModelCall(ctx.getRunId());
		state.progress().beginModel();
		try {
			try {
				// The follow-up call: the model reads the saved results with the run's
				// status after them, or with what the person sent in its place. The room
				// stays locked for the call
				nextModelResp = waiting == null
						? room.continueAfterToolExecutionResultsWithRuntimeContext(nextParams, parentMsgId,
								ctx.getModelEngine(), ctx.getInsight(), state.systemPrompt(), state.runtimeContext())
						: room.continueAfterToolExecutionResultsWithUserMessages(nextParams, parentMsgId,
								ctx.getModelEngine(), ctx.getInsight(), state.systemPrompt(), waiting);
			} catch (RuntimeException e) {
				// too big for the context: fork with the largest results stubbed and retry once
				AskErrorModelEngineResponse overflow = SemossModelEngineException.contextOverflowError(e);
				// Any other failure goes up to the harness
				if (overflow == null) {
					throw e;
				}
				logger.warn("HarnessToolExecutor: context overflow after tool batch room={} client={} rule={}",
						room.getId(), overflow.getClient(), overflow.getReasonDetail());
				// No result was replaced, so the overflow goes up as it is
				if (SemossAgentHarness.forkOversizedToolResults(ctx, parentMsgId) == 0) {
					throw e;
				}
				// The retry reads the fork, where the largest results are a short note. The
				// fork holds what the person sent, when the first try saved it, so the retry
				// reads no more messages and adds no status
				nextModelResp = room.continueAfterToolExecutionResultsWithRuntimeContext(nextParams, parentMsgId,
						ctx.getModelEngine(), ctx.getInsight(), state.systemPrompt(),
						waiting == null ? state.runtimeContext() : null);
			}
		} finally {
			// The progress shows the model call ended, however it ended
			state.progress().endModel();
		}

		// The room made no model call, as when a call of the batch has no saved
		// result
		if (nextModelResp == null) {
			return null;
		}
		// The reply the follow-up call saved is the room's last message
		Object lastMsg = room.getMessages().getLast();
		if (lastMsg instanceof ResponseMessage) {
			return (ResponseMessage) lastMsg;
		}
		// Anything else gives the harness no next reply
		logger.warn("HarnessToolExecutor: last message after tool batch is not ResponseMessage: {}",
				lastMsg == null ? "null" : lastMsg.getClass().getName());
		return null;
	}

	/**
	 * Runs tool calls and saves each result to the room: a single call on this
	 * thread, several at once on a pool sized to the batch. Waits for all of them
	 * and records each on {@code state} in the order of the calls. In a parallel
	 * batch, a stop while it waits, or a cancel a call's thread threw, such as a
	 * refused room save, throws {@link AgentCancelledException}. Returns the model
	 * response a result's save made, which only the result tool's save does, or
	 * null.
	 */
	private static AskModelEngineResponse<?> executeToolCalls(List<Map<String, Object>> toolCalls, AgentLoopState state,
			Map<String, Object> paramMap, String parentMsgId, AgentRunContext ctx, String jobId,
			AtomicInteger spawnsRemainingInBatch) {
		// The model response a result's save made, if any
		AskModelEngineResponse<?> nextModelResp = null;
		// A single call runs on this thread, with no pool
		if (toolCalls.size() == 1) {
			ParsedToolCall tc = new ParsedToolCall(toolCalls.get(0));
			ToolExecResult r = executeOneTool(tc, state, state.getIterations(), paramMap, parentMsgId, ctx, jobId,
					spawnsRemainingInBatch);
			// Record the call on the run's state
			state.addToolCallRecord(r.record);
			nextModelResp = r.modelResponse;

		} else {
			// Several calls run at once, each on a thread of its own
			logger.info("HarnessToolExecutor: {} tools in parallel iter={} room={}", toolCalls.size(),
					state.getIterations(), ctx.getRoom().getId());
			// The run thread's user, insight, log context and room write check, which
			// each tool thread takes on while it runs its call
			AgentThreadContext parentContext = AgentThreadContext.capture();

			// One thread per call, so every call starts at once. Closing the pool at
			// the end of the block waits for all of its threads to finish
			try (ExecutorService pool = Executors.newFixedThreadPool(toolCalls.size())) {
				// Start each call on the pool, under the run thread's context
				List<CompletableFuture<ToolExecResult>> futures = new ArrayList<>();
				for (Map<String, Object> toolCall : toolCalls) {
					final ParsedToolCall tc = new ParsedToolCall(toolCall);
					futures.add(
							CompletableFuture
									.supplyAsync(
											() -> parentContext
													.call(() -> executeOneTool(tc, state, state.getIterations(),
															paramMap, parentMsgId, ctx, jobId, spawnsRemainingInBatch)),
											pool));
				}
				// Poll instead of allOf().join() so a cancel signal aborts the batch promptly.
				CompletableFuture<Void> all = CompletableFuture.allOf(futures.toArray(new CompletableFuture<?>[0]));
				while (!all.isDone()) {
					// A stop interrupts the run's thread, which ends the batch with a cancel
					if (Thread.currentThread().isInterrupted()) {
						// Each future is marked cancelled. That does not interrupt its thread;
						// closing the pool does, as the exception leaves the block
						for (CompletableFuture<ToolExecResult> f : futures) {
							f.cancel(true);
						}
						throw new AgentCancelledException(
								"Agent run cancelled during parallel tool batch (iter=" + state.getIterations() + ")");
					}
					// Wait up to one poll interval for every call to finish
					try {
						all.get(CANCEL_POLL_MS, TimeUnit.MILLISECONDS);
					} catch (TimeoutException ignored) {
						// keep polling
					} catch (InterruptedException ie) {
						Thread.currentThread().interrupt();
						// loop back to the isInterrupted() branch, which cancels and throws.
					} catch (ExecutionException ignored) {
						// per-future failures are surfaced in the f.get() loop below.
					}
				}
				// Every call has finished. Records are added in the order of the calls,
				// whatever order the tools finished in
				for (CompletableFuture<ToolExecResult> f : futures) {
					// A cancelled future has no result to record
					if (f.isCancelled()) {
						continue;
					}
					try {
						// The call's record joins the run's list, and a model response its save
						// made is kept
						ToolExecResult r = f.get();
						state.addToolCallRecord(r.record);
						if (r.modelResponse != null) {
							nextModelResp = r.modelResponse;
						}
					} catch (InterruptedException ie) {
						// The interrupt is set again, so the harness still sees the stop
						Thread.currentThread().interrupt();
						logger.warn("HarnessToolExecutor: interrupted waiting for tool future");
					} catch (ExecutionException e) {
						// A cancel the call's thread threw, as when a stop refused its room save,
						// ends the run, as it does when a single call runs on the run's thread
						if (e.getCause() instanceof AgentCancelledException cancelled) {
							throw cancelled;
						}
						// Any other failure is logged, and the call has no record
						logger.error("HarnessToolExecutor: tool future threw unexpectedly", e.getCause());
					}
				}
			}
		}
		return nextModelResp;
	}

	/**
	 * Executes one tool call and submits the result to the Room. Safe to call
	 * concurrently: the room saves one result at a time, under its message lock.
	 */
	private static ToolExecResult executeOneTool(ParsedToolCall tc, AgentLoopState state, int currentIter,
			Map<String, Object> paramMap, String parentMsgId, AgentRunContext ctx, String jobId,
			AtomicInteger spawnsRemainingInBatch) {

		logger.info("HarnessToolExecutor: tool start name={} callId={} iter={}", tc.rawToolName, tc.toolCallId,
				currentIter);

		// Pre-tool hooks - observer only; exceptions logged + swallowed.
		List<IToolHook> toolHooks = ctx.getAgentConfig().getToolHooks();
		fireBeforeTool(toolHooks, ctx, tc, currentIter);

		// The tool's item on the live stream moves from queued to running
		Map<String, Object> runningPatch = new LinkedHashMap<>();
		runningPatch.put("status", AgentStreamItems.TOOL_RUNNING);
		AgentRunStreamService.get().publishToolUpdated(jobId, tc.toolCallId, runningPatch);

		// The progress shows the tool running, and its duration is timed from here
		state.progress().beginTool(tc.rawToolName);
		long startMs = System.currentTimeMillis();
		// jobId is captured on the caller's thread (where ThreadStore is valid) and
		// forwarded so subagent dispatch can address the parent's stream queue even
		// when this method runs on a worker thread from the parallel-tool pool.
		ToolExecOutcome outcome;
		try {
			if (Boolean.TRUE.equals(tc.toolCall.get("_previewRequired"))) {
				outcome = new ToolExecOutcome("Publication held. Use the current project ID. "
						+ AppScreenshotVerification.PROMPT, false);
			} else if (state.pptxWorkflow() != null && tc.toolCall.containsKey("_pptxBatchError")) {
				// A workflow tool called with other tools: nothing runs, and the batch
				// error is the result
				outcome = new ToolExecOutcome(String.valueOf(tc.toolCall.get("_pptxBatchError")), false);
			} else if (state.pptxWorkflow() != null && PptxEditSession.TOOL.equals(tc.rawToolName)) {
				// PreparePptxEdit: the workflow returns a snapshot of the deck to edit
				outcome = new ToolExecOutcome(state.pptxWorkflow().prepareEdit(tc.toolParams).toString(), true);
			} else if (state.pptxWorkflow() != null && PptxStructuredEdits.TOOL.equals(tc.rawToolName)) {
				// ApplyPptxEdits applies the edit list, with the round counted from 1;
				// an "incomplete" status is a failed result
				var value = state.pptxWorkflow().applyEdits(tc.toolParams, currentIter + 1);
				outcome = new ToolExecOutcome(value.toString(), !"incomplete".equals(value.optString("status")));
			} else if (state.pptxWorkflow() != null && PptxWorkflow.TOOL.equals(tc.rawToolName)) {
				// BuildPptx runs the generator and checks the saved deck, with the round
				// counted from 1; an "incomplete" status is a failed result
				var value = state.pptxWorkflow().build(tc.toolParams, currentIter + 1);
				outcome = new ToolExecOutcome(value.toString(), !"incomplete".equals(value.optString("status")));
			} else if (state.pptxWorkflow() != null && ("ExecuteNodeCode".equals(tc.rawToolName)
					|| "InspectPptx".equals(tc.rawToolName)
					|| SubAgentToolSynthesizer.isSubAgentTool(tc.rawToolName, ctx.getAgentConfig().getSubagents()))) {
				// Node code, deck inspection and sub-agents are not run while the workflow
				// manages the deck; the model is told to call BuildPptx
				outcome = new ToolExecOutcome(
						"Managed PPTX workflow: save the generator and call BuildPptx. SEMOSS handles validation, and visual review when it is enabled, automatically.",
						false);
			} else {
				// Any other tool runs by its kind
				outcome = executeToolSafely(tc, ctx, paramMap, jobId, spawnsRemainingInBatch);
			}
		} catch (AgentCancelledException cancelEx) {
			// A cancel while the tool ran: the progress and the tool's item show it
			// cancelled, and the cancel goes up to end the run
			state.progress().endTool(tc.rawToolName, tc.toolParams, false, cancelEx.getMessage(),
					System.currentTimeMillis() - startMs);
			publishToolItemTerminal(jobId, tc, AgentStreamItems.TOOL_CANCELLED, null, cancelEx.getMessage(),
					System.currentTimeMillis() - startMs);
			throw cancelEx;
		} catch (IllegalArgumentException invalidEdit) {
			// Only a rejected PPTX edit becomes a result; any other goes up
			if (state.pptxWorkflow() == null
					|| !Set.of(PptxEditSession.TOOL, PptxStructuredEdits.TOOL).contains(tc.rawToolName))
				throw invalidEdit;
			// A rejected plan must be a recoverable tool result with a matching call ID.
			// Let the author correct its arguments without losing the run or saved deck.
			outcome = new ToolExecOutcome("Edit rejected: " + invalidEdit.getMessage(), false);
		}
		// The progress records the tool's end, its result and how long it ran
		long durMs = System.currentTimeMillis() - startMs;
		state.progress().endTool(tc.rawToolName, tc.toolParams, outcome.success, outcome.content, durMs);
		// A UI change not yet seen in a screenshot is remembered for the end of the run
		if (ctx.screenshots() != null) {
			ctx.screenshots().observe(tc.rawToolName, tc.toolParams, outcome.success);
		}

		// Post-tool hooks - fired even on failure so observability survives errors.
		fireAfterTool(toolHooks, ctx, tc, outcome, durMs, currentIter);
		// The result goes to the job's stream, and the tool's item on the live
		// stream ends as completed or failed
		publishToolResult(jobId, tc.toolCallId, tc.rawToolName, outcome.content, durMs, outcome.success);
		publishToolItemTerminal(jobId, tc,
				outcome.success ? AgentStreamItems.TOOL_COMPLETED : AgentStreamItems.TOOL_FAILED,
				outcome.success ? outcome.content : null, outcome.success ? null : outcome.content, durMs);

		logger.info("HarnessToolExecutor: tool end name={} durationMs={} success={}", tc.rawToolName, durMs,
				outcome.success);

		// The call's record for the run's result
		AgentHarnessResult.ToolCallRecord record = new AgentHarnessResult.ToolCallRecord(tc.rawToolName, tc.toolCallId,
				outcome.content, durMs, outcome.success);

		// Pass a fresh copy - Room.appendToolsToParams() mutates the map.
		AskModelEngineResponse<?> modelResp;
		if (tc.rawToolName.equals(ctx.getAgentConfig().getResultTool())) {
			// Persist the tool result and a matching assistant message through Room's
			// existing prebuilt-response path. Coverage and verdict cannot be rewritten by
			// the reviewer.
			modelResp = ctx.getRoom().addToolExecutionResult(tc.toolCallId, tc.rawToolName, outcome.content,
					tc.toolParams, new HashMap<>(paramMap), parentMsgId, ctx.getModelEngine(), ctx.getInsight(),
					outcome.success ? TOOL_STATUS_SUCCESS : TOOL_STATUS_ERROR, ResponseMessage.text(outcome.content));
		} else {
			// Any other tool: the result joins the batch's results in the room, with no
			// model call; executeToolBatch makes one once the batch is done
			ctx.getRoom().addToolExecutionResultWithoutModel(tc.toolCallId, tc.rawToolName, outcome.content,
					tc.toolParams, parentMsgId, ctx.getModelEngine(), ctx.getInsight(),
					outcome.success ? TOOL_STATUS_SUCCESS : TOOL_STATUS_ERROR);
			modelResp = null;
		}

		return new ToolExecResult(record, modelResp);
	}

	/**
	 * Return only the tool calls in the batch with {@code SMSS_MCP_EXECUTION=ask}.
	 * The enriched {@code _meta} is attached by
	 * {@code Room.updateToolResponseMeta()} before this method is called.
	 */
	private static List<Map<String, Object>> getAskToolCalls(List<Map<String, Object>> toolCalls) {
		List<Map<String, Object>> askToolCalls = new ArrayList<>();
		if (toolCalls == null || toolCalls.isEmpty()) {
			return askToolCalls;
		}
		// Keep the calls whose tool waits for the user's approval
		for (Map<String, Object> toolCall : toolCalls) {
			if (isAskTool(toolCall)) {
				askToolCalls.add(toolCall);
			}
		}
		return askToolCalls;
	}

	/**
	 * Whether a tool call's {@code _meta} sets {@code SMSS_MCP_EXECUTION} to ask,
	 * so the user approves the call before it runs.
	 */
	private static boolean isAskTool(Map<String, Object> toolCall) {
		if (toolCall == null || Boolean.TRUE.equals(toolCall.get("_previewRequired"))) {
			return false;
		}
		// The execution mode is in the _meta the room attached to the call
		if (!(toolCall.get("_meta") instanceof Map<?, ?> meta)) {
			return false;
		}
		// Case is ignored, and a call with no mode is not an ask call
		Object execValue = meta.get(MCPUtility.SMSS_MCP_EXECUTION);
		return "ask".equalsIgnoreCase(String.valueOf(execValue));
	}

	/**
	 * Adds a tool-result event for one call to the job's stream output, with the
	 * output cut to {@link #MAX_LIVE_TOOL_RESULT_CHARS}.
	 */
	private static void publishToolResult(String jobId, String toolCallId, String toolName, String output,
			long durationMs, boolean success) {
		// Without a job id or a call id, the event has nowhere to go
		if (jobId == null || jobId.isBlank() || toolCallId == null || toolCallId.isBlank()) {
			return;
		}
		// The event: the call it answers, the tool, its status and duration
		Map<String, Object> data = new LinkedHashMap<>();
		data.put("kind", "tool-result");
		data.put("eventId", "semoss-tool-result-" + toolCallId);
		data.put("toolUseId", toolCallId);
		if (toolName != null && !toolName.isBlank()) {
			data.put("toolName", toolName);
		}
		data.put("status", success ? "completed" : "error");
		data.put("isPartial", false);
		data.put("durationMs", durationMs);
		// The output, cut to the live stream's limit, when there is any
		String content = truncate(output, MAX_LIVE_TOOL_RESULT_CHARS);
		if (content != null && !content.isBlank()) {
			data.put("content", content);
		}
		data.put("timestamp", Instant.now().toString());

		// Sent as a tool stream message on the job's stream output
		Map<String, Object> envelope = new LinkedHashMap<>();
		envelope.put("stream_type", "tool");
		envelope.put("data", data);
		PixelJobManager.getManager().addStreamOut(jobId, envelope);
	}

	/**
	 * Ends a tool's item on the run's live stream with its final status, its output
	 * or its error, each cut to {@link #MAX_LIVE_TOOL_RESULT_CHARS}, and how long
	 * it ran. Secrets in an error are redacted before it is sent.
	 */
	private static void publishToolItemTerminal(String runId, ParsedToolCall tc, String status, String output,
			String error, long durationMs) {
		// Without a run id or a call id, there is no item to end
		if (runId == null || runId.isBlank() || tc.toolCallId == null || tc.toolCallId.isBlank()) {
			return;
		}
		// The item as the stream showed it when queued, with its final status
		Map<String, Object> meta = ValueUtils.toStringKeyMap(tc.toolCall.get("_meta"));
		Object title = tc.toolCall.get("title");
		Map<String, Object> item = AgentStreamItems.toolItem(tc.toolCallId, tc.rawToolName,
				title != null ? title.toString() : null, tc.toolParams, meta, status);
		// The output of a tool that succeeded, cut to the live stream's limit
		String boundedOutput = truncate(output, MAX_LIVE_TOOL_RESULT_CHARS);
		if (boundedOutput != null && !boundedOutput.isBlank()) {
			item.put("output", boundedOutput);
		}
		// The error of a tool that failed, with secrets redacted, cut the same way
		String boundedError = truncate(SecretRedactor.redactError(error), MAX_LIVE_TOOL_RESULT_CHARS);
		if (boundedError != null && !boundedError.isBlank()) {
			item.put("error", boundedError);
		}
		// How long it ran; the item is then published as ended
		item.put("durationMs", durationMs);
		AgentRunStreamService.get().publishToolCompleted(runId, item);
	}

	/** Cuts a value to {@code maxChars} and notes the cut; null stays null. */
	private static String truncate(String value, int maxChars) {
		if (value == null || value.length() <= maxChars) {
			return value;
		}
		return value.substring(0, maxChars) + "\n... [truncated for live stream]";
	}

	// Fire all configured pre-tool hooks. Each hook is isolated so a thrower does
	// not skip the remaining hooks or abort the tool dispatch.
	/** Calls each hook's beforeTool, with a copy of the call's arguments. */
	private static void fireBeforeTool(List<IToolHook> hooks, AgentRunContext ctx, ParsedToolCall tc, int currentIter) {
		if (hooks == null || hooks.isEmpty()) {
			return;
		}
		for (IToolHook hook : hooks) {
			try {
				// A copy of the arguments, so the hook does not change the call's own map
				hook.beforeTool(ctx, tc.rawToolName, tc.toolCallId, new HashMap<>(tc.toolParams), currentIter);
			} catch (Throwable t) {
				// A hook that throws is logged; the other hooks and the tool still run
				logger.warn("HarnessToolExecutor: tool hook {}#beforeTool threw for tool '{}': {}",
						hook.getClass().getSimpleName(), tc.rawToolName, t.toString());
			}
		}
	}

	// Mirror of fireBeforeTool for the post-dispatch phase.
	/** Calls each hook's afterTool with the call's result and duration. */
	private static void fireAfterTool(List<IToolHook> hooks, AgentRunContext ctx, ParsedToolCall tc,
			ToolExecOutcome outcome, long durMs, int currentIter) {
		if (hooks == null || hooks.isEmpty()) {
			return;
		}
		for (IToolHook hook : hooks) {
			try {
				// A copy of the arguments, with the result, the duration and the round
				hook.afterTool(ctx, tc.rawToolName, tc.toolCallId, new HashMap<>(tc.toolParams), outcome.content, durMs,
						outcome.success, currentIter);
			} catch (Throwable t) {
				// A hook that throws is logged; the other hooks still run
				logger.warn("HarnessToolExecutor: tool hook {}#afterTool threw for tool '{}': {}",
						hook.getClass().getSimpleName(), tc.rawToolName, t.toString());
			}
		}
	}

	/**
	 * Why a Digital Twin may not run a tool, or null when it may. A twin is a guest
	 * in the chat of whoever asks it, working from instructions someone else wrote.
	 * Listed or not, it runs none of the asker's Collaboration tools and no person
	 * lookup, and it starts no sub-agent, which would be handed those tools in its
	 * place. Only the root of its owner's own chat can change its shared files.
	 */
	static String twinRefusal(AgentRunContext ctx, String toolName) {
		// Only a Digital Twin's run refuses tools here
		AgentConfig config = ctx.getAgentConfig();
		if (config == null || !config.isDigitalTwin() || toolName == null) {
			return null;
		}
		// The twin's file tools, in its owner's own chat with it and at the root
		// run rather than in a sub-agent, are the Collaboration tools it may run
		boolean ownFileTool = CollaborationAgentTools.isTwinFileTool(toolName) && config.isDigitalTwinOwnChat()
				&& CollaborationRunMode.isChat(ctx.getRoom())
				&& ctx.getSpawnDepth() == AgentRunContext.ROOT_SPAWN_DEPTH;
		// Refused: the person lookup, every sub-agent tool, and in a Collaboration
		// room each Collaboration tool other than those file tools
		boolean refused = HumanDelegationService.FIND_PERSON_TOOL_NAME.equals(toolName)
				|| SubAgentToolSynthesizer.isSubAgentTool(toolName, config.getSubagents())
				// outside Collaboration the name belongs to whatever toolbox the twin was given
				|| (CollaborationAgentTools.appliesTo(ctx.getRoom()) && CollaborationAgentTools.isTool(toolName)
						&& !ownFileTool);
		// The refusal is the result the model reads
		return refused ? toolName + " is not available in a chat with a persona. Nothing was run. Do not retry it."
				: null;
	}

	/**
	 * Runs one tool call and returns its result, or the reason the run may not make
	 * it. The checks run in this order: what a Digital Twin, a scheduled routine or
	 * a Collaboration chat may not run, deferred tool loading, the person lookup,
	 * Collaboration tools, sub-agent tools, the workspace's tool policy, the
	 * platform's default tools, and last the MCP tools of engines and projects. A
	 * refusal comes back as a failed result the model reads, and so does a failure
	 * of a sub-agent, default or MCP tool.
	 */
	private static ToolExecOutcome executeToolSafely(ParsedToolCall tc, AgentRunContext ctx,
			Map<String, Object> paramMap, String parentJobId, AtomicInteger spawnsRemainingInBatch) {
		// A tool a Digital Twin may not run: nothing runs, the refusal is the result
		String twinRefusal = twinRefusal(ctx, tc.rawToolName);
		if (twinRefusal != null) {
			return new ToolExecOutcome(twinRefusal, false);
		}
		if (!WorkExecutiveEmailRoutine.allowsTool(ctx.getRoom(), tc.rawToolName)) {
			return new ToolExecOutcome("This tool is unavailable in this room. Nothing was run.", false);
		}
		// A scheduled routine has nobody to approve an ask tool, so it is refused
		if (CollaborationRunMode.isRoutine(ctx.getRoom()) && isAskTool(tc.toolCall)) {
			return new ToolExecOutcome(
					tc.rawToolName + " needs the owner's approval, and this scheduled routine runs "
							+ "without them. Nothing was run. Do not retry it; your answer is delivered to the owner.",
					false);
		}
		// listed or not, a routine never changes memories
		if (CollaborationRunMode.isRoutine(ctx.getRoom()) && CollaborationAgentTools.writesMemory(tc.rawToolName)) {
			return new ToolExecOutcome(tc.rawToolName + " is not available in a scheduled routine; it reads memories "
					+ "but cannot change them. Nothing was run. Do not retry it.", false);
		}
		// a chat writes email in the editor; only a routine saves drafts directly
		if (!CollaborationRunMode.isRoutine(ctx.getRoom()) && CollaborationAgentTools.appliesTo(ctx.getRoom())
				&& CollaborationAgentTools.routineOnly(tc.rawToolName)) {
			return new ToolExecOutcome(tc.rawToolName + " is only for scheduled routines. Write the email with "
					+ "ComposeEmail instead. Nothing was run.", false);
		}
		// another chat's history and files: the root run of the owner's main assistant chat only
		if (CollaborationAgentTools.isChatHistoryTool(tc.rawToolName) && CollaborationAgentTools.appliesTo(ctx.getRoom())
				&& (ctx.getSpawnDepth() != AgentRunContext.ROOT_SPAWN_DEPTH || !CollaborationUtils
						.isMainTwinChat(ctx.getRoom(), ctx.getAgentConfig().getWorkspaceId()))) {
			return new ToolExecOutcome(tc.rawToolName + " is only available in the owner's main assistant chat. "
					+ "Nothing was run. Do not retry it.", false);
		}
		// SearchTools and LoadTools find and load the room's deferred tools, whose
		// schemas the model gets on its next call
		if (DeferredAgentTools.isControlTool(tc.rawToolName)) {
			ToolExecutionResult result = DeferredAgentTools.execute(tc.rawToolName, tc.toolParams, ctx.getRoom(),
					paramMap);
			return new ToolExecOutcome(result.isSuccess() ? String.valueOf(result.getOutput()) : result.getError(),
					result.isSuccess());
		}

		// 1. Subagent tools - named alias OR built-in spawn/check/wait - short-circuit
		// the MCP pipeline. The dispatcher returns a JSON string suitable for handing
		// straight back to the model.
		java.util.List<SubAgentSpec> specs = ctx.getAgentConfig().getSubagents();
		// FindPerson searches the user's contacts, directory and the platform's
		// accounts for people to delegate to
		if (HumanDelegationService.FIND_PERSON_TOOL_NAME.equals(tc.rawToolName)) {
			ToolExecutionResult result = HumanDelegationService.findPersonFromTool(ctx.getInsight(), ctx.getRoom(),
					tc.toolParams);
			return new ToolExecOutcome(result.isSuccess() ? String.valueOf(result.getOutput()) : result.getError(),
					result.isSuccess());
		}
		// A Collaboration tool in a Collaboration room runs its reactor as the
		// room's user
		if (CollaborationAgentTools.appliesTo(ctx.getRoom()) && CollaborationAgentTools.isTool(tc.rawToolName)) {
			// Approved changes run in the decision handler. A missing or stale tool
			// definition must never run one here.
			if (CollaborationAgentTools.isTwinFileTool(tc.rawToolName)) {
				return new ToolExecOutcome("The file change needs a separate approval from the persona's owner.", false);
			}
			// The run's input is passed for the email references selected for this run
			ToolExecutionResult result = CollaborationAgentTools.execute(tc.rawToolName, tc.toolParams,
					ctx.getInsight(), ctx.getInput());
			String output = result.isSuccess() ? String.valueOf(result.getOutput()) : result.getError();
			// Media in a successful result is saved to the room and referenced instead
			if (result.isSuccess()) {
				output = MCPUtility.externalizeToolResultMedia(output, ctx.getRoom());
			}
			return new ToolExecOutcome(output, result.isSuccess());
		}
		// Sub-agent tools start, check on, or wait for a child run
		if (SubAgentToolSynthesizer.isSubAgentTool(tc.rawToolName, specs)) {
			try {
				String result = dispatchSubAgentTool(tc.rawToolName, tc.toolParams, ctx, specs, parentJobId,
						spawnsRemainingInBatch);
				return new ToolExecOutcome(result, true);
			} catch (AgentCancelledException e) {
				// A cancel ends the run instead of becoming a result
				throw e;
			} catch (Exception e) {
				// Any other failure is a failed result the model reads
				String msg = "Tool execution error: " + e.getMessage();
				logger.warn("HarnessToolExecutor: subagent tool '{}' failed: {}", tc.rawToolName, e.getMessage(), e);
				return new ToolExecOutcome(msg, false);
			}
		}

		// A tool the workspace disabled, or a default tool of an agent that does
		// not use the default tools, is refused
		ToolExecutionResult policyDenial = PlatformAgentTools.policyDenialResult(tc.rawToolName, ctx);
		if (policyDenial != null) {
			logger.warn("HarnessToolExecutor: denied default tool workspaceId={} roomId={} callId={} toolName={}",
					ctx.getAgentConfig().getWorkspaceId(), ctx.getRoom().getId(), tc.toolCallId, tc.rawToolName);
			String error = policyDenial.getError();
			return new ToolExecOutcome(error != null ? error : String.valueOf(policyDenial.getOutput()), false);
		}

		// 2. Platform default agent tools. These are not backed by room/workspace MCP
		// metadata, so resolve them by the default tool registry before the MCP path.
		if (PlatformAgentTools.isDefaultTool(tc.rawToolName)) {
			try {
				ToolExecutionResult result = PlatformAgentTools.executeDefaultToolResult(tc.rawToolName, tc.toolParams,
						ctx);
				// A failed tool's error, when it has one, is the result in place of output
				String output = result.getOutput() != null ? result.getOutput().toString() : "";
				if (!result.isSuccess() && result.getError() != null && !result.getError().isBlank()) {
					output = result.getError();
				}
				return new ToolExecOutcome(output, result.isSuccess());
			} catch (AgentCancelledException e) {
				// A cancel ends the run instead of becoming a result
				throw e;
			} catch (Exception e) {
				// Any other failure is a failed result the model reads
				String msg = "Tool execution error: " + e.getMessage();
				logger.warn("HarnessToolExecutor: platform default tool '{}' failed: {}", tc.rawToolName,
						e.getMessage(), e);
				return new ToolExecOutcome(msg, false);
			}
		}

		// 3. Normal MCP tool path. Prefer Room-enriched metadata so shortened
		// provider-facing names still resolve; fall back to an engine id at the
		// start of the called name.
		ResolvedMcpTool resolved = resolveMcpTool(tc);
		// Neither the _meta nor the name gives an engine or project id
		if (resolved == null) {
			// AgentEffectivenessCalculator counts the "cannot resolve engine/project id"
			// wording
			String msg = "Tool execution error: cannot resolve engine/project id from tool name '" + tc.rawToolName
					+ "'. No tool has that name; call it again with the name exactly as your tool list spells it.";
			logger.warn("HarnessToolExecutor: {}", msg);
			return new ToolExecOutcome(msg, false);
		}
		// Runs the tool; output starting with the error prefix is a failed result
		try {
			String result = callMcpToolViaReactor(resolved.toolName, resolved.engineId, tc.toolParams, ctx);
			boolean success = result == null || !result.startsWith("Tool execution error:");
			return new ToolExecOutcome(result, success);
		} catch (Exception e) {
			// Anything the call throws is a failed result the model reads
			String msg = "Tool execution error: " + e.getMessage();
			logger.warn("HarnessToolExecutor: uncaught exception from tool '{}': {}", tc.rawToolName, e.getMessage(),
					e);
			return new ToolExecOutcome(msg, false);
		}
	}

	/**
	 * Finds the engine or project an MCP tool call goes to, and the tool's own name
	 * there: from the {@code _meta} the room attached to the call, or else from an
	 * engine id at the start of the called name. Returns null when neither gives an
	 * id.
	 */
	private static ResolvedMcpTool resolveMcpTool(ParsedToolCall tc) {
		// The _meta the room attached to the call names the engine or project
		Map<String, Object> meta = ValueUtils.toStringKeyMap(tc.toolCall.get("_meta"));

		String engineId = getString(meta, MCPUtility.SMSS_ENGINE_ID);
		if (engineId == null) {
			engineId = getString(meta, MCPUtility.SMSS_PROJECT_ID);
		}
		// Else the called name can start with the engine's id
		String[] parsed = MCPUtility.parseEngineIdFromFunctionName(tc.rawToolName);
		if (engineId == null && parsed != null) {
			engineId = parsed[0];
		}
		// No id at all: the call cannot be routed
		if (engineId == null) {
			return null;
		}

		// The tool's own name: from _meta, from the call's original_name, from the
		// name after the id prefix, or else the name the model called
		String toolName = getString(meta, MCPUtility.SMSS_ORIGINAL_TOOL_NAME);
		if (toolName == null) {
			toolName = getString(tc.toolCall, "original_name");
		}
		if (toolName == null) {
			toolName = parsed != null ? parsed[1] : tc.rawToolName;
		}

		return new ResolvedMcpTool(engineId, toolName);
	}

	/** A map's value as trimmed text, or null when it is missing or blank. */
	private static String getString(Map<String, Object> map, String key) {
		if (map == null || key == null) {
			return null;
		}
		Object value = map.get(key);
		if (value == null) {
			return null;
		}
		String str = value.toString().trim();
		return str.isEmpty() ? null : str;
	}

	/**
	 * Route a synthesized subagent tool call to {@link SubAgentDispatcher}.
	 * Built-in tools are matched by name; named subagent tools resolve to the
	 * matching {@link SubAgentSpec}.
	 */
	private static String dispatchSubAgentTool(String rawToolName, Map<String, Object> params, AgentRunContext ctx,
			java.util.List<SubAgentSpec> specs, String parentJobId, AtomicInteger spawnsRemainingInBatch) {
		// The run's room and agent, which a child run starts from
		Room parentRoom = ctx.getRoom();
		AgentRunTarget parentTarget = ctx.getAgentTarget();
		// Do not read instructions back from the live room here. SemossAgentHarness
		// temporarily replaces them with its fully composed runtime prompt while tools
		// run.
		String parentAuthoredSystemPrompt = ctx.getAgentConfig().getAuthoredPrompt();
		// SpawnSubAgent starts an unnamed child, if the turn's spawn budget allows
		if (SubAgentToolSynthesizer.TOOL_SPAWN_SUBAGENT.equals(rawToolName)) {
			// The budget is used up: the model reads the rejection instead
			if (!claimSpawnSlot(spawnsRemainingInBatch, ctx, rawToolName)) {
				return perTurnRejectedJson(ctx);
			}
			return SubAgentDispatcher.spawnAnonymous(params, parentRoom, ctx.getInsight(), parentJobId,
					parentAuthoredSystemPrompt, parentTarget);
		}
		// CheckSubAgentStatus reports a child's status without waiting
		if (SubAgentToolSynthesizer.TOOL_CHECK_SUBAGENT.equals(rawToolName)) {
			Object jobIdObj = params == null ? null : params.get("jobId");
			return SubAgentDispatcher.check(jobIdObj == null ? null : String.valueOf(jobIdObj), ctx.getInsight());
		}
		// WaitForSubAgent waits up to timeoutSec seconds for a child to end
		if (SubAgentToolSynthesizer.TOOL_WAIT_SUBAGENT.equals(rawToolName)) {
			Object jobIdObj = params == null ? null : params.get("jobId");
			Object timeoutObj = params == null ? null : params.get("timeoutSec");
			// The model's timeout, as a number or as text, else the default
			int timeoutSec = SubAgentDispatcher.DEFAULT_WAIT_TIMEOUT_SEC;
			if (timeoutObj instanceof Number) {
				timeoutSec = ((Number) timeoutObj).intValue();
			} else if (timeoutObj instanceof String) {
				try {
					timeoutSec = Integer.parseInt(((String) timeoutObj).trim());
				} catch (NumberFormatException ignored) {
					/* keep default */ }
			}
			return SubAgentDispatcher.wait(jobIdObj == null ? null : String.valueOf(jobIdObj), ctx.getInsight(),
					timeoutSec);
		}
		// Named subagent tool - look up the spec and spawn.
		SubAgentSpec spec = SubAgentToolSynthesizer.findSpec(specs, rawToolName);
		// The name passed isSubAgentTool, yet no spec has it
		if (spec == null) {
			throw new IllegalStateException("Tool '" + rawToolName + "' classified as subagent but no matching spec");
		}
		// A named spawn takes a slot from the same per-turn budget
		if (!claimSpawnSlot(spawnsRemainingInBatch, ctx, rawToolName)) {
			return perTurnRejectedJson(ctx);
		}
		return SubAgentDispatcher.spawnNamed(spec, params, parentRoom, ctx.getInsight(), parentJobId,
				parentAuthoredSystemPrompt, parentTarget);
	}

	/** Atomic claim against the per-turn spawn budget; restores on miss. */
	private static boolean claimSpawnSlot(AtomicInteger budget, AgentRunContext ctx, String toolName) {
		// No budget: every spawn may go ahead
		if (budget == null) {
			return true;
		}
		// Takes a slot atomically, since parallel tool threads share the budget; a
		// slot taken past zero is given back and the spawn refused
		if (budget.decrementAndGet() < 0) {
			budget.incrementAndGet();
			logger.warn("HarnessToolExecutor: per-turn spawn cap reached ({}). Rejecting subagent tool '{}'.",
					ctx.getAgentConfig().getSpawnPolicy().getMaxSpawnsPerTurn(), toolName);
			return false;
		}
		return true;
	}

	/**
	 * The JSON the model reads when a spawn is refused because the turn's spawn
	 * budget is used up: an error code, what to do instead, and the cap.
	 */
	private static String perTurnRejectedJson(AgentRunContext ctx) {
		int cap = ctx.getAgentConfig().getSpawnPolicy().getMaxSpawnsPerTurn();
		Map<String, Object> err = new HashMap<>();
		err.put("error", "spawn_rejected_per_turn_cap");
		err.put("message",
				"Spawn rejected: this turn already has " + cap + " subagent spawn(s) in flight, "
						+ "which matches the configured maxSpawnsPerTurn. Wait for the current children to "
						+ "complete (call WaitForSubAgent) before spawning more, or split the work across "
						+ "multiple turns.");
		err.put("maxSpawnsPerTurn", cap);
		return GSON.toJson(err);
	}

	/**
	 * Runs an MCP tool of an engine or project through {@link RunMCPToolReactor}
	 * for the run's insight, and returns its output with any inline media saved to
	 * the room and referenced instead. A failure comes back as text starting with
	 * "Tool execution error:", which executeToolSafely counts as failed.
	 */
	private static String callMcpToolViaReactor(String rawToolName, String engineId, Map<String, Object> params,
			AgentRunContext ctx) {
		try {
			// The reactor is set up by hand and runs for the run's insight and user
			RunMCPToolReactor reactor = new RunMCPToolReactor();
			reactor.In();
			reactor.setInsight(ctx.getInsight());

			// The engine or project that holds the tool
			GenRowStruct engineGrs = new GenRowStruct();
			engineGrs.add(new NounMetadata(engineId, PixelDataType.CONST_STRING));
			reactor.getNounStore().addNoun(ReactorKeysEnum.ENGINE.getKey(), engineGrs);

			// The tool's name on it
			GenRowStruct functionGrs = new GenRowStruct();
			functionGrs.add(new NounMetadata(rawToolName, PixelDataType.CONST_STRING));
			reactor.getNounStore().addNoun(ReactorKeysEnum.FUNCTION.getKey(), functionGrs);

			// Always attach paramValues, an empty map when the model sent no args, so
			// a no-arg tool (ListSkill, TodoRead, ...) gets an empty map rather than
			// none.
			GenRowStruct paramGrs = new GenRowStruct();
			paramGrs.add(
					new NounMetadata(params != null ? params : java.util.Collections.emptyMap(), PixelDataType.MAP));
			reactor.getNounStore().addNoun(ReactorKeysEnum.PARAM_VALUES_MAP.getKey(), paramGrs);

			// Run the tool; its output becomes text, with inline media saved to the room
			// and referenced instead
			NounMetadata result = reactor.execute();
			String output = result != null && result.getValue() != null ? result.getValue().toString() : "";
			return MCPUtility.externalizeToolResultMedia(output, ctx.getRoom());
		} catch (Exception e) {
			// Any failure is returned as text with the error prefix
			return "Tool execution error: " + e.getMessage();
		}
	}

	// Internal value types

	/**
	 * Carries request-scoped state into parallel tool threads: the Log4j MDC, so a
	 * tool's log lines carry the run's keys; the ThreadStore user, insight and job
	 * the tool runs under; and the run's room write check, so a tool that finishes
	 * after a stop does not write the room.
	 */
	private static final class AgentThreadContext {
		/** The run thread's Log4j context, so a tool's log lines carry its keys. */
		private final Map<String, String> log4jContext;
		/** The id of the run's insight. */
		private final String insightId;
		/** The run thread's session id. */
		private final String sessionId;
		/** The run thread's route id. */
		private final String routeId;
		/** The run thread's job id. */
		private final String jobId;
		/** The user the run acts for. */
		private final User user;
		/** The run thread's local host name. */
		private final String localHostname;
		/** The run thread's local protocol. */
		private final String localProtocol;
		/** The run thread's local port. */
		private final Integer localPort;
		/** The agent whose run is open on the run's thread, or null. */
		private final String agentId;
		/** The run's room write check, or null when the run thread has none. */
		private final IRoomWriteGuard roomWriteGuard;

		/** Holds the state {@link #capture()} reads. */
		private AgentThreadContext(Map<String, String> log4jContext, String insightId, String sessionId, String routeId,
				String jobId, User user, String localHostname, String localProtocol, Integer localPort,
				String agentId, IRoomWriteGuard roomWriteGuard) {
			this.log4jContext = log4jContext;
			this.insightId = insightId;
			this.sessionId = sessionId;
			this.routeId = routeId;
			this.jobId = jobId;
			this.user = user;
			this.localHostname = localHostname;
			this.localProtocol = localProtocol;
			this.localPort = localPort;
			this.agentId = agentId;
			this.roomWriteGuard = roomWriteGuard;
		}

		/** Reads the calling thread's state; it is called on the run's thread. */
		private static AgentThreadContext capture() {
			// Runs on the run's thread, so it reads that thread's state, including
			// the run's room write check
			return new AgentThreadContext(new HashMap<>(ThreadContext.getImmutableContext()),
					ThreadStore.getInsightId(), ThreadStore.getSessionId(), ThreadStore.getRouteId(),
					ThreadStore.getJobId(), ThreadStore.getUser(), ThreadStore.getLocalHostname(),
					ThreadStore.getLocalProtocol(), ThreadStore.getLocalPort(), AgentRunOperation.runningAgent(),
					RoomMessageStore.getWriteGuard());
		}

		/**
		 * Runs a task on the calling thread, a tool thread, with the captured state in
		 * place, and clears that state when the task ends.
		 */
		private <T> T call(Supplier<T> task) {
			try (var ignored = CloseableThreadContext.putAll(log4jContext);
					AgentRunOperation run = agentId == null ? null : AgentRunOperation.begin(agentId)) {
				ThreadStore.setInsightId(insightId);
				ThreadStore.setSessionId(sessionId);
				ThreadStore.setRouteId(routeId);
				ThreadStore.setJobId(jobId);
				ThreadStore.setUser(user);
				ThreadStore.setLocalHostname(localHostname);
				ThreadStore.setLocalProtocol(localProtocol);
				ThreadStore.setLocalPort(localPort);
				// The tool thread checks the run's room the same way the run's thread
				// does, so a tool that finishes after a stop does not write it
				RoomMessageStore.setWriteGuard(roomWriteGuard);
				return task.get();
			} finally {
				// The pool thread can run another task next, without this run's check
				RoomMessageStore.setWriteGuard(null);
				ThreadStore.remove();
			}
		}
	}

	/**
	 * One tool call of the model's, read into its id, its tool's name and its
	 * arguments. SemossAgentHarness reads calls this way too, for the live stream.
	 */
	static final class ParsedToolCall {
		/** The call's id, which its result names. */
		final String toolCallId;
		/** The tool's name as the model called it. */
		final String rawToolName;
		/** The call's arguments; empty when there are none or they do not parse. */
		final Map<String, Object> toolParams;
		/** A copy of the call's map, as the reply holds it. */
		final Map<String, Object> toolCall;

		/** Reads one tool call map from a model reply. */
		ParsedToolCall(Map<String, Object> toolCall) {
			// Its own copy of the call's map
			this.toolCall = toolCall != null ? new HashMap<>(toolCall) : new HashMap<>();
			// The call's id and the tool's name, as text
			this.toolCallId = String.valueOf(toolCall.get("id"));
			this.rawToolName = String.valueOf(toolCall.get("name"));
			// Providers vary: some send "input" as a Map, others send "arguments", as
			// a Map or as a JSON-encoded String. Mirror the parsing in
			// AskToolModelEngineResponse so we don't drop string-encoded payloads.
			Object argsObj = toolCall.get("arguments");
			if (argsObj == null) {
				argsObj = toolCall.get("input");
			}
			Map<String, Object> parsed = null;
			if (argsObj == null) {
				// No arguments: an empty map
				parsed = new HashMap<>();
			} else if (argsObj instanceof Map<?, ?>) {
				// Arguments already sent as a map
				parsed = ValueUtils.toStringKeyMap(argsObj);
			} else {
				// Arguments sent as JSON text; text that does not parse is logged
				String json = argsObj.toString();
				try {
					parsed = GSON.fromJson(json, TOOL_ARGUMENTS_TYPE);
				} catch (Exception e) {
					logger.warn("HarnessToolExecutor: failed to parse tool arguments JSON for tool '{}': {}",
							this.rawToolName, e.getMessage());
				}
			}
			// Never null: no arguments or a failed parse give an empty map
			this.toolParams = parsed != null ? parsed : new HashMap<>();
		}
	}

	/**
	 * What one tool call leaves: its record for the run's result, and the model
	 * response its save made, if any.
	 */
	static final class ToolExecResult {
		/** The call's tool, id, output, duration and success. */
		final AgentHarnessResult.ToolCallRecord record;
		/**
		 * The model response the result's save made; only the result tool's save makes
		 * one, so it is null for any other tool.
		 */
		final AskModelEngineResponse<?> modelResponse;

		/** Pairs a call's record with the model response its save made. */
		ToolExecResult(AgentHarnessResult.ToolCallRecord record, AskModelEngineResponse<?> modelResponse) {
			this.record = record;
			this.modelResponse = modelResponse;
		}
	}

	/** A tool call's result text and whether the tool succeeded. */
	private static final class ToolExecOutcome {
		/** The result the model reads: the output, an error or a refusal. */
		final String content;
		/** Whether the tool succeeded; false for an error or a refusal. */
		final boolean success;

		/** Pairs a result with whether the tool succeeded. */
		ToolExecOutcome(String content, boolean success) {
			this.content = content;
			this.success = success;
		}
	}

	/**
	 * The engine or project an MCP tool call goes to, and the tool's name there.
	 */
	private static final class ResolvedMcpTool {
		/** The id of the engine or project that holds the tool. */
		final String engineId;
		/** The tool's name on that engine or project. */
		final String toolName;

		/** Pairs an engine or project id with a tool name. */
		ResolvedMcpTool(String engineId, String toolName) {
			this.engineId = engineId;
			this.toolName = toolName;
		}
	}
}
