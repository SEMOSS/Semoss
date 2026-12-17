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

import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import prerna.auth.User;
import prerna.collaboration.BrainProfileUtils;
import prerna.collaboration.BrainThreadBrief;
import prerna.collaboration.BrainTopicBrief;
import prerna.collaboration.CollaborationDriveFiles;
import prerna.collaboration.CollaborationUtils;
import prerna.engine.impl.model.Room;
import prerna.reactor.agent.AgentHarnessResult;
import prerna.util.RuntimeTimeContext;

/**
 * Mutable state bag for one agent run inside {@link SemossAgentHarness}.
 *
 * <p>Tracks iteration progress, reflection rounds, elapsed time, and the accumulating
 * tool-call record.
 *
 * <p>Not thread-safe - owned and mutated exclusively by the harness's main execution thread.
 * Tool call records are added from the main thread after all parallel futures complete.
 */
public final class AgentLoopState {

    /** Counts completed tool-call rounds (not reflection rounds). */
    private int iterations = 0;
    /** The run's managed PPTX workflow, or null when it has none. */
    private PptxWorkflow pptxWorkflow;
    /** The system prompt every model call of the run sends, read once. */
    private String systemPrompt;
    /** The zone the runtime note gives the time in, or null for no time. */
    private ZoneId currentTimeZone;
    // the owner's own collaboration chat at the root of the run: its topics ride in the runtime note
    /** The owner of the run's own collaboration chat, or null. */
    private User topicUser;
    /** The owner's own collaboration chat the run is in, or null. */
    private Room topicRoom;
    // and its email threads: their new emails on the run's first note, a line per thread after
    /** The brief of the chat's email threads, or null. */
    private BrainThreadBrief.Brief threadBrief;
    // and its copies of OneDrive files: the ones that changed there, on the first note after they were compared
    /** The check of the chat's copied drive files, or null. */
    private CollaborationDriveFiles.Check driveFiles;
    /**
     * The run's progress record. Until {@link #initializeProgress} replaces
     * it, a stand-in with no run id, which publishes nothing.
     */
    private AgentRunProgress progress = new AgentRunProgress(30, 0, System::nanoTime);

    /**
     * Readies the state for the run's loop: the progress record, the round
     * count, the system prompt, the time zone, the notes of the owner's own
     * collaboration chat and the PPTX workflow.
     */
    void initializeProgress(prerna.reactor.agent.AgentRunContext ctx) {
        // The progress record; a resume restores the one the run's row saved
        progress = AgentRunProgress.start(ctx);
        // The round count goes on from the saved progress
        iterations = progress.completedTurns();
        // Freeze the composed instructions for this run. Dynamic status travels at the conversation tail.
        systemPrompt = ctx.getRoom() == null ? null : ctx.getRoom().getSystemPromptForModel();
        // The time zone for the runtime note, set only when the agent asks for
        // the current time
        currentTimeZone = null;
        if (ctx.getAgentConfig().includeCurrentTime()) {
            User user = ctx.getInsight() == null ? null : ctx.getInsight().getUser();
            // A collaboration room uses the person's profile zone, any other room
            // the zone of the person's account
            currentTimeZone = CollaborationUtils.isCollaborationRoom(ctx.getRoom())
                    ? BrainProfileUtils.timeZone(user)
                    : RuntimeTimeContext.resolveZone(null, user == null ? null : user.getZoneId());
        }
        // The owner's own collaboration chat, in a root run with no PPTX
        // workflow, adds its work item, topics, email threads and drive files to
        // the note
        User runUser = ctx.getInsight() == null ? null : ctx.getInsight().getUser();
        if (CollaborationUtils.isAssistantRoom(ctx.getRoom()) && runUser != null
                && ctx.getSpawnDepth() == prerna.reactor.agent.AgentRunContext.ROOT_SPAWN_DEPTH
                && !ctx.getAgentConfig().hasPptxWorkflow()) {
            topicUser = runUser;
            topicRoom = ctx.getRoom();
            // The email threads' brief, after their latest mail is pulled
            threadBrief = BrainThreadBrief.prepare(runUser, ctx.getRoom());
            // a run picked up after an approval compared them before it paused
            driveFiles = ctx.isResumeMode() ? null : CollaborationDriveFiles.prepare(runUser, ctx.getRoom());
        }
        // An agent with a managed PPTX workflow starts it, restored on a resume
        if (ctx.getAgentConfig().hasPptxWorkflow()) {
            startPptxWorkflow(ctx, ctx.isResumeMode());
        } else if (ctx.isResumeMode() && PptxWorkflow.onDemand(ctx) && PptxWorkflow.started(ctx)) {
            // A resume restores the on-demand workflow the run started before it
            // paused
            startPptxWorkflow(ctx, true);
        }
    }

    /** Starts the managed PPTX workflow, restoring this run's saved state or capturing the current inputs. */
    void startPptxWorkflow(prerna.reactor.agent.AgentRunContext ctx, boolean restore) {
        pptxWorkflow = PptxWorkflow.create(ctx, restore);
        // The workflow's progress shows on the run's progress record
        pptxWorkflow.onProgress(progress::workflow);
    }
    /** The run's progress record. */
    AgentRunProgress progress() { return progress; }
    /** The run's PPTX workflow, or null. */
    PptxWorkflow pptxWorkflow() { return pptxWorkflow; }
    /** The system prompt read when the run started. */
    String systemPrompt() { return systemPrompt; }

    /**
     * The runtime status note each model call reads after the conversation:
     * the run's budget and phase, then the time, the PPTX workflow's guidance,
     * and the collaboration chat's work item, topics, email threads and
     * changed drive files, each when there is one.
     */
    String runtimeContext() {
        // Each collaboration section is null outside the owner's own chat, and
        // the topics also when they are turned off. The email threads give their
        // full brief on the first note and a line each after; the changed drive
        // files show once, when their check is done
        String topics = (topicRoom == null || !CollaborationUtils.brainEnabled()) ? null
                : BrainTopicBrief.runtimeNote(topicUser, topicRoom);
        String threads = threadBrief == null ? null : threadBrief.next();
        String work = topicRoom == null ? null : prerna.collaboration.WorkTaskBrief.runtimeNote(topicUser, topicRoom);
        String files = driveFiles == null ? null : driveFiles.next();
        // The budget and phase first, then each section that has text, between
        // the status markers
        return "[SEMOSS runtime status]\n" + progress.guidance()
                + (currentTimeZone == null ? "" : "\n" + RuntimeTimeContext.capture(currentTimeZone).guidance())
                + (pptxWorkflow == null ? "" : "\n" + pptxWorkflow.guidance(iterations))
                + (work == null ? "" : "\n" + work)
                + (topics == null ? "" : "\n" + topics)
                + (threads == null ? "" : "\n" + threads)
                + (files == null ? "" : "\n" + files)
                + "\n[/SEMOSS runtime status]";
    }

    /** Reflection rounds consumed so far. */
    private int reflectionsUsed = 0;

    /** Output-truncation continuation rounds consumed so far. */
    private int truncationContinuationsUsed = 0;

    /** Set to {@code true} to exit the main loop. */
    private boolean terminal = false;

    /** Final text content once the model stops calling tools. {@code null} until terminal. */
    private String finalText = null;

    /** Monotonic start of this run. Used for elapsed-time budget checks. */
    private final long startNanos = System.nanoTime();

    /** Ordered record of every tool call executed. */
    private final List<AgentHarnessResult.ToolCallRecord> toolCallRecords = new ArrayList<>();

    /** A state with no PPTX workflow, before {@link #initializeProgress} runs. */
    AgentLoopState() {}
    /** A state with its PPTX workflow already set. */
    AgentLoopState(PptxWorkflow workflow) { this.pptxWorkflow = workflow; }

    // Iteration counter
    /** Number of tool-call rounds completed (excludes reflection rounds). */
    public int getIterations() {
        return iterations;
    }

    /** Increment after each full tool batch has been submitted and responded to. */
    public void incrementIterations() {
        iterations++;
        // The progress record shows the same count
        progress.completedTurn(iterations);
    }

    // Reflection counter
    /** Number of reflection rounds fired so far. */
    public int getReflectionsUsed() {
        return reflectionsUsed;
    }

    /** Increment once before sending the reflection prompt. */
    public void incrementReflections() {
        reflectionsUsed++;
    }

    /** Number of output-truncation continuation rounds fired so far. */
    public int getTruncationContinuationsUsed() {
        return truncationContinuationsUsed;
    }

    /** Increment once before sending an output-truncation continuation prompt. */
    public void incrementTruncationContinuations() {
        truncationContinuationsUsed++;
    }

    // Terminal flag
    /** {@code true} when the loop should exit on the next check. */
    public boolean isTerminal() {
        return terminal;
    }

    /** Sets whether the loop exits on its next check. */
    public void setTerminal(boolean terminal) {
        this.terminal = terminal;
    }

    // Final text
    /** Set when the loop exits normally with a final assistant response. */
    public String getFinalText() {
        return finalText;
    }

    /** Sets the run's final text. */
    public void setFinalText(String text) {
        this.finalText = text;
    }

    // Elapsed time
    /** Milliseconds elapsed since this state object was created (i.e., since run start). */
    public long getElapsedMs() {
        return (System.nanoTime() - startNanos) / 1_000_000L;
    }

    // Tool call records
    /** Append a completed tool call record. Called from the harness main thread only. */
    public void addToolCallRecord(AgentHarnessResult.ToolCallRecord record) {
        toolCallRecords.add(record);
    }

    /** All tool calls made so far, in order. Unmodifiable view. */
    public List<AgentHarnessResult.ToolCallRecord> getToolCallRecords() {
        return Collections.unmodifiableList(toolCallRecords);
    }

    /** Snapshot for constructing the final {@link AgentHarnessResult}. */
    List<AgentHarnessResult.ToolCallRecord> getToolCallRecordsSnapshot() {
        return new ArrayList<>(toolCallRecords);
    }
}
