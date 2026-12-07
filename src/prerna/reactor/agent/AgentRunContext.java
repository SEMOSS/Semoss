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
package prerna.reactor.agent;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import prerna.engine.api.IModelEngine;
import prerna.engine.impl.model.Room;
import prerna.om.Insight;
import prerna.reactor.agent.config.AgentConfig;
import prerna.reactor.agent.sandbox.SandboxPolicy;

/**
 * Immutable per-call state handed to an {@link IAgentHarness}.
 *
 * <p>{@link AgentConfig} holds the resolved agent spec. This class holds the
 * live invocation state for one run and keeps a few delegating accessors for
 * older callers.
 */
public final class AgentRunContext {

    /** @deprecated read from {@code agentConfig.getBudgets()}. */
    @Deprecated
    public static final int DEFAULT_MAX_TURNS       = AgentConfig.Budgets.DEFAULT_MAX_TURNS;
    /** @deprecated read from {@code agentConfig.getBudgets()}. */
    @Deprecated
    public static final int DEFAULT_MAX_REFLECTIONS = AgentConfig.Budgets.DEFAULT_MAX_REFLECTIONS;

    // Root = not spawned by another agent. Each spawn increments by 1.
    /** The spawn depth of a run no other agent started. */
    public static final int ROOT_SPAWN_DEPTH = 0;

    // Live per-call state
    /** The room the run reads its history from and writes its messages to. */
    private final Room          room;
    /** The model engine every model call of the run uses. */
    private final IModelEngine  modelEngine;
    /** The run's insight, whose user is the person the run is for. */
    private final Insight       insight;
    /** The room owner's user id. */
    private final String        userId;
    /** The question the model gets, with any context the caller added. */
    private final String        input;
    /** The words the user typed, when the caller sent them apart. */
    private final String        userText;
    /** The sandbox paths and mode the caller set, or null for the default. */
    private final SandboxPolicy sandboxPolicy;
    /** The run's id, which tags the room messages it writes. */
    private final String        runId;
    /** Room-local media files for the first user message; never null. */
    private final List<String>  mediaInputPaths;
    /** Media URLs for the first user message; never null. */
    private final List<String>  mediaUrls;
    /** The authorized folder the agent works in. */
    private final AgentRunTarget agentTarget;

    // 0 for a root run, parent.spawnDepth+1 for a subagent run.
    /** How deep in the sub-agent tree the run is. */
    private final int           spawnDepth;

    // Resolved agent spec shared across harnesses.
    /** The agent config resolved for the run. */
    private final AgentConfig   agentConfig;

    /**
     * When {@code true}, the harness skips the initial model ask and picks up
     * from the latest message in the room. Set when resuming a run that was
     * paused on {@code SMSS_MCP_EXECUTION=ask} tools — the tool results have
     * already been written to the room by {@code RunMCPToolReactor}.
     */
    private final boolean       resumeMode;

    /** Copies the builder's values. */
    private AgentRunContext(Builder b) {
        this.room          = b.room;
        this.modelEngine   = b.modelEngine;
        this.insight       = b.insight;
        this.userId        = b.userId;
        this.input         = b.input;
        this.userText      = b.userText;
        this.sandboxPolicy = b.sandboxPolicy;
        this.runId         = b.runId;
        // The media lists are copied without blank entries, and cannot change
        this.mediaInputPaths = immutableStringList(b.mediaInputPaths);
        this.mediaUrls       = immutableStringList(b.mediaUrls);
        this.agentTarget    = b.agentTarget;
        this.spawnDepth    = b.spawnDepth;
        this.agentConfig   = b.agentConfig;
        this.resumeMode    = b.resumeMode;
    }

    // Live per-call state
    /** Pre-loaded SEMOSS Room supplying history and MCP tool plumbing. */
    public Room getRoom() {
        return room;
    }

    /** The run's model engine, which AgentRunner resolves before the config. */
    public IModelEngine getModelEngine() {
        return modelEngine;
    }

    /** Current insight context (for tool execution and file-system access). */
    public Insight getInsight() {
        return insight;
    }

    /** User id from {@code room.getUserId()} - used when persisting messages. */
    public String getUserId() {
        return userId;
    }

    /** Initial user message to start the agentic loop. */
    public String getInput() {
        return input;
    }

    /** What the user typed; {@link #getInput()} when the caller sent no separate text. */
    public String getUserText() {
        return userText == null || userText.isBlank() ? input : userText;
    }

    /** Durable {@code AGENT_RUN.RUN_ID} for this invocation. May be {@code null} for legacy direct callers. */
    public String getRunId() {
        return runId;
    }

    /** Room-local media filenames copied for the initial user turn. */
    public List<String> getMediaInputPaths() {
        return mediaInputPaths;
    }

    /** Direct media URLs to attach to the initial user turn. */
    public List<String> getMediaUrls() {
        return mediaUrls;
    }

    /**
     * Authorized filesystem target selected for this run. May be {@code null}
     * for legacy direct callers that build a context without the runner.
     */
    public AgentRunTarget getAgentTarget() {
        return agentTarget;
    }

    /**
     * Filesystem allowlist applied to agent binaries before they {@code execvp}.
     * {@code null} when the caller did not build a policy; harnesses may construct
     * a default or skip sandboxing.
     */
    public SandboxPolicy getSandboxPolicy() {
        return sandboxPolicy;
    }

    /**
     * Resolved agent configuration - the single source of truth every harness
     * reads from. Built once by
     * {@link prerna.reactor.agent.config.AgentConfigLoader#load(Room, String, String, Map, Map, int, int, String)}
     * in {@link AgentRunner}, after the room, model and working folder are
     * resolved. Never {@code null}.
     */
    public AgentConfig getAgentConfig() {
        return agentConfig;
    }

    /** 0 = root run; checked against {@code agentConfig.getSpawnPolicy().getMaxSubagentDepth()}. */
    public int getSpawnDepth() {
        return spawnDepth;
    }

    /**
     * @return {@code true} when this is a resumed run — the harness should
     *         skip the initial model ask and continue from the room's latest
     *         message.
     */
    public boolean isResumeMode() {
        return resumeMode;
    }

    // Compatibility accessors (delegate to AgentConfig)
    /**
     * @return working directory; equivalent to {@code getAgentConfig().getWorkingDir()}.
     * @deprecated read from {@link #getAgentConfig()}.
     */
    @Deprecated
    public String getFilePath() {
        return agentConfig.getWorkingDir();
    }

    /**
     * @return extra parameters forwarded to the model engine. Unmodifiable view.
     *         Equivalent to {@code getAgentConfig().getModelParams()}.
     * @deprecated read from {@link #getAgentConfig()}.
     */
    @Deprecated
    public Map<String, Object> getParamMap() {
        return agentConfig.getModelParams();
    }

    /**
     * @return tool-call round cap. Equivalent to
     *         {@code getAgentConfig().getBudgets().getMaxTurns()}.
     * @deprecated read from {@link #getAgentConfig()}.
     */
    @Deprecated
    public int getMaxTurns() {
        return agentConfig.getBudgets().getMaxTurns();
    }

    /**
     * @return reflection round cap. Equivalent to
     *         {@code getAgentConfig().getBudgets().getMaxReflections()}.
     * @deprecated read from {@link #getAgentConfig()}.
     */
    @Deprecated
    public int getMaxReflections() {
        return agentConfig.getBudgets().getMaxReflections();
    }

    // Builder
    /** A builder for a run's context. */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Builds an {@link AgentRunContext}.
     *
     * <p>New code should supply {@link #agentConfig(AgentConfig)} directly.
     * The legacy setters still synthesize a minimal {@link AgentConfig} so
     * older callers continue to work.
     */
    public static final class Builder {
        // Live state
        /** The run's room; required. */
        private Room          room;
        /** The run's model engine; required. */
        private IModelEngine  modelEngine;
        /** The run's insight; required. */
        private Insight       insight;
        /** The room owner's user id. */
        private String        userId;
        /** The question for the model; required. */
        private String        input;
        /** The words the user typed. */
        private String        userText;
        /** The caller's sandbox policy, or null. */
        private SandboxPolicy sandboxPolicy;
        /** The run's id. */
        private String        runId;
        /** Room-local media files for the first user message. */
        private List<String>  mediaInputPaths;
        /** Media URLs for the first user message. */
        private List<String>  mediaUrls;
        /** The authorized folder the agent works in. */
        private AgentRunTarget agentTarget;

        /** The run's depth in the sub-agent tree; a root run's by default. */
        private int           spawnDepth = ROOT_SPAWN_DEPTH;

        // Either supplied directly or assembled from the legacy setters below.
        /** The resolved agent config. */
        private AgentConfig   agentConfig;

        /** Whether the run resumes after a pause; false by default. */
        private boolean       resumeMode = false;

        // Legacy field holders (used only when agentConfig is not supplied directly)
        /** The working directory set by {@code filePath}. */
        private String              legacyFilePath;
        /** The model params set by {@code paramMap}. */
        private Map<String, Object> legacyParamMap;
        /** The turn cap set by {@code maxTurns}. */
        private int                 legacyMaxTurns       = AgentConfig.Budgets.DEFAULT_MAX_TURNS;
        /** The reflection cap set by {@code maxReflections}. */
        private int                 legacyMaxReflections = AgentConfig.Budgets.DEFAULT_MAX_REFLECTIONS;

        /** Sets the run's room. */
        public Builder room(Room room)                       { this.room = room;                   return this; }
        /** Sets the run's model engine. */
        public Builder modelEngine(IModelEngine modelEngine) { this.modelEngine = modelEngine;     return this; }
        /** Sets the run's insight. */
        public Builder insight(Insight insight)              { this.insight = insight;             return this; }
        /** Sets the room owner's user id. */
        public Builder userId(String userId)                 { this.userId = userId;               return this; }
        /** Sets the question for the model. */
        public Builder input(String input)                   { this.input = input;                 return this; }
        /** Sets the words the user typed. */
        public Builder userText(String userText)             { this.userText = userText;           return this; }
        /** Sets the caller's sandbox policy. */
        public Builder sandboxPolicy(SandboxPolicy policy)   { this.sandboxPolicy = policy;        return this; }
        /** Sets the run's id. */
        public Builder runId(String runId)                   { this.runId = runId;                 return this; }
        /** Sets the room-local media files for the first user message. */
        public Builder mediaInputPaths(List<String> paths)   { this.mediaInputPaths = paths;       return this; }
        /** Sets the media URLs for the first user message. */
        public Builder mediaUrls(List<String> urls)          { this.mediaUrls = urls;              return this; }
        /** Sets the authorized folder the agent works in. */
        public Builder agentTarget(AgentRunTarget target)    { this.agentTarget = target;         return this; }

        /** Sets the run's depth in the sub-agent tree. */
        public Builder spawnDepth(int spawnDepth)            { this.spawnDepth = spawnDepth;       return this; }

        /** Sets whether the run resumes after a pause. */
        public Builder resumeMode(boolean resumeMode)        { this.resumeMode = resumeMode;       return this; }

        /** Sets the canonical agent spec. Preferred path. */
        public Builder agentConfig(AgentConfig agentConfig)  { this.agentConfig = agentConfig;     return this; }

        /** @deprecated set on {@link AgentConfig} via {@link #agentConfig(AgentConfig)}. */
        @Deprecated
        public Builder filePath(String filePath)             { this.legacyFilePath = filePath;     return this; }

        /** @deprecated set on {@link AgentConfig} via {@link #agentConfig(AgentConfig)}. */
        @Deprecated
        public Builder paramMap(Map<String, Object> paramMap) {
            // A null map counts as empty
            this.legacyParamMap = paramMap != null ? paramMap : new HashMap<>();
            return this;
        }

        /** @deprecated set on {@link AgentConfig.Budgets} via {@link #agentConfig(AgentConfig)}. */
        @Deprecated
        public Builder maxTurns(int maxTurns)                { this.legacyMaxTurns = maxTurns;             return this; }

        /** @deprecated set on {@link AgentConfig.Budgets} via {@link #agentConfig(AgentConfig)}. */
        @Deprecated
        public Builder maxReflections(int maxReflections)    { this.legacyMaxReflections = maxReflections; return this; }

        /**
         * Builds the context. With no agent config set, one is built from the
         * working directory, model params and caps the deprecated setters gave.
         *
         * @return the context
         * @throws IllegalStateException when the room, model engine, insight or
         *                               question is missing
         */
        public AgentRunContext build() {
            // The room, model engine, insight and question are required
            if (room == null)        throw new IllegalStateException("room is required");
            if (modelEngine == null) throw new IllegalStateException("modelEngine is required");
            if (insight == null)     throw new IllegalStateException("insight is required");
            if (input == null || input.trim().isEmpty())
                throw new IllegalStateException("input is required");

            if (agentConfig == null) {
                // Backward-compat path: synthesize from legacy setters.
                agentConfig = AgentConfig.builder()
                        .workingDir(legacyFilePath)
                        .modelParams(legacyParamMap)
                        .budgets(AgentConfig.Budgets.of(legacyMaxTurns, legacyMaxReflections,
                                AgentConfig.Budgets.DEFAULT_MAX_SECONDS))
                        .build();
            }
            return new AgentRunContext(this);
        }
    }

    /** A copy of a list without null or blank entries, which cannot change. */
    private static List<String> immutableStringList(List<String> values) {
        // No list, or an empty one: the shared empty list
        if (values == null || values.isEmpty()) {
            return Collections.emptyList();
        }
        // Each entry that is not blank is kept
        List<String> copy = new ArrayList<>();
        for (String value : values) {
            if (value != null && !value.trim().isEmpty()) {
                copy.add(value);
            }
        }
        return copy.isEmpty() ? Collections.emptyList() : Collections.unmodifiableList(copy);
    }
}
