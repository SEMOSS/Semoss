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
package prerna.reactor.apptest;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/** Bounded UI-worker jobs. Only fixture requests cross the bridge; no source sessions or SQL forwarding. */
final class AppTestWasm {
    private static final Map<String, Job> JOBS = new ConcurrentHashMap<>();
    static final String WARNING = "Experimental TinyBrowser WASM result reported by this user's browser; not Chromium coverage or trusted automatic-merge evidence. Keep the Testing tab open during replay.";
    private static final class Job {
        final String id = UUID.randomUUID().toString(), lease = UUID.randomUUID().toString();
        final String owner, project, runId;
        final URI root, base;
        final String module;
        final Map<String, Object> recording;
        final AppTestEnvironment environment;
        final long deadline;
        final CompletableFuture<Map<String, Object>> completed = new CompletableFuture<>();
        String client;
        Job(String runId, String owner, String project, URI original, Map<String, Object> recording,
                AppTestEnvironment environment, long deadline) {
            this.runId = runId; this.owner = owner; this.project = project; this.recording = recording;
            this.environment = environment; this.deadline = deadline;
            root = environment.root(original); base = root.resolve("../../../");
            module = original.getPath().substring(0, original.getPath().indexOf("/public_home/"));
        }
    }
    private AppTestWasm() { }

    static Map<String, Object> run(String runId, String project, URI root, List<Map<String, Object>> recordings,
            long deadline, int repeat, Consumer<Map<String, Object>> progress, String owner,
            AppTestEnvironment.Definition definition, AppTestEnvironment.Portal portal) {
        List<Map<String, Object>> tests = new ArrayList<>();
        for (var recording : recordings) tests.add(AppTestRunner.pendingTest(recording, "QUEUED"));
        progress.accept(report(runId, project, tests, true));
        for (int index = 0; index < recordings.size(); index++) {
            var recording = recordings.get(index);
            List<Map<String, Object>> attempts = new ArrayList<>();
            for (int attempt = 0; attempt < repeat; attempt++) {
                Map<String, Object> test = AppTestRunner.pendingTest(recording, "RUNNING");
                tests.set(index, test); progress.accept(report(runId, project, tests, true));
                long started = System.nanoTime();
                if (((Number) test.get("assertions")).intValue() == 0) {
                    test.put("status", "SKIPPED"); test.put("classification", "NO_ASSERTIONS");
                    test.put("reason", "The recording contains no outcome checks; it was not replayed.");
                } else {
                    try (var environment = AppTestEnvironment.open(owner, project,
                            definition == null ? AppTestEnvironment.emptyDefinition() : definition, portal, false)) {
                        var expanded = AppTestPlayback.variables(recording, runId, attempt + 1);
                        var job = new Job(runId, owner, project, root, expanded, environment, deadline);
                        JOBS.put(job.id, job);
                        try {
                            long remaining = deadline - System.nanoTime();
                            if (remaining <= 0) throw new java.util.concurrent.TimeoutException();
                            Map<String, Object> result = job.completed.get(remaining, TimeUnit.NANOSECONDS);
                            applyResult(test, recording, result);
                            if (environment.failure() != null) {
                                test.put("status", "ERROR"); test.put("classification", environment.failureCode());
                                test.put("reason", environment.failure());
                            }
                        } finally { JOBS.remove(job.id); }
                    } catch (InterruptedException failure) {
                        Thread.currentThread().interrupt();
                        test.put("status", "ERROR"); test.put("classification", "TEST_BROWSER_CANCELLED");
                        test.put("reason", "Browser-side replay was interrupted.");
                    } catch (Exception failure) {
                        test.put("status", "ERROR"); test.put("classification", "TEST_BROWSER_CLIENT_UNAVAILABLE");
                        test.put("reason", "The TinyBrowser UI worker did not finish before the run deadline. Keep this app's Testing tab open and check its runner status; no native browser was substituted.");
                    }
                }
                test.put("finishedAt", Instant.now().toString());
                test.put("durationMs", Math.max(0, (System.nanoTime() - started) / 1_000_000));
                attempts.add(test);
            }
            tests.set(index, AppTestRunner.aggregateRepeats(attempts, repeat));
            progress.accept(report(runId, project, tests, true));
        }
        return report(runId, project, tests, false);
    }

    private static Map<String, Object> report(String runId, String project, List<Map<String, Object>> tests, boolean running) {
        var result = AppTestRunner.report(runId, project, tests);
        result.put("browserEngine", "TINYBROWSER_WASM"); result.put("browserVersion", "0.0.19");
        result.put("browserWarning", WARNING);
        if (running) { result.put("status", "RUNNING"); result.remove("finishedAt"); }
        return result;
    }

    /** Exactly one tab can claim a job; ownership and the opaque lease are checked on every operation. */
    static Map<String, Object> claim(String owner, String project, String client) {
        AppTestRecordings.id(client);
        for (var job : JOBS.values()) {
            if (!job.owner.equals(owner) || !job.project.equals(project)) continue;
            synchronized (job) {
                if (job.client != null || job.completed.isDone() || System.nanoTime() >= job.deadline) continue;
                job.client = client;
                return Map.of("target", project, "job", Map.of("runId", job.runId, "jobId", job.id, "lease", job.lease,
                        "root", job.root.toString(), "recording", job.recording,
                        "timeoutMs", Math.max(1, (job.deadline - System.nanoTime()) / 1_000_000)));
            }
        }
        return Map.of("target", project);
    }

    private static Job owned(String owner, String project, String client, String jobId, String lease) {
        Job job = JOBS.get(jobId);
        if (job == null || !job.owner.equals(owner) || !job.project.equals(project)
                || !client.equals(job.client) || !job.lease.equals(lease) || job.completed.isDone()
                || System.nanoTime() >= job.deadline)
            throw new IllegalArgumentException("The browser job expired, finished or belongs to another tab/app/user");
        return job;
    }

    static Map<String, Object> finish(String owner, String project, String client, String jobId, String lease,
            Map<String, Object> result) {
        Job job = owned(owner, project, client, jobId, lease);
        synchronized (job) {
            // Validate before accepting; derive identity and counts from the saved template.
            applyResult(AppTestRunner.pendingTest(job.recording, "RUNNING"), job.recording, result);
            if (!job.completed.complete(new LinkedHashMap<>(result))) throw new IllegalArgumentException("Browser job already finished");
        }
        return Map.of("target", project, "accepted", true);
    }

    /** This bridge never sends a request to the application's ordinary backend. */
    static Map<String, Object> request(String owner, String project, String client, String jobId, String lease,
            Map<String, Object> request) {
        Job job = owned(owner, project, client, jobId, lease);
        synchronized (job) {
            String method = text(request, "method", 10), url = text(request, "url", 8192);
            URI uri = URI.create(url);
            if (uri.getUserInfo() != null || !AppTestRunner.sameOrigin(job.root, uri)
                    || !uri.normalize().equals(uri) || uri.getRawPath().contains("%")) return blocked(job, method, url);
            String relative = uri.getPath().startsWith(job.base.getPath())
                    ? uri.getPath().substring(job.base.getPath().length()) : "";
            if (method.equals("GET") && relative.equals("api/config")) return json(job.environment.sdkConfig());
            if (method.equals("POST") && relative.equals("api/engine/runPixel")) {
                String body = text(request, "body", RegressionPixelAccess.MAX_REQUEST_BYTES * 2);
                try { return json(job.environment.execute(body)); }
                catch (RuntimeException failure) { return json(job.environment.pixelError()); }
            }
            if (method.equals("GET") && relative.startsWith("public_home/" + project + "/portals/")) {
                var asset = job.environment.asset(relative, job.module);
                return asset == null ? Map.of("status", 404, "contentType", "text/plain", "body", "")
                        : Map.of("status", 200, "contentType", asset.contentType(), "body", Base64.getEncoder().encodeToString(asset.bytes()));
            }
            if (AppTestStaticAssets.allows(job.root, uri, method))
                return Map.of("staticPath", uri.getRawPath(), "maxBytes", AppTestStaticAssets.MAX_BYTES);
            return blocked(job, method, url);
        }
    }

    private static Map<String, Object> blocked(Job job, String method, String url) {
        job.environment.blockedRequest(method, url, "wasm-fetch", "TEST_PREVIEW_ENDPOINT_UNSUPPORTED");
        return Map.of("blocked", true);
    }

    private static Map<String, Object> json(Object value) {
        return Map.of("status", 200, "contentType", "application/json", "body",
                Base64.getEncoder().encodeToString(new com.google.gson.Gson().toJson(value).getBytes(StandardCharsets.UTF_8)));
    }

    private static String text(Map<String, Object> value, String field, int limit) {
        if (!(value.get(field) instanceof String text) || text.length() > limit)
            throw new IllegalArgumentException("Invalid browser job " + field);
        return text;
    }

    @SuppressWarnings("unchecked")
    private static void applyResult(Map<String, Object> test, Map<String, Object> recording, Map<String, Object> result) {
        String status = text(result, "status", 10);
        if (!List.of("PASSED", "FAILED", "ERROR").contains(status)) throw new IllegalArgumentException("Invalid browser result status");
        List<Map<String, Object>> steps = (List<Map<String, Object>>) recording.get("steps");
        int completed = count(result, "stepsCompleted", steps.size()), attempted = count(result, "stepsAttempted", steps.size());
        if (completed > attempted) throw new IllegalArgumentException("Invalid browser result counts");
        long assertions = steps.stream().filter(s -> String.valueOf(s.get("type")).startsWith("ASSERT_")).count();
        if (status.equals("PASSED") && (completed != steps.size() || assertions == 0)) throw new IllegalArgumentException("Incomplete replay cannot pass");
        test.put("status", status); test.put("stepsCompleted", completed); test.put("stepsAttempted", attempted);
        test.put("assertionsPassed", steps.subList(0, completed).stream().filter(s -> String.valueOf(s.get("type")).startsWith("ASSERT_")).count());
        if (!status.equals("PASSED")) {
            test.put("classification", text(result, "classification", 80)); test.put("reason", text(result, "reason", 1000));
            if (attempted > completed) test.put("failedStep", attempted);
        }
        if (recording.get("cleanupSteps") instanceof List<?> cleanup && !cleanup.isEmpty()) {
            if (!(result.get("cleanup") instanceof Map<?, ?> raw)) throw new IllegalArgumentException("Cleanup result is required");
            Map<String, Object> info = (Map<String, Object>) raw;
            String cleanupStatus = text(info, "status", 10);
            int cleanupCompleted = count(info, "stepsCompleted", cleanup.size()), cleanupAttempted = count(info, "stepsAttempted", cleanup.size());
            if (cleanupCompleted > cleanupAttempted || !List.of("PASSED", "ERROR").contains(cleanupStatus)
                    || status.equals("PASSED") && (!cleanupStatus.equals("PASSED") || cleanupCompleted != cleanup.size()))
                throw new IllegalArgumentException("Incomplete cleanup cannot pass");
            test.put("cleanup", Map.of("status", cleanupStatus, "stepsCompleted", cleanupCompleted, "stepsAttempted", cleanupAttempted));
        }
    }

    private static int count(Map<String, Object> value, String field, int maximum) {
        if (!(value.get(field) instanceof Number count) || !Double.isFinite(count.doubleValue())
                || count.doubleValue() != count.intValue() || count.intValue() < 0 || count.intValue() > maximum)
            throw new IllegalArgumentException("Invalid browser result " + field);
        return count.intValue();
    }
}
