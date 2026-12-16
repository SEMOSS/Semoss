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
package prerna.collaboration;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.javatuples.Pair;

import com.google.gson.Gson;

import prerna.auth.User;
import prerna.om.ThreadStore;

/**
 * The character a person chose for their own Digital Twin. The underlying Collaboration Agent is shared by
 * everyone, so these pictures stay with the owner's thumbnail in BRAIN_PERSONA. Only the thumbnail goes into
 * settings. A scene never changes the thumbnail, the person's style or the time their style was edited.
 */
public final class WorkTwinStudio {

	private static final Logger classLogger = LogManager.getLogger(WorkTwinStudio.class);
	private static final Gson GSON = new Gson();
	private static final List<Integer> SCENES = List.of(0, 1, 2);
	// A model call can outlive its request. Bound both active calls and queued work, and let unused workers go.
	private static final ThreadPoolExecutor POOL = new ThreadPoolExecutor(4, 4, 1, TimeUnit.MINUTES,
			new ArrayBlockingQueue<>(24), Thread.ofPlatform().daemon().name("twin-scene-", 1).factory());
	static {
		POOL.allowCoreThreadTimeOut(true);
	}

	private WorkTwinStudio() {
	}

	private record Pictures(String headshot, String body, String mood, String[] scenes) {
	}

	// A pending slot's deadline also identifies its attempt. A restart or a stalled model must not leave it
	// pending indefinitely. Expiry is read from the database so a poll can land on any server.
	private record Slot(String status, long deadline) {
		static Slot pending(boolean redraw) {
			return new Slot(redraw ? "redraw" : "pending", System.currentTimeMillis() + TimeUnit.MINUTES.toMillis(8));
		}

		boolean hasPicture() {
			return "ready".equals(status) || "redraw".equals(status);
		}

		String visibleStatus() {
			if ("redraw".equals(status)) {
				return deadline > System.currentTimeMillis() ? "pending" : "ready";
			}
			return "pending".equals(status) && deadline <= System.currentTimeMillis() ? "failed" : status;
		}

		Map<String, Object> response(String image) {
			String visible = visibleStatus();
			if (!hasPicture()) {
				return Map.of("status", visible);
			}
			if ("redraw".equals(status) && "ready".equals(visible)) {
				return Map.of("status", visible, "image", image, "redrawFailed", true);
			}
			return Map.of("status", visible, "image", image);
		}
	}

	private record State(String revision, Slot[] slots) {
		String status() {
			return Arrays.stream(slots).map(Slot::visibleStatus).collect(Collectors.joining(","));
		}

		boolean accepts(String expected, int index, Slot attempt) {
			return revision.equals(expected) && attempt.equals(slots[index])
					&& "pending".equals(attempt.visibleStatus());
		}
	}

	private record Studio(State state, Pictures pictures) {
		Map<String, Object> response() {
			List<Map<String, Object>> scenes = new ArrayList<>();
			for (int i : SCENES) {
				scenes.add(state.slots[i].response(pictures.scenes[i]));
			}
			return Map.of("revision", state.revision, "headshot", pictures.headshot, "body", pictures.body,
					"mood", pictures.mood, "scenes", scenes, "supportsRedraw", true);
		}
	}

	/** Return the owner's character, or an empty map. A matching poll avoids reading or transferring pictures. */
	public static Map<String, Object> get(User user, String revision, String status) {
		Pair<String, String> owner = CollaborationDbUtils.ownerOf(user);
		if (revision != null && status != null) {
			State state = state(owner, false);
			if (state != null && state.revision.equals(revision) && status.equals(state.status())) {
				return Map.of("unchanged", true);
			}
		}
		Studio studio = read(owner, false);
		return studio == null ? Map.of() : studio.response();
	}

	/** Read one saved scene for Home, wrapping around to skip unavailable pictures. */
	public static Map<String, Object> scene(User user, int start) {
		if (!SCENES.contains(start)) {
			throw new IllegalArgumentException("Choose a starting scene from 0 to 2.");
		}
		Pair<String, String> owner = CollaborationDbUtils.ownerOf(user);
		// Poll just the small state column until a scene is ready.
		State state = state(owner, false);
		if (state == null) {
			return Map.of();
		}
		if (Arrays.stream(state.slots).anyMatch(Slot::hasPicture)) {
			// The character may have changed or been reset since the first query.
			Studio studio = read(owner, false);
			if (studio == null) {
				return Map.of();
			}
			state = studio.state;
			for (int offset : SCENES) {
				int index = (start + offset) % SCENES.size();
				if (state.slots[index].hasPicture()) {
					String preview = WorkTwinAvatar.scenePreview(studio.pictures.scenes[index]);
					if (preview != null) {
						return Map.of("index", index, "image", preview);
					}
				}
			}
		}
		boolean pending = Arrays.stream(state.slots).anyMatch(slot -> "pending".equals(slot.visibleStatus()));
		return pending ? Map.of("pending", true) : Map.of();
	}

	/** Save the two chosen pictures and return the usual main twin identity without waiting for its scenes. */
	public static Map<String, Object> save(User user, String headshot, String body, String mood) {
		return save(user, headshot, body, mood, POOL);
	}

	static Map<String, Object> save(User user, String headshot, String body, String mood, Executor executor) {
		Pair<String, String> owner = CollaborationDbUtils.ownerOf(user);
		requireGeneration();
		WorkTwinAvatar.validateMood(mood);
		String portrait = Base64.getEncoder().encodeToString(
				WorkTwinAvatar.reference(headshot, WorkTwinAvatar.OPTION_SIDE, WorkMainTwin.MAX_IMAGE_CHARS));
		String figure = Base64.getEncoder().encodeToString(
				WorkTwinAvatar.reference(body, WorkTwinAvatar.BODY_SIDE, WorkTwinAvatar.MAX_BODY_CHARS));
		Pictures pictures = new Pictures(portrait, figure, mood, new String[SCENES.size()]);
		Slot attempt = Slot.pending(false);
		State state = new State(UUID.randomUUID().toString(), new Slot[] { attempt, attempt, attempt });
		WorkMainTwin.writePicture(owner, WorkMainTwin.picture(portrait), CollaborationDbUtils.toJson(pictures),
				CollaborationDbUtils.toJson(state));
		queue(user, owner, state.revision, attempt, SCENES, executor);
		return WorkMainTwin.get(user);
	}

	/** Retry only failed or expired scenes belonging to this exact character. */
	public static Map<String, Object> retry(User user, String revision) {
		return retry(user, revision, POOL);
	}

	static Map<String, Object> retry(User user, String revision, Executor executor) {
		return requestScenes(user, revision, null, executor);
	}

	/** Redraw one ready scene while keeping its current image until a replacement succeeds. */
	public static Map<String, Object> regenerate(User user, String revision, int index) {
		return regenerate(user, revision, index, POOL);
	}

	static Map<String, Object> regenerate(User user, String revision, int index, Executor executor) {
		if (!SCENES.contains(index)) {
			throw new IllegalArgumentException("Choose a scene from 0 to 2.");
		}
		return requestScenes(user, revision, index, executor);
	}

	private static Map<String, Object> requestScenes(User user, String revision, Integer redraw, Executor executor) {
		Pair<String, String> owner = CollaborationDbUtils.ownerOf(user);
		requireGeneration();
		List<Integer> requested = new ArrayList<>();
		Slot attempt = Slot.pending(redraw != null);
		synchronized (CollaborationDbUtils.ownerLock(WorkTwinPersona.LOCK, owner.getValue0(), owner.getValue1())) {
			CollaborationDbUtils.batch(conn -> {
				State state = state(owner, true);
				if (state == null || !state.revision.equals(revision)) {
					throw new IllegalArgumentException("Your avatar changed. Open it again before retrying.");
				}
				if (redraw != null) {
					if (!"ready".equals(state.slots[redraw].visibleStatus())) {
						throw new IllegalArgumentException("Choose a finished scene to redraw.");
					}
					requested.add(redraw);
				} else {
					for (int i : SCENES) {
						if ("failed".equals(state.slots[i].visibleStatus())) {
							requested.add(i);
						}
					}
				}
				if (!requested.isEmpty()) {
					requested.forEach(i -> state.slots[i] = attempt);
					writeState(owner, state);
				}
			});
		}
		queue(user, owner, revision, attempt, requested, executor);
		return get(user, null, null);
	}

	private static void requireGeneration() {
		if (!WorkTwinAvatar.available()) {
			throw new IllegalArgumentException("Avatar generation is unavailable on this server.");
		}
	}

	private static void queue(User user, Pair<String, String> owner, String revision, Slot attempt, List<Integer> slots,
			Executor executor) {
		for (int index : slots) {
			try {
				// No pictures in the queue. A job that starts after another save skips the model call entirely.
				executor.execute(() -> generate(user, owner, revision, index, attempt));
			} catch (RejectedExecutionException e) {
				finish(owner, revision, index, attempt, null);
			}
		}
	}

	private static void generate(User user, Pair<String, String> owner, String revision, int index, Slot attempt) {
		User previous = ThreadStore.getUser();
		String image = null;
		try {
			Studio studio = read(owner, false);
			if (studio == null || !studio.state.accepts(revision, index, attempt)) {
				return;
			}
			ThreadStore.setUser(user);
			if (owner.equals(CollaborationDbUtils.ownerOf(user))) {
				image = WorkTwinAvatar.scene(user, studio.pictures.body, studio.pictures.mood, index);
			}
		} catch (RuntimeException e) {
			// Keep model responses, pictures and user details out of the log.
			classLogger.warn("Digital Twin scene {} could not be generated ({})", index, e.getClass().getSimpleName());
		} finally {
			ThreadStore.setUser(previous);
		}
		finish(owner, revision, index, attempt, image);
	}

	// Never hold a lock during generation. Recheck the revision and the attempt under a row lock before merging
	// one result, so another worker's scene, a retry, a new character or a picture reset always survives.
	private static void finish(Pair<String, String> owner, String revision, int index, Slot attempt, String image) {
		synchronized (CollaborationDbUtils.ownerLock(WorkTwinPersona.LOCK, owner.getValue0(), owner.getValue1())) {
			CollaborationDbUtils.batch(conn -> {
				Studio studio = read(owner, true);
				if (studio == null || !studio.state.accepts(revision, index, attempt)) {
					return;
				}
				if ("redraw".equals(attempt.status) && (image == null || image.isBlank())) {
					// Expire the redraw immediately. A model failure, full queue or timeout keeps the same PNG.
					studio.state.slots[index] = new Slot("redraw", 0);
					writeState(owner, studio.state);
					return;
				}
				studio.state.slots[index] = new Slot(image == null ? "failed" : "ready", 0);
				studio.pictures.scenes[index] = image;
				CollaborationDbUtils.update("UPDATE BRAIN_PERSONA SET TWIN_STUDIO = ?, TWIN_STUDIO_STATE = ? "
						+ "WHERE OWNER_ID = ? AND OWNER_TYPE = ?", CollaborationDbUtils.toJson(studio.pictures),
						CollaborationDbUtils.toJson(studio.state), owner.getValue0(), owner.getValue1());
			});
		}
	}

	private static void writeState(Pair<String, String> owner, State state) {
		CollaborationDbUtils.update("UPDATE BRAIN_PERSONA SET TWIN_STUDIO_STATE = ? "
				+ "WHERE OWNER_ID = ? AND OWNER_TYPE = ?", CollaborationDbUtils.toJson(state),
				owner.getValue0(), owner.getValue1());
	}

	private static State state(Pair<String, String> owner, boolean lock) {
		return CollaborationDbUtils.queryOne(
				"SELECT TWIN_STUDIO_STATE FROM BRAIN_PERSONA WHERE OWNER_ID = ? AND OWNER_TYPE = ?"
						+ (lock ? " FOR UPDATE" : ""),
				rs -> GSON.fromJson(rs.getString("TWIN_STUDIO_STATE"), State.class), owner.getValue0(), owner.getValue1());
	}

	private static Studio read(Pair<String, String> owner, boolean lock) {
		return CollaborationDbUtils.queryOne(
				"SELECT TWIN_STUDIO_STATE, TWIN_STUDIO FROM BRAIN_PERSONA WHERE OWNER_ID = ? AND OWNER_TYPE = ?"
						+ (lock ? " FOR UPDATE" : ""),
				rs -> {
					State state = GSON.fromJson(rs.getString("TWIN_STUDIO_STATE"), State.class);
					return state == null ? null : new Studio(state,
							GSON.fromJson(CollaborationDbUtils.getString(rs, "TWIN_STUDIO"), Pictures.class));
				}, owner.getValue0(), owner.getValue1());
	}
}
