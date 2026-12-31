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
package prerna.usertracking;

/**
 * The tracking id of the query the current thread is about to run, so the layer that finally
 * submits the statement can label it with the same id the query-tracking row will carry. The
 * id is taken once: whoever reads it clears it, so a later statement on the same thread can
 * never inherit it.
 */
public final class ActiveQueryTrackingId {

	/** An id older than this was never used, so it is dropped instead of labelling a later statement. */
	static final long MAX_AGE_MILLIS = 10_000L;

	private record Marked(String id, long at) {
	}

	private static final ThreadLocal<Marked> ACTIVE = new ThreadLocal<>();

	private ActiveQueryTrackingId() {
	}

	/** Marks the query this thread is about to run. */
	public static void begin(String trackingId) {
		begin(trackingId, System.currentTimeMillis());
	}

	static void begin(String trackingId, long atMillis) {
		ACTIVE.set(new Marked(trackingId, atMillis));
	}

	/** Forgets the marked query without using it. */
	public static void clear() {
		ACTIVE.remove();
	}

	/** Returns the marked id, or {@code null} when none or a stale one, and clears it. */
	public static String take() {
		return take(System.currentTimeMillis());
	}

	static String take(long nowMillis) {
		Marked marked = ACTIVE.get();
		ACTIVE.remove();
		return marked == null || nowMillis - marked.at() > MAX_AGE_MILLIS ? null : marked.id();
	}

}
