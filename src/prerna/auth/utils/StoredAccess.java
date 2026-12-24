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
package prerna.auth.utils;

import java.time.OffsetDateTime;

/**
 * What the rows a person, a team, an app or an engine has on a project, an
 * engine or an insight say of its access. The permission tables of people and
 * teams have no key, so there can be several rows. A row that has ended stays
 * in its table until {@link ExpiredAccessRemoval} removes it, so the level is
 * read beside whether it still gives access.
 *
 * @param levelId      the highest level in the rows, ended or not, as an id, or
 *                     null when no row has a level
 * @param hasAccessNow whether a row has a level and has not ended
 * @param endDate      when the access the rows give ends, or ended: the latest
 *                     end date among the rows with a level, or null when one of
 *                     them never ends or no row has a level
 */
record StoredAccess(Integer levelId, boolean hasAccessNow, OffsetDateTime endDate) {

	/**
	 * Reads what one row says.
	 *
	 * @param permission the row's {@code PERMISSION}, a level id or null
	 * @param endDate    the row's {@code ENDDATE}, as stored, or null for never
	 * @return what the row says of its subject's access
	 */
	static StoredAccess ofRow(Object permission, Object endDate) {
		// a row with no level gives no access, so when it would end says nothing
		if (!(permission instanceof Number level)) {
			return new StoredAccess(null, false, null);
		}
		return new StoredAccess(level.intValue(), !AbstractSecurityUtils.hasEnded(endDate),
				AbstractSecurityUtils.toEndDateInUtc(endDate));
	}

	/**
	 * Adds what more rows of the same subject say.
	 *
	 * @param more what the other rows say
	 * @return what all the rows say together
	 */
	StoredAccess with(StoredAccess more) {
		// rows with no level add nothing to the ones that have one
		if (levelId == null) {
			return more;
		}
		if (more.levelId == null) {
			return this;
		}
		// a lower level id is a higher level
		Integer highest = Math.min(levelId, more.levelId);
		return new StoredAccess(highest, hasAccessNow || more.hasAccessNow, laterOf(endDate, more.endDate));
	}

	/** The later of two end dates; null, which never ends, is later than any. */
	private static OffsetDateTime laterOf(OffsetDateTime one, OffsetDateTime other) {
		if (one == null || other == null) {
			return null;
		}
		return one.isAfter(other) ? one : other;
	}
}
