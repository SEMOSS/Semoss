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
package prerna.date;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * Finds the one format that a column of dates is written in.
 *
 * <p>
 * One date can fit several formats, and the rest of the column tells which it
 * is. Each value removes the formats it does not fit: {@code 03/04/2024} fits
 * both {@code MM/dd/yyyy} and {@code dd/MM/yyyy}, and {@code 25/04/2024} later
 * in the column leaves only {@code dd/MM/yyyy}. When the whole column fits
 * both, the month comes first.
 * </p>
 *
 * <pre>
 * DateColumnFormat format = new DateColumnFormat();
 * values.forEach(format::add);
 * String pattern = format.getPattern();
 * </pre>
 */
public final class DateColumnFormat {

	/**
	 * The formats that fit every value so far, the one to choose first at the
	 * start, or null before the first value
	 */
	private Set<DateTextFormat> formats;

	/**
	 * Adds a value of the column.
	 *
	 * @param text the value; one that is not a date fits no format
	 */
	public void add(String text) {
		List<DateTextFormat> fitting = DateTextFormat.findAll(text.trim());
		if (this.formats == null) {
			this.formats = new LinkedHashSet<>(fitting);
			return;
		}
		// Keeps each format that also reads this value, widened when the value needs
		// it, as MM/dd/yyyy becomes M/d/yyyy for 3/4/2024
		Set<DateTextFormat> remaining = new LinkedHashSet<>();
		for (DateTextFormat format : this.formats) {
			for (DateTextFormat other : fitting) {
				DateTextFormat merged = format.merge(other);
				if (merged != null) {
					remaining.add(merged);
				}
			}
		}
		this.formats = remaining;
	}

	/**
	 * The pattern that reads every value of the column.
	 *
	 * @return the pattern, such as {@code dd/MM/yyyy}, or null when the column has
	 *         no values or no one format fits them all
	 */
	public String getPattern() {
		if (this.formats == null || this.formats.isEmpty()) {
			return null;
		}
		return this.formats.iterator().next().pattern();
	}
}
