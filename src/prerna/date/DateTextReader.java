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

import java.text.ParsePosition;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.Month;
import java.time.Year;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.temporal.ChronoField;
import java.time.temporal.TemporalAccessor;
import java.time.temporal.TemporalQueries;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;

/**
 * Reads text as a date and time with the pattern it is written in, such as
 * {@code 3/15/2024 14:30} with {@code M/d/yyyy H:mm}.
 *
 * <ul>
 * <li>A day its month does not have, such as February 30, is not a date.</li>
 * <li>A year written with two digits is the one from 80 years ago to 19 years
 * ahead, so in 2026 {@code 91} is 1991 and {@code 30} is 2030.</li>
 * <li>Names of months and AM or PM are read in any case.</li>
 * <li>A fraction of a second has any number of digits, however many the pattern
 * has.</li>
 * <li>The text can leave out the end of the pattern's time: the fraction, the
 * seconds, or the whole time. What it leaves out is 0.</li>
 * <li>Text with an offset, such as {@code -04:00}, is the same moment in the
 * zone asked for.</li>
 * </ul>
 */
final class DateTextReader {

	/** How far back the years written with two digits go */
	private static final int YEARS_BACK = 80;

	/**
	 * The parts of a pattern that are not read as {@link DateTimeFormatter} reads
	 * them, a two digit year and a fraction of a second, and the quoted text, which
	 * can hold the same letters
	 */
	private static final Pattern PARTS = Pattern.compile("'[^']*'|(?<!y)yy(?!y)|(?<!u)uu(?!u)|\\.S+");

	private static final Pattern QUOTED_TEXT = Pattern.compile("'[^']*'");

	/** The seconds of a time that ends a pattern */
	private static final Pattern SECONDS = Pattern.compile(":s{1,2}(?:\\.S+)?(?=(?: ?a)?(?: ?[XxZz]+)?$)");

	/** The time that ends a pattern, with what separates it from the day */
	private static final Pattern TIME = Pattern
			.compile("(?: +|'T')[Hh]{1,2}:m{1,2}(?::s{1,2}(?:\\.S+)?)?(?: ?a)?(?: ?[XxZz]+)?$");

	/**
	 * The formatters that read each pattern: the whole pattern, then without its
	 * seconds, then without its time. Patterns come from users too, so only the
	 * ones used the most are kept.
	 */
	private static final Cache<String, List<DateTimeFormatter>> FORMATTERS = Caffeine.newBuilder().maximumSize(500)
			.build();

	private DateTextReader() {

	}

	/**
	 * Reads text with the pattern it is written in.
	 *
	 * @param text    the text
	 * @param pattern the pattern, in the letters of {@link DateTimeFormatter}
	 * @param zoneId  the zone the date is in
	 * @return the date and time, or null when the text is not written in the
	 *         pattern or names a day its month does not have
	 * @throws IllegalArgumentException    when the pattern is not a date pattern
	 * @throws java.time.DateTimeException when a part of the text is out of range,
	 *                                     such as month 13
	 */
	static ZonedDateTime read(String text, String pattern, ZoneId zoneId) {
		for (DateTimeFormatter formatter : FORMATTERS.get(pattern, DateTextReader::createFormatters)) {
			// Checks that the text has the pattern's shape, which gives the numbers as
			// they are written and costs no exception when it does not
			ParsePosition position = new ParsePosition(0);
			TemporalAccessor written = formatter.parseUnresolved(text, position);
			if (written == null || position.getIndex() < text.length()) {
				continue;
			}

			TemporalAccessor read = formatter.parse(text);
			LocalDateTime dateTime = LocalDateTime.from(read);
			if (!monthHasDay(written, dateTime.getYear())) {
				return null;
			}
			ZoneId namedZone = read.query(TemporalQueries.zone());
			return namedZone == null ? dateTime.atZone(zoneId) : dateTime.atZone(namedZone).withZoneSameInstant(zoneId);
		}
		return null;
	}

	/**
	 * The year that its last two digits stand for.
	 *
	 * @param lastTwoDigits the last two digits, from 0 to 99
	 * @return the year, from 80 years ago to 19 years ahead
	 */
	static int fullYear(int lastTwoDigits) {
		int earliest = Year.now().getValue() - YEARS_BACK;
		return earliest + Math.floorMod(lastTwoDigits - earliest, 100);
	}

	/**
	 * Whether the day written is one its month has. A formatter reads February 30
	 * as the last day of February, so the day is checked as it was written.
	 *
	 * @param written the numbers as they are written
	 * @param year    the year
	 * @return whether the month has the day; true when the text does not name both
	 */
	private static boolean monthHasDay(TemporalAccessor written, int year) {
		if (!written.isSupported(ChronoField.DAY_OF_MONTH) || !written.isSupported(ChronoField.MONTH_OF_YEAR)) {
			return true;
		}
		Month month = Month.of(Math.toIntExact(written.getLong(ChronoField.MONTH_OF_YEAR)));
		return written.getLong(ChronoField.DAY_OF_MONTH) <= month.length(Year.isLeap(year));
	}

	/**
	 * Creates the formatters that read a pattern.
	 *
	 * @param pattern the pattern
	 * @return the formatters, in the order to try them
	 */
	private static List<DateTimeFormatter> createFormatters(String pattern) {
		// A set, since a pattern with no seconds or no time stays the same without
		// them
		Set<String> patterns = new LinkedHashSet<>();
		patterns.add(pattern);
		patterns.add(SECONDS.matcher(pattern).replaceFirst(""));
		patterns.add(TIME.matcher(pattern).replaceFirst(""));
		return patterns.stream().map(DateTextReader::createFormatter).toList();
	}

	/**
	 * Creates the formatter that reads one pattern.
	 *
	 * @param pattern the pattern
	 * @return the formatter
	 */
	private static DateTimeFormatter createFormatter(String pattern) {
		DateTimeFormatterBuilder builder = new DateTimeFormatterBuilder().parseCaseInsensitive();
		Matcher part = PARTS.matcher(pattern);
		int copied = 0;
		while (part.find()) {
			// Quoted text is copied with the letters around it
			if (part.group().startsWith("'")) {
				continue;
			}
			builder.appendPattern(pattern.substring(copied, part.start()));
			if (part.group().startsWith(".")) {
				// The point and the digits after it, or neither
				builder.appendFraction(ChronoField.NANO_OF_SECOND, 0, 9, true);
			} else {
				builder.appendValueReduced(ChronoField.YEAR, 2, 2, LocalDate.now().minusYears(YEARS_BACK));
			}
			copied = part.end();
		}
		builder.appendPattern(pattern.substring(copied));

		// The parts of the time the pattern does not have are 0. An hour on a 12 hour
		// clock is still an hour, and A and N count the whole time since midnight.
		String letters = QUOTED_TEXT.matcher(pattern).replaceAll("");
		if (!hasAny(letters, "AN")) {
			if (!hasAny(letters, "HhKk")) {
				builder.parseDefaulting(ChronoField.HOUR_OF_DAY, 0);
			}
			if (!hasAny(letters, "m")) {
				builder.parseDefaulting(ChronoField.MINUTE_OF_HOUR, 0);
			}
			if (!hasAny(letters, "s")) {
				builder.parseDefaulting(ChronoField.SECOND_OF_MINUTE, 0);
			}
		}
		return builder.toFormatter(Locale.ENGLISH);
	}

	/**
	 * Whether a pattern has any of the letters given.
	 *
	 * @param pattern the pattern, without its quoted text
	 * @param letters the letters
	 * @return whether it has one of them
	 */
	private static boolean hasAny(String pattern, String letters) {
		return letters.chars().anyMatch(letter -> pattern.indexOf(letter) >= 0);
	}
}
