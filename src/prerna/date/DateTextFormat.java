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

import java.time.DateTimeException;
import java.time.Month;
import java.time.Year;
import java.time.ZoneOffset;
import java.time.format.TextStyle;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * A format that a date is written in, worked out from its text.
 * {@code 2024-03-15 10:30} has the format {@code yyyy-MM-dd HH:mm}.
 *
 * <p>
 * Text can fit more than one format: {@code 3/4/2024} is March 4 written as
 * {@code M/d/yyyy} and April 3 written as {@code d/M/yyyy}. {@link #findAll}
 * gives every format that fits, with the month before the day first, and
 * {@link DateColumnFormat} uses the rest of a column to choose.
 * </p>
 *
 * <p>
 * Text counts as a date when it has a day, a month and a year, and the calendar
 * has that day. Text that is as likely to be something else is not a date, such
 * as {@code 20240315}, {@code 1/2} and {@code Mar 2024}.
 * </p>
 *
 * @param day  the pattern of the day in its five pieces, such as {@code MM},
 *             {@code /}, {@code dd}, {@code /} and {@code yyyy}
 * @param time the format of the time, or null when the text has none
 */
record DateTextFormat(List<String> day, Time time) {

	/** The orders a day is written in, the ones to choose first at the start */
	private static final List<String> ORDERS = List.of("Mdy", "dMy", "yMd", "ydM");

	private static final Map<String, Month> SHORT_MONTHS = monthsByName(TextStyle.SHORT);
	private static final Map<String, Month> FULL_MONTHS = monthsByName(TextStyle.FULL);

	/** A day in three parts, numbers or a month's name, and what separates them */
	private static final String DAY = "(?<first>\\d{1,4}|[a-z]{3,9})(?<gap>[ /-])"
			+ "(?<second>\\d{1,2}|[a-z]{3,9})(?<nextGap>,? |[/-])(?<third>\\d{1,4})";

	/** A time of day, with what separates it from the day before it */
	private static final String TIME = "(?<separator>[ T])(?<hour>\\d{1,2}):(?<minute>\\d{2})"
			+ "(?::(?<seconds>\\d{2})(?:\\.(?<fraction>\\d{1,9}))?)?"
			+ "(?<amPm> ?[AP]M)?(?<offset> ?(?:Z|[+-]\\d{2}(?::?\\d{2})?))?";

	private static final Pattern DATE = Pattern.compile(DAY + "(?:" + TIME + ")?", Pattern.CASE_INSENSITIVE);

	/**
	 * The format of a time of day.
	 *
	 * @param separator      what separates the time from the day, a space or
	 *                       {@code 'T'}
	 * @param hour           the pattern of the hour, {@code H} on a 24 hour clock
	 *                       and {@code h} on a 12 hour one
	 * @param hasSeconds     whether the time has seconds
	 * @param fractionDigits how many digits its fraction of a second has
	 * @param amPm           the pattern of AM or PM, or an empty string
	 * @param offset         the pattern of the offset, or an empty string
	 */
	record Time(String separator, String hour, boolean hasSeconds, int fractionDigits, String amPm, String offset) {

		/**
		 * The time as a pattern, starting with what separates it from the day.
		 *
		 * @return the pattern
		 */
		private String pattern() {
			return separator + hour + ":mm" + (hasSeconds ? ":ss" : "")
					+ (fractionDigits > 0 ? "." + "S".repeat(fractionDigits) : "") + amPm + offset;
		}

		/**
		 * The format that reads the times written in this one and in another. A time
		 * can leave out its seconds or their fraction, so the longer one reads both.
		 *
		 * @param other the other format
		 * @return the format, or null when no one format reads both
		 */
		private Time merge(Time other) {
			String mergedHour = mergeLetters(hour, other.hour);
			if (mergedHour == null || !separator.equals(other.separator) || !amPm.equals(other.amPm)
					|| !offset.equals(other.offset)) {
				return null;
			}
			return new Time(separator, mergedHour, hasSeconds || other.hasSeconds,
					Math.max(fractionDigits, other.fractionDigits), amPm, offset);
		}
	}

	/**
	 * Finds the formats that a date can be written in, going by its text.
	 *
	 * @param text the text, with no spaces around it
	 * @return the formats, the one to choose first at the start; empty when the
	 *         text is not a date
	 */
	static List<DateTextFormat> findAll(String text) {
		Matcher date = DATE.matcher(text);
		if (!date.matches() || !hasValidGaps(date)) {
			return List.of();
		}
		Time time = null;
		if (date.group("hour") != null) {
			time = findTime(date);
			if (time == null) {
				return List.of();
			}
		}

		List<String> parts = List.of(date.group("first"), date.group("second"), date.group("third"));
		List<DateTextFormat> formats = new ArrayList<>();
		for (String order : ORDERS) {
			String month = parts.get(order.indexOf('M'));
			String day = parts.get(order.indexOf('d'));
			String year = parts.get(order.indexOf('y'));
			int daysInMonth = findDaysInMonth(year, month);
			int dayOfMonth = isNumber(day) && day.length() <= 2 ? Integer.parseInt(day) : 0;
			// 31/02/24 is a mistyped day in February 2024. Reading it with the year first,
			// as 2031, would move every other date in its column to a wrong year.
			if (order.endsWith("y") && daysInMonth > 0 && dayOfMonth > daysInMonth && dayOfMonth <= 31) {
				return List.of();
			}
			if (dayOfMonth < 1 || dayOfMonth > daysInMonth) {
				continue;
			}
			// May is both a short and a full name, so it fits a format for each
			for (String monthLetters : findMonthLetters(month)) {
				Map<Character, String> letters = Map.of('M', monthLetters, 'd', "d".repeat(day.length()), 'y',
						"y".repeat(year.length()));
				formats.add(new DateTextFormat(List.of(letters.get(order.charAt(0)), date.group("gap"),
						letters.get(order.charAt(1)), date.group("nextGap"), letters.get(order.charAt(2))), time));
			}
		}
		return formats;
	}

	/**
	 * The format as a pattern in the letters of
	 * {@link java.time.format.DateTimeFormatter}.
	 *
	 * @return the pattern, such as {@code yyyy-MM-dd HH:mm:ss}
	 */
	String pattern() {
		return String.join("", day) + (time == null ? "" : time.pattern());
	}

	/**
	 * Whether the format has a time of day.
	 *
	 * @return whether it has one
	 */
	boolean hasTime() {
		return time != null;
	}

	/**
	 * The format that reads the dates written in this one and in another, such as
	 * {@code M/d/yyyy} for {@code MM/dd/yyyy} and {@code M/d/yyyy}. A date can
	 * leave out its time, so a format with one reads both.
	 *
	 * @param other the other format
	 * @return the format, or null when no one format reads both
	 */
	DateTextFormat merge(DateTextFormat other) {
		List<String> mergedDay = new ArrayList<>();
		for (int i = 0; i < day.size(); i++) {
			String merged = mergeLetters(day.get(i), other.day.get(i));
			if (merged == null) {
				return null;
			}
			mergedDay.add(merged);
		}
		if (time == null || other.time == null) {
			return new DateTextFormat(mergedDay, time == null ? other.time : time);
		}
		Time mergedTime = time.merge(other.time);
		return mergedTime == null ? null : new DateTextFormat(mergedDay, mergedTime);
	}

	/**
	 * The letters that read the numbers two sets of letters read. A single letter
	 * reads one or two digits, and a double one reads two, so {@code M} reads what
	 * {@code M} and {@code MM} do.
	 *
	 * @param letters the letters, such as {@code MM}, or what separates two numbers
	 * @param other   the others
	 * @return the letters, or null when neither reads both
	 */
	private static String mergeLetters(String letters, String other) {
		if (letters.equals(other)) {
			return letters;
		}
		String shorter = letters.length() < other.length() ? letters : other;
		String longer = letters.length() < other.length() ? other : letters;
		return shorter.length() == 1 && longer.equals(shorter.repeat(2)) ? shorter : null;
	}

	/**
	 * Whether the parts of the day are separated the way a date's are: by the same
	 * character, or as in {@code Mar 15, 2024}. Numbers with only spaces between
	 * them are not a date.
	 *
	 * @param date the match of the text
	 * @return whether they are
	 */
	private static boolean hasValidGaps(Matcher date) {
		String gap = date.group("gap");
		String nextGap = date.group("nextGap");
		if (!gap.equals(" ")) {
			return nextGap.equals(gap);
		}
		boolean hasMonthName = !isNumber(date.group("first")) || !isNumber(date.group("second"));
		return hasMonthName && nextGap.endsWith(" ");
	}

	/**
	 * Works out the format of the time.
	 *
	 * @param date the match of a text with a time
	 * @return the format, or null when there is no such time, such as 25:00
	 */
	private static Time findTime(Matcher date) {
		String amPm = date.group("amPm");
		int hour = Integer.parseInt(date.group("hour"));
		boolean hourExists = amPm == null ? hour <= 23 : hour >= 1 && hour <= 12;
		String seconds = date.group("seconds");
		if (!hourExists || Integer.parseInt(date.group("minute")) > 59
				|| seconds != null && Integer.parseInt(seconds) > 59) {
			return null;
		}
		String offset = findOffsetLetters(date.group("offset"));
		if (offset == null) {
			return null;
		}
		String fraction = date.group("fraction");
		return new Time(date.group("separator").equals(" ") ? " " : "'T'",
				(amPm == null ? "H" : "h").repeat(date.group("hour").length()), seconds != null,
				fraction == null ? 0 : fraction.length(), amPm == null ? "" : amPm.startsWith(" ") ? " a" : "a",
				offset);
	}

	/**
	 * Works out the pattern of an offset: {@code X} for {@code +05}, {@code XX} for
	 * {@code +0530}, and {@code XXX} for {@code +05:30} or {@code Z}.
	 *
	 * @param text the offset with the space before it, if any, or null for none
	 * @return the pattern, empty for none, or null when there is no such offset
	 */
	private static String findOffsetLetters(String text) {
		if (text == null) {
			return "";
		}
		String offset = text.trim();
		try {
			ZoneOffset.of(offset.toUpperCase(Locale.ENGLISH));
		} catch (DateTimeException e) {
			// Farther from UTC than any place is, such as +99:00
			return null;
		}
		String letters = switch (offset.length()) {
		case 3 -> "X";
		case 5 -> "XX";
		default -> "XXX";
		};
		return text.startsWith(" ") ? " " + letters : letters;
	}

	/**
	 * Works out the patterns of a month.
	 *
	 * @param month the month as it is written, which is a real one
	 * @return the patterns
	 */
	private static List<String> findMonthLetters(String month) {
		if (isNumber(month)) {
			return List.of("M".repeat(month.length()));
		}
		List<String> letters = new ArrayList<>();
		String name = month.toLowerCase(Locale.ENGLISH);
		if (SHORT_MONTHS.containsKey(name)) {
			letters.add("MMM");
		}
		if (FULL_MONTHS.containsKey(name)) {
			letters.add("MMMM");
		}
		return letters;
	}

	/**
	 * Finds how many days a month has in a year.
	 *
	 * @param year  the year, in two or four digits
	 * @param month the month, as a number or a name
	 * @return the number of days, or 0 when there is no such year or month
	 */
	private static int findDaysInMonth(String year, String month) {
		if (!isNumber(year) || year.length() != 2 && year.length() != 4) {
			return 0;
		}
		Month monthOfYear = findMonth(month);
		int fullYear = Integer.parseInt(year);
		if (year.length() == 2) {
			fullYear = DateTextReader.fullYear(fullYear);
		}
		return monthOfYear != null && fullYear >= 1 ? monthOfYear.length(Year.isLeap(fullYear)) : 0;
	}

	/**
	 * Finds the month that is written as a number or a name.
	 *
	 * @param month the month as it is written
	 * @return the month, or null when there is no such month
	 */
	private static Month findMonth(String month) {
		if (isNumber(month)) {
			int number = Integer.parseInt(month);
			return month.length() <= 2 && number >= 1 && number <= 12 ? Month.of(number) : null;
		}
		String name = month.toLowerCase(Locale.ENGLISH);
		return SHORT_MONTHS.getOrDefault(name, FULL_MONTHS.get(name));
	}

	/**
	 * Whether a part of the day is a number rather than a name.
	 *
	 * @param part the part, all digits or all letters
	 * @return whether it is a number
	 */
	private static boolean isNumber(String part) {
		return Character.isDigit(part.charAt(0));
	}

	/**
	 * The months by their names in English, in lower case.
	 *
	 * @param style whether to use the short names or the full ones
	 * @return the months
	 */
	private static Map<String, Month> monthsByName(TextStyle style) {
		return Arrays.stream(Month.values()).collect(Collectors.toMap(
				month -> month.getDisplayName(style, Locale.ENGLISH).toLowerCase(Locale.ENGLISH), Function.identity()));
	}
}
