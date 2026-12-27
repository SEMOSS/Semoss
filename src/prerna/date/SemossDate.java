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

import java.io.Serializable;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.temporal.ChronoField;
import java.util.Date;
import java.util.List;
import java.util.Locale;
import java.util.Objects;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.google.gson.annotations.JsonAdapter;

import prerna.util.Utility;
import prerna.util.gson.SemossDateAdapter;

/**
 * A date, or a date and time, in a zone, with the pattern it is written in,
 * such as {@code yyyy-MM-dd}.
 *
 * <p>
 * A date never changes once it is made, so the same one can be used in several
 * queries, frames and threads without copying it:
 * </p>
 * <ul>
 * <li>The class is final, so no subclass can add a value that changes.</li>
 * <li>Every field is set once, when the date is made, and holds a type that
 * never changes itself. The one exception is {@link #formattedDate}, which
 * keeps the text {@link #getFormattedDate()} works out on first use; that text
 * is the same every time, so nobody sees it change.</li>
 * <li>No method changes the date. One that needs another date makes a new
 * one.</li>
 * </ul>
 *
 * <p>
 * A date made from text that cannot be read with its pattern is not valid. It
 * has no date and time, and {@link #getZonedDateTime()},
 * {@link #getFormattedDate()} and the other getters of its value return null.
 * </p>
 */
@JsonAdapter(SemossDateAdapter.class)
public final class SemossDate implements Comparable<SemossDate>, Serializable {

	private static final long serialVersionUID = 1L;

	private static final Logger classLogger = LogManager.getLogger(SemossDate.class);

	private static final String DATE_PATTERN = "yyyy-MM-dd";
	private static final String TIMESTAMP_PATTERN = "yyyy-MM-dd HH:mm:ss";

	/** Writes a date and time, and its fraction of a second when it has one */
	private static final DateTimeFormatter TIMESTAMP_FORMATTER = new DateTimeFormatterBuilder()
			.appendPattern(TIMESTAMP_PATTERN).appendFraction(ChronoField.NANO_OF_SECOND, 0, 9, true)
			.toFormatter(Locale.ENGLISH);

	/**
	 * The text the date was made from, as it was given, or null for a date made
	 * from a time. Java serialization writes the fields by name, so a date that is
	 * already saved needs the names to stay as they are.
	 */
	private final String strDate;
	/** The pattern the date is written in */
	private final String pattern;
	/** The zone the date is in */
	private final ZoneId zoneId;
	/** The date and time in the zone, or null when the text is not a date */
	private final ZonedDateTime zdt;
	/**
	 * The date written in its pattern, kept once {@link #getFormattedDate()} works
	 * it out, or null until then
	 */
	private transient String formattedDate;

	/*
	 * Constructors that name the zone. The ones on text, on an instant with a
	 * pattern, and on a ZonedDateTime set the fields; the others call one of them.
	 */

	/**
	 * Makes a date from text, such as {@code 2024-03-15} with the pattern
	 * {@code yyyy-MM-dd}. An hour, minute or second that the pattern or the end of
	 * the text leaves out is 0. Text that cannot be read with the pattern, or that
	 * names a day its month does not have, makes a date that is not valid.
	 *
	 * @param dateVal the text; null or empty makes a date that is not valid
	 * @param pattern the pattern the text is written in
	 * @param zoneId  the zone the date is in, or null for the application's
	 */
	public SemossDate(String dateVal, String pattern, ZoneId zoneId) {
		this.strDate = dateVal;
		this.pattern = pattern;
		this.zoneId = zoneOrApplicationZone(zoneId);
		this.zdt = parse(dateVal, pattern, this.zoneId);
	}

	/**
	 * Makes a date from a moment in time, written in the pattern given.
	 *
	 * @param instant the moment
	 * @param zoneId  the zone the date is in, or null for the application's
	 * @param pattern the pattern to write the date in; null or blank for
	 *                {@code yyyy-MM-dd} when the moment is midnight in the zone,
	 *                and {@code yyyy-MM-dd HH:mm:ss} otherwise
	 */
	public SemossDate(Instant instant, ZoneId zoneId, String pattern) {
		this.strDate = null;
		this.zdt = instant.atZone(zoneOrApplicationZone(zoneId));
		this.zoneId = this.zdt.getZone();
		if (pattern != null && !pattern.isBlank()) {
			this.pattern = pattern;
		} else if (this.zdt.getHour() == 0 && this.zdt.getMinute() == 0 && this.zdt.getSecond() == 0) {
			this.pattern = DATE_PATTERN;
		} else {
			this.pattern = TIMESTAMP_PATTERN;
		}
	}

	/**
	 * Makes a date from a date and time that has its zone, written in the pattern
	 * given.
	 *
	 * @param zonedDateTime the date and time
	 * @param pattern       the pattern to write the date in
	 */
	public SemossDate(ZonedDateTime zonedDateTime, String pattern) {
		this.strDate = null;
		this.zdt = zonedDateTime;
		this.zoneId = zonedDateTime.getZone();
		this.pattern = pattern;
	}

	/**
	 * Makes a date from a date and time that has its zone, written as
	 * {@code yyyy-MM-dd HH:mm:ss}.
	 *
	 * @param zonedDateTime the date and time
	 */
	public SemossDate(ZonedDateTime zonedDateTime) {
		this(zonedDateTime, TIMESTAMP_PATTERN);
	}

	/**
	 * Makes a date from a moment in time, written as {@code yyyy-MM-dd} when it is
	 * midnight in the zone and as {@code yyyy-MM-dd HH:mm:ss} otherwise.
	 *
	 * @param instant the moment
	 * @param zoneId  the zone the date is in, or null for the application's
	 */
	public SemossDate(Instant instant, ZoneId zoneId) {
		this(instant, zoneId, null);
	}

	/**
	 * Makes a date from a {@link Date}, written in the pattern given.
	 *
	 * @param d       the date; later changes to it do not reach this one
	 * @param pattern the pattern to write the date in; null or blank picks one as
	 *                {@link #SemossDate(Instant, ZoneId, String)} does
	 * @param zoneId  the zone the date is in, or null for the application's
	 */
	public SemossDate(Date d, String pattern, ZoneId zoneId) {
		this(Instant.ofEpochMilli(d.getTime()), zoneId, pattern);
	}

	/**
	 * Makes a date from a database timestamp. The timestamp's own date and time are
	 * kept and read as being in the zone, with no conversion between zones.
	 *
	 * @param dbTimestamp the timestamp; later changes to it do not reach this date
	 * @param zoneId      the zone the database stores its times in, or null for the
	 *                    application's
	 * @param pattern     the pattern to write the date in
	 */
	public SemossDate(java.sql.Timestamp dbTimestamp, ZoneId zoneId, String pattern) {
		this(dbTimestamp.toLocalDateTime().atZone(zoneOrApplicationZone(zoneId)), pattern);
	}

	/**
	 * Makes a date from a time in milliseconds, written as {@code yyyy-MM-dd} when
	 * it is midnight in the zone and as {@code yyyy-MM-dd HH:mm:ss} otherwise.
	 *
	 * @param time   the time, in milliseconds since 1970-01-01 UTC
	 * @param zoneId the zone the date is in, or null for the application's
	 */
	public SemossDate(Long time, ZoneId zoneId) {
		this(Instant.ofEpochMilli(time), zoneId);
	}

	/**
	 * Makes a date from a time in milliseconds, written with or without its time of
	 * day.
	 *
	 * @param time      the time, in milliseconds since 1970-01-01 UTC
	 * @param timestamp whether to write the time of day: true for
	 *                  {@code yyyy-MM-dd HH:mm:ss}, false for {@code yyyy-MM-dd}
	 * @param zoneId    the zone the date is in, or null for the application's
	 */
	public SemossDate(Long time, boolean timestamp, ZoneId zoneId) {
		this(Instant.ofEpochMilli(time).atZone(zoneOrApplicationZone(zoneId)),
				timestamp ? TIMESTAMP_PATTERN : DATE_PATTERN);
	}

	/**
	 * Makes a date from a time in milliseconds, written in the pattern given.
	 *
	 * @param time    the time, in milliseconds since 1970-01-01 UTC
	 * @param pattern the pattern to write the date in
	 * @param zoneId  the zone the date is in, or null for the application's
	 * @throws IllegalArgumentException when the pattern is not a date pattern
	 */
	public SemossDate(Long time, String pattern, ZoneId zoneId) {
		this(Instant.ofEpochMilli(time).atZone(zoneOrApplicationZone(zoneId)), pattern);
		// Writes the date now, so a pattern that cannot write it is refused here
		// rather than when the date is first used
		getFormattedDate();
	}

	/**
	 * Makes a date from a day, at the start of that day in the zone, written as
	 * {@code yyyy-MM-dd}.
	 *
	 * @param localDate the day
	 * @param zoneId    the zone the date is in, or null for the application's
	 */
	public SemossDate(LocalDate localDate, ZoneId zoneId) {
		this(localDate.atStartOfDay(zoneOrApplicationZone(zoneId)), DATE_PATTERN);
	}

	/**
	 * Makes a date from a date and time in the zone, written as
	 * {@code yyyy-MM-dd HH:mm:ss}.
	 *
	 * @param localDateTime the date and time
	 * @param zoneId        the zone the date is in, or null for the application's
	 */
	public SemossDate(LocalDateTime localDateTime, ZoneId zoneId) {
		this(localDateTime.atZone(zoneOrApplicationZone(zoneId)), TIMESTAMP_PATTERN);
	}

	/*
	 * Constructors that take the application's zone. They stay for the queries and
	 * the projects' own code that call them; new code names the zone.
	 */

	/**
	 * Makes a date from a {@link Date} in the application's zone.
	 *
	 * @param d the date
	 * @deprecated use {@link #SemossDate(Instant, ZoneId)}, which names the zone
	 */
	@Deprecated
	public SemossDate(Date d) {
		this(Instant.ofEpochMilli(d.getTime()), applicationZone());
	}

	/**
	 * Makes a date from text in the application's zone.
	 *
	 * @param dateVal the text
	 * @param pattern the pattern the text is written in
	 * @deprecated use {@link #SemossDate(String, String, ZoneId)}, which names the
	 *             zone
	 */
	@Deprecated
	public SemossDate(String dateVal, String pattern) {
		this(dateVal, pattern, applicationZone());
	}

	/**
	 * Makes a date from a {@link Date} in the application's zone, written in the
	 * pattern given.
	 *
	 * @param d       the date
	 * @param pattern the pattern to write the date in
	 * @deprecated use {@link #SemossDate(Date, String, ZoneId)}, which names the
	 *             zone
	 */
	@Deprecated
	public SemossDate(Date d, String pattern) {
		this(Instant.ofEpochMilli(d.getTime()), applicationZone(), pattern);
	}

	/**
	 * Makes a date from a moment in time in the application's zone.
	 *
	 * @param instant the moment
	 * @deprecated use {@link #SemossDate(Instant, ZoneId)}, which names the zone
	 */
	@Deprecated
	public SemossDate(Instant instant) {
		this(instant, applicationZone());
	}

	/**
	 * Makes a date from a time in milliseconds in the application's zone.
	 *
	 * @param time the time, in milliseconds since 1970-01-01 UTC
	 * @deprecated use {@link #SemossDate(Long, ZoneId)}, which names the zone
	 */
	@Deprecated
	public SemossDate(Long time) {
		this(Instant.ofEpochMilli(time), applicationZone());
	}

	/**
	 * Makes a date from a time in milliseconds in the application's zone, written
	 * with or without its time of day.
	 *
	 * @param time      the time, in milliseconds since 1970-01-01 UTC
	 * @param timestamp whether to write the time of day
	 * @deprecated use {@link #SemossDate(Long, boolean, ZoneId)}, which names the
	 *             zone
	 */
	@Deprecated
	public SemossDate(Long time, boolean timestamp) {
		this(time, timestamp, applicationZone());
	}

	/**
	 * Makes a date from a time in milliseconds in the application's zone, written
	 * in the pattern given.
	 *
	 * @param time    the time, in milliseconds since 1970-01-01 UTC
	 * @param pattern the pattern to write the date in
	 * @deprecated use {@link #SemossDate(Long, String, ZoneId)}, which names the
	 *             zone
	 */
	@Deprecated
	public SemossDate(Long time, String pattern) {
		this(time, pattern, applicationZone());
	}

	/**
	 * Makes a date from a day in the application's zone.
	 *
	 * @param localDate the day
	 * @deprecated use {@link #SemossDate(LocalDate, ZoneId)}, which names the zone
	 */
	@Deprecated
	public SemossDate(LocalDate localDate) {
		this(localDate, applicationZone());
	}

	/**
	 * Makes a date from a date and time in the application's zone.
	 *
	 * @param localDateTime the date and time
	 * @deprecated use {@link #SemossDate(LocalDateTime, ZoneId)}, which names the
	 *             zone
	 */
	@Deprecated
	public SemossDate(LocalDateTime localDateTime) {
		this(localDateTime, applicationZone());
	}

	/**
	 * Reads the zone the application runs in, from its settings.
	 *
	 * @return the zone
	 */
	private static ZoneId applicationZone() {
		return ZoneId.of(Utility.getApplicationZoneId());
	}

	/**
	 * Picks the zone of a date that may have been made without one.
	 *
	 * @param zoneId the zone given, or null
	 * @return the zone given, or the application's when there is none
	 */
	private static ZoneId zoneOrApplicationZone(ZoneId zoneId) {
		if (zoneId == null) {
			classLogger.debug("Semoss Date being created without having a valid zone id");
			return applicationZone();
		}
		return zoneId;
	}

	/**
	 * Reads text as a date and time, as {@link DateTextReader} does.
	 *
	 * @param dateVal the text
	 * @param pattern the pattern the text is written in
	 * @param zoneId  the zone the date is in
	 * @return the date and time, or null when the text is null, empty or cannot be
	 *         read with the pattern
	 */
	private static ZonedDateTime parse(String dateVal, String pattern, ZoneId zoneId) {
		// do not even attempt if empty or null
		if (dateVal == null || dateVal.isEmpty()) {
			return null;
		}
		ZonedDateTime dateTime = null;
		try {
			dateTime = DateTextReader.read(dateVal, pattern, zoneId);
		} catch (RuntimeException e) {
			// The pattern is missing or is not a date pattern, or part of the text is
			// out of range, such as month 13
			classLogger.debug("Failed to read the date with the format {}", pattern, e);
		}
		if (dateTime == null) {
			classLogger.warn("Could not parse the date {} with the format {}", Utility.cleanLogString(dateVal),
					pattern);
		}
		return dateTime;
	}

	/**
	 * Java serialization calls this with the date it has read, and uses the date
	 * this returns. A saved date can hold only its text and no date and time, so
	 * its text is read again here.
	 *
	 * @return this date, or one made from its text when it has no date and time
	 */
	private Object readResolve() {
		if (this.zdt == null && this.strDate != null) {
			return new SemossDate(this.strDate, this.pattern, this.zoneId);
		}
		return this;
	}

	/**
	 * The pattern the date is formatted with, such as {@code yyyy-MM-dd}.
	 *
	 * @return the pattern
	 */
	public String getPattern() {
		return this.pattern;
	}

	/**
	 * The zone the date is in.
	 *
	 * @return the zone
	 */
	public ZoneId getZoneId() {
		return this.zoneId;
	}

	/**
	 * The date written in its pattern. A date made from text is written the way it
	 * was given.
	 *
	 * @return the formatted date, or null when the date is not valid
	 */
	public String getFormattedDate() {
		if (this.zdt == null) {
			return null;
		}
		if (this.strDate != null) {
			return this.strDate;
		}
		// Two threads can both find no text yet and both work it out, which is
		// harmless since they get the same text. The field is read once, into a
		// variable, so what is returned is what was checked.
		String formatted = this.formattedDate;
		if (formatted == null) {
			formatted = this.zdt.format(DateTimeFormatter.ofPattern(this.pattern, Locale.ENGLISH));
			this.formattedDate = formatted;
		}
		return formatted;
	}

	/**
	 * The date and time in the date's zone.
	 *
	 * @return the date and time, or null when the date is not valid
	 */
	public ZonedDateTime getZonedDateTime() {
		return this.zdt;
	}

	/**
	 * The moment as a new {@link Date}, which the caller may change.
	 *
	 * @return the date, or null when this one is not valid
	 */
	@Deprecated
	public Date getDate() {
		return this.zdt == null ? null : Date.from(this.zdt.toInstant());
	}

	/**
	 * The date and time in the date's zone, without the zone.
	 *
	 * @return the date and time, or null when the date is not valid
	 */
	public LocalDateTime getLocalDateTime() {
		return this.zdt == null ? null : this.zdt.toLocalDateTime();
	}

	/**
	 * The day in the date's zone, without the time or the zone.
	 *
	 * @return the day, or null when the date is not valid
	 */
	public LocalDate getLocalDate() {
		return this.zdt == null ? null : this.zdt.toLocalDate();
	}

	/**
	 * The date and time a query compares with this date. A date whose pattern has
	 * no time of day, such as {@code yyyy-MM-dd}, stands for its day, so it is the
	 * start of that day even when the date was made from a moment later in it. Any
	 * other date is its own date and time.
	 *
	 * @return the date and time in the date's zone, or null when the date is not
	 *         valid
	 */
	public LocalDateTime getQueryDateTime() {
		if (this.zdt == null) {
			return null;
		}
		return patternHasTime() ? getLocalDateTime() : getLocalDate().atStartOfDay();
	}

	/**
	 * Get the date in a requested format
	 * 
	 * @param requestedPattern
	 * @return
	 */
	public String getFormatted(String requestedPattern) {
		if (getZonedDateTime() == null) {
			return null;
		}

		DateTimeFormatter formatter = new DateTimeFormatterBuilder().appendPattern(requestedPattern)
				.parseDefaulting(ChronoField.HOUR_OF_DAY, 0).parseDefaulting(ChronoField.MINUTE_OF_HOUR, 0)
				.parseDefaulting(ChronoField.SECOND_OF_MINUTE, 0).toFormatter(Locale.ENGLISH);
		return getZonedDateTime().format(formatter);
	}

	/**
	 * The date and time written as {@code yyyy-MM-dd HH:mm:ss}, with the fraction
	 * of a second after it when it has one, such as
	 * {@code 2024-03-15 10:30:45.123}.
	 *
	 * @return the date and time, or null when the date is not valid
	 */
	public String getFormattedTimestamp() {
		return this.zdt == null ? null : this.zdt.format(TIMESTAMP_FORMATTER);
	}

	/**
	 * Determine if this has a time portion
	 * 
	 * @return
	 */
	public boolean patternHasTime() {
		if (this.pattern.contains("H") || this.pattern.contains("m") || this.pattern.contains("s")) {
			return true;
		}
		return false;
	}

	/**
	 * Use patternHasTime() instead of this method
	 * 
	 * @return
	 */
	@Deprecated
	public boolean hasTime() {
		return patternHasTime();
	}

	/**
	 * Whether the date has a time of day other than midnight, so 09:30:00 has one
	 * and 00:00:00 does not.
	 *
	 * @return true when any of the hour, minute, second or nanosecond is not zero
	 */
	public boolean dateHasTimeNotZero() {
		if (getZonedDateTime() == null) {
			return false;
		}
		return !this.zdt.toLocalTime().equals(LocalTime.MIDNIGHT);
	}

	@Override
	public String toString() {
		return getFormattedDate();
	}

	/**
	 * The date's text and its pattern, to check how a date was read. A date that is
	 * not valid shows the text it was made from. The text is null when the pattern
	 * cannot write the date.
	 *
	 * @return the text and the pattern, such as {@code 2024-03-15 ::: yyyy-MM-dd}
	 */
	public String testToString() {
		String text = this.strDate;
		if (text == null) {
			try {
				text = getFormattedDate();
			} catch (RuntimeException e) {
				// The pattern is missing or is not a date pattern. It is shown beside the
				// missing text, which is what this method is for.
				classLogger.debug("Could not write the date with the format {}", this.pattern, e);
			}
		}
		return text + " ::: " + this.pattern;
	}

	//////////////////////////////////////////////////////
	//////////////////////////////////////////////////////
	//////////////////////////////////////////////////////
	//////////////////////////////////////////////////////
	//////////////////////////////////////////////////////

	/*
	 * Static methods for manipulation
	 */

	/**
	 * Try to prase the date and get the time for it
	 * 
	 * @param strInput
	 * @param format
	 * @return
	 */
	@Deprecated
	public static Long getTimeForDate(String strInput, String format) {
		classLogger.debug("Semoss Date being created without having a valid zone id");
		return getTimeForDate(strInput, format, ZoneId.of(Utility.getApplicationZoneId()));
	}

	/**
	 * 
	 * @param strInput
	 * @param format
	 * @param zoneId
	 * @return
	 */
	@Deprecated
	public static Long getTimeForDate(String strInput, String format, ZoneId zoneId) {
		SemossDate dateValue = null;
		if (format != null && !format.isEmpty()) {
			dateValue = new SemossDate(strInput, format, zoneId);
		} else {
			dateValue = SemossDate.genDateObj(strInput, zoneId);
		}

		return getTimeForDate(dateValue);
	}

	/**
	 * Try to parse the date and get the time for it
	 * 
	 * @param strInput
	 * @return
	 */
	@Deprecated
	public static Long getTimeForDate(String strInput) {
		classLogger.debug("Semoss Date being created without having a valid zone id");
		return getTimeForDate(strInput, ZoneId.of(Utility.getApplicationZoneId()));
	}

	/**
	 * 
	 * @param strInput
	 * @param zoneId
	 * @return
	 */
	@Deprecated
	public static Long getTimeForDate(String strInput, ZoneId zoneId) {
		SemossDate d = genDateObj(strInput, zoneId);
		if (d != null) {
			if (d.getZonedDateTime() != null) {
				return d.getZonedDateTime().toInstant().toEpochMilli();
			}
		}

		return null;
	}

	/**
	 * Get the date and get the time for it
	 * 
	 * @param d
	 * @return
	 */
	@Deprecated
	public static Long getTimeForDate(SemossDate d) {
		if (d != null) {
			if (d.getZonedDateTime() != null) {
				return d.getZonedDateTime().toInstant().toEpochMilli();
			}
		}

		return null;
	}

	/**
	 * Try to prase the timestamp and get the time for it
	 * 
	 * @param strInput
	 * @param format
	 * @return
	 */
	@Deprecated
	public static Long getTimeForTimestamp(String strInput, String format) {
		classLogger.debug("Semoss Date being created without having a valid zone id");
		return getTimeForTimestamp(strInput, format, ZoneId.of(Utility.getApplicationZoneId()));
	}

	/**
	 * Reads text as a date and time, or a date at the start of its day, and gives
	 * its time in milliseconds.
	 *
	 * @param strInput the text
	 * @param format   the pattern the text is written in, or null or empty to work
	 *                 it out from the text
	 * @param zoneId   the zone the date is in
	 * @return the time, in milliseconds since 1970-01-01 UTC, or null when the text
	 *         is not a date
	 */
	@Deprecated
	public static Long getTimeForTimestamp(String strInput, String format, ZoneId zoneId) {
		if (format == null || format.isEmpty()) {
			return getTimeForTimestamp(strInput, zoneId);
		}
		return getTimeForTimestamp(new SemossDate(strInput, format, zoneId));
	}

	/**
	 * Try to parse the date and get the time for it
	 * 
	 * @param strInput
	 * @return
	 */
	@Deprecated
	public static Long getTimeForTimestamp(String strInput) {
		classLogger.debug("Semoss Date being created without having a valid zone id");
		return getTimeForTimestamp(strInput, ZoneId.of(Utility.getApplicationZoneId()));
	}

	/**
	 * Reads text as a date and time, or a date at the start of its day, and gives
	 * its time in milliseconds.
	 *
	 * @param strInput the text
	 * @param zoneId   the zone the date is in
	 * @return the time, in milliseconds since 1970-01-01 UTC, or null when the text
	 *         is not a date
	 */
	@Deprecated
	public static Long getTimeForTimestamp(String strInput, ZoneId zoneId) {
		return getTimeForTimestamp(genDateOrTimeStampObj(strInput, zoneId));
	}

	/**
	 * Get the date and get the time for it
	 * 
	 * @param d
	 * @return
	 */
	@Deprecated
	public static Long getTimeForTimestamp(SemossDate d) {
		if (d != null) {
			if (d.getZonedDateTime() != null) {
				return d.getZonedDateTime().toInstant().toEpochMilli();
			}
		}

		return null;
	}

	/**
	 * Makes a date from text that has no time of day, in the application's zone.
	 *
	 * @param input the text
	 * @return the date, or null when the text is not a date or has a time of day
	 * @deprecated use {@link #genDateObj(String, ZoneId)}, which names the zone
	 */
	@Deprecated
	public static SemossDate genDateObj(String input) {
		classLogger.debug("Semoss Date being created without having a valid zone id");
		return genDateObj(input, applicationZone());
	}

	/**
	 * Makes a date from text that has no time of day, such as {@code 2024-03-15},
	 * {@code 3/15/2024} or {@code Mar 15, 2024}. Its pattern is worked out from the
	 * text. Text that fits both orders, such as {@code 3/4/2024}, is read with the
	 * month first; {@link DateColumnFormat} finds the order a whole column uses.
	 *
	 * @param input  the text
	 * @param zoneId the zone the date is in, or null for the application's
	 * @return the date, or null when the text is not a date or has a time of day
	 */
	public static SemossDate genDateObj(String input, ZoneId zoneId) {
		SemossDate date = genDateOrTimeStampObj(input, zoneId);
		return date == null || date.patternHasTime() ? null : date;
	}

	/**
	 * Makes a date from text that has a time of day, in the application's zone.
	 *
	 * @param input the text
	 * @return the date, or null when the text is not a date or has no time of day
	 * @deprecated use {@link #genTimeStampDateObj(String, ZoneId)}, which names the
	 *             zone
	 */
	@Deprecated
	public static SemossDate genTimeStampDateObj(String input) {
		classLogger.debug("Semoss Date being created without having a valid zone id");
		return genTimeStampDateObj(input, applicationZone());
	}

	/**
	 * Makes a date from text that has a time of day, such as
	 * {@code 2024-03-15 10:30:00}, {@code 2024-03-15T10:30:00.123Z} or
	 * {@code 3/15/2024 2:30 PM}. Its pattern is worked out from the text, as
	 * {@link #genDateObj(String, ZoneId)} does. A time with an offset is the same
	 * moment in the zone given.
	 *
	 * @param input  the text
	 * @param zoneId the zone the date is in, or null for the application's
	 * @return the date, or null when the text is not a date or has no time of day
	 */
	public static SemossDate genTimeStampDateObj(String input, ZoneId zoneId) {
		SemossDate date = genDateOrTimeStampObj(input, zoneId);
		return date == null || !date.patternHasTime() ? null : date;
	}

	/**
	 * Makes a date from text with or without a time of day, for a value of a
	 * timestamp column, where a date alone is the start of its day. The text is
	 * read as {@link #genDateObj(String, ZoneId)} and
	 * {@link #genTimeStampDateObj(String, ZoneId)} read theirs.
	 *
	 * @param input  the text
	 * @param zoneId the zone the date is in, or null for the application's
	 * @return the date, or null when the text is not a date
	 */
	public static SemossDate genDateOrTimeStampObj(String input, ZoneId zoneId) {
		if (input == null) {
			return null;
		}
		String text = input.trim();
		List<DateTextFormat> formats = DateTextFormat.findAll(text);
		if (formats.isEmpty()) {
			return null;
		}
		SemossDate date = new SemossDate(text, formats.get(0).pattern(), zoneId);
		return date.getZonedDateTime() == null ? null : date;
	}

	@Override
	public int compareTo(SemossDate o) {
		if (getZonedDateTime() == null) {
			return -1;
		}
		if (o.getZonedDateTime() == null) {
			return 1;
		}
		return getZonedDateTime().compareTo(o.getZonedDateTime());
	}

	@Override
	public boolean equals(Object obj) {
		if (obj == null || !(obj instanceof SemossDate)) {
			return false;
		}

		SemossDate o = (SemossDate) obj;
		ZonedDateTime d = o.getZonedDateTime();

		if (getZonedDateTime() == null && d == null) {
			return true;
		} else if (getZonedDateTime() == null || d == null) {
			return false;
		}

		return getZonedDateTime().equals(d);
	}

	@Override
	public int hashCode() {
		// a date that is not valid equals any other that is not valid, so they all
		// have the same hash code
		return Objects.hashCode(this.zdt);
	}

//	public static void main(String[] args) throws Exception {
//		Object d2 = null;
//		if (d2 instanceof SemossDate) {
//			System.out.println("no way");
//		} else {
//			System.out.println("didn't break");
//		}
//
//		String d = "11/5/1991";
//		System.out.println(SemossDate.genDateObj(d).testToString());
//
//		d = "1/5/1991";
//		System.out.println(SemossDate.genDateObj(d).testToString());
//
//		d = "01/22/1991";
//		System.out.println(SemossDate.genDateObj(d).testToString());
//
//		d = "13/12/1991";
//		System.out.println(SemossDate.genDateObj(d).testToString());
//
//		d = "5/15/91";
//		System.out.println(SemossDate.genDateObj(d).testToString());
//
//		d = "Jan-12";
//		System.out.println(SemossDate.genDateObj(d).testToString());
//
//		// d = "January 12th, 2015";
//		// System.out.println(SemossDate.genDateObj(d).testToString());
//
//		d = "Jan 15, 2019";
//		System.out.println(SemossDate.genDateObj(d).testToString());
//
//		d = "1/1/2018";
//		System.out.println(SemossDate.genDateObj(d).testToString());
//
//		d = "2018/1/1";
//		System.out.println(SemossDate.genDateObj(d).testToString());
//
//		d = "2018/1/1 10:20:11";
//		System.out.println(SemossDate.genTimeStampDateObj(d).testToString());
//
//		d = "2018-03-12";
//		System.out.println(SemossDate.genDateObj(d).testToString());
//
//		d = "2018-03-12 10:20:11";
//		System.out.println(SemossDate.genTimeStampDateObj(d).testToString());
//
//		d = "2019-23-12 02:12:21";
//		System.out.println(SemossDate.genTimeStampDateObj(d).testToString());
//	}

}
