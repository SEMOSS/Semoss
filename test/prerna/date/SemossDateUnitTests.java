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

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.sql.Timestamp;
import java.time.*;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Date;
import java.util.List;
import java.util.Locale;

import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import org.junit.jupiter.api.Test;

import prerna.util.Utility;

public class SemossDateUnitTests {
    private static final String TIMESTAMP_PATTERN = "yyyy-MM-dd HH:mm:ss";
    private static final ZoneId NEW_YORK = ZoneId.of("America/New_York");

    SemossDate reactor;
    ZoneId zoneId = ZoneId.systemDefault();

    @Test
    void constructors() {
        Date date = new Date();
        ZonedDateTime time = ZonedDateTime.now();

        reactor = new SemossDate(time);
        assertEquals(time.getYear(), reactor.getZonedDateTime().getYear());
        assertEquals(time.getMonth(), reactor.getZonedDateTime().getMonth());
        assertEquals(time.getDayOfMonth(), reactor.getZonedDateTime().getDayOfMonth());

        reactor = new SemossDate(time, "yyyy-MM-dd'T'HH:mm:ss");
        assertEquals("yyyy-MM-dd'T'HH:mm:ss", reactor.getPattern());
        assertEquals(time.getYear(), reactor.getZonedDateTime().getYear());
        assertEquals(time.getMonth(), reactor.getZonedDateTime().getMonth());
        assertEquals(time.getDayOfMonth(), reactor.getZonedDateTime().getDayOfMonth());

        reactor = new SemossDate(date, "yyyy-MM-dd", null);
        assertEquals("yyyy-MM-dd", reactor.getPattern());
        assertEquals(time.getYear(), reactor.getZonedDateTime().getYear());
        assertEquals(time.getMonth(), reactor.getZonedDateTime().getMonth());
        assertEquals(time.getDayOfMonth(), reactor.getZonedDateTime().getDayOfMonth());
    
        time = ZonedDateTime.now();
        reactor = new SemossDate(LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss")).toString(), "yyyy-MM-dd'T'HH:mm:ss", null);
        assertEquals("yyyy-MM-dd'T'HH:mm:ss", reactor.getPattern());
        assertEquals(time.getYear(), reactor.getZonedDateTime().getYear());
        assertEquals(time.getMonth(), reactor.getZonedDateTime().getMonth());
        assertEquals(time.getDayOfMonth(), reactor.getZonedDateTime().getDayOfMonth());

        // midnight in the zone is a day with no time, whatever zone the tests run in
        reactor = new SemossDate(Instant.parse("2025-01-01T00:00:00Z"), ZoneId.of("UTC"));
        assertEquals("yyyy-MM-dd", reactor.getPattern());
        reactor = new SemossDate(Instant.parse("2025-01-01T05:00:00Z"), ZoneId.of("America/New_York"));
        assertEquals("yyyy-MM-dd", reactor.getPattern());
        reactor = new SemossDate(Instant.parse("2025-01-01T00:00:00Z"), ZoneId.of("America/New_York"));
        assertEquals("yyyy-MM-dd HH:mm:ss", reactor.getPattern());

        Instant instant = Instant.parse("2025-01-01T12:34:56Z");
        time = ZonedDateTime.ofInstant(instant, zoneId);
        reactor = new SemossDate(instant, null);
        assertEquals("yyyy-MM-dd HH:mm:ss", reactor.getPattern());
        assertEquals(time.getYear(), reactor.getZonedDateTime().getYear());
        assertEquals(time.getMonth(), reactor.getZonedDateTime().getMonth());
        assertEquals(time.getDayOfMonth(), reactor.getZonedDateTime().getDayOfMonth());
        assertEquals(time.getHour(), reactor.getZonedDateTime().getHour());
        assertEquals(time.getMinute(), reactor.getZonedDateTime().getMinute());
        assertEquals(time.getSecond(), reactor.getZonedDateTime().getSecond());

        Timestamp stamp = new Timestamp(System.currentTimeMillis());
        time = ZonedDateTime.ofInstant(stamp.toLocalDateTime().toInstant(ZonedDateTime.now(zoneId).getOffset()), zoneId);
        reactor = new SemossDate(stamp, null, "yyyy-MM-dd HH:mm:ss");
        assertEquals("yyyy-MM-dd HH:mm:ss", reactor.getPattern());
        assertEquals(time.getYear(), reactor.getZonedDateTime().getYear());
        assertEquals(time.getMonth(), reactor.getZonedDateTime().getMonth());
        assertEquals(time.getDayOfMonth(), reactor.getZonedDateTime().getDayOfMonth());

        reactor = new SemossDate(System.currentTimeMillis(), zoneId);
        assertEquals("yyyy-MM-dd HH:mm:ss", reactor.getPattern());

        stamp = new Timestamp(System.currentTimeMillis());
        time = ZonedDateTime.ofInstant(stamp.toLocalDateTime().toInstant(ZonedDateTime.now(zoneId).getOffset()), zoneId);
        reactor = new SemossDate(stamp.getTime(), true, null);
        assertEquals("yyyy-MM-dd HH:mm:ss", reactor.getPattern());
        assertEquals(time.getYear(), reactor.getZonedDateTime().getYear());
        assertEquals(time.getMonth(), reactor.getZonedDateTime().getMonth());
        assertEquals(time.getDayOfMonth(), reactor.getZonedDateTime().getDayOfMonth());

        long milSec = System.currentTimeMillis();
        time = Instant.ofEpochMilli(milSec).atZone(zoneId);
        reactor = new SemossDate(System.currentTimeMillis(), false, null);
        assertEquals("yyyy-MM-dd", reactor.getPattern());
        assertEquals(time.getYear(), reactor.getZonedDateTime().getYear());
        assertEquals(time.getMonth(), reactor.getZonedDateTime().getMonth());
        assertEquals(time.getDayOfMonth(), reactor.getZonedDateTime().getDayOfMonth());

        reactor = new SemossDate(System.currentTimeMillis(), "yyyy-MM-dd", null);
        assertEquals("yyyy-MM-dd", reactor.getPattern());
        assertEquals(time.getYear(), reactor.getZonedDateTime().getYear());
        assertEquals(time.getMonth(), reactor.getZonedDateTime().getMonth());
        assertEquals(time.getDayOfMonth(), reactor.getZonedDateTime().getDayOfMonth());

        LocalDate localDate = LocalDate.now();
        time = localDate.atStartOfDay(zoneId);
        reactor = new SemossDate(localDate, null);
        assertEquals("yyyy-MM-dd", reactor.getPattern());
        assertEquals(time.getYear(), reactor.getZonedDateTime().getYear());
        assertEquals(time.getMonth(), reactor.getZonedDateTime().getMonth());
        assertEquals(time.getDayOfMonth(), reactor.getZonedDateTime().getDayOfMonth());

        LocalDateTime localDateTime = LocalDateTime.now();
        time = localDateTime.atZone(zoneId);
        reactor = new SemossDate(localDateTime, null);
        assertEquals("yyyy-MM-dd HH:mm:ss", reactor.getPattern());
        assertEquals(time.getYear(), reactor.getZonedDateTime().getYear());
        assertEquals(time.getMonth(), reactor.getZonedDateTime().getMonth());
        assertEquals(time.getDayOfMonth(), reactor.getZonedDateTime().getDayOfMonth());
    }

    @Test
    void getZonedDateTimeNullReturn() {
        reactor = new SemossDate("", null, null);
        assertNull(reactor.getZonedDateTime());

        reactor = new SemossDate(LocalDateTime.now().toString(), "yyyy-MM-dd'T'HH:mm:ss", null);
        assertNull(reactor.getZonedDateTime());
    }

    @Test
    void getFormattedDate() {
        ZonedDateTime time = ZonedDateTime.now();
        
        reactor = new SemossDate("", null, null);
        assertNull(reactor.getLocalDate());
        assertNull(reactor.getLocalDateTime());

        reactor = new SemossDate(time);
        assertEquals(time.toLocalDate(), reactor.getLocalDate());
        assertEquals(time.toLocalDateTime(), reactor.getLocalDateTime());
    }

    @Test
    void getFormatted() {
        ZonedDateTime time = ZonedDateTime.now();
        
        reactor = new SemossDate("", null, null);
        assertNull(reactor.getFormatted("yyyy-MM-dd"));

        reactor = new SemossDate(time);
        assertEquals(time.format(DateTimeFormatter.ofPattern("yyyy-MM-dd")).toString(), reactor.getFormatted("yyyy-MM-dd"));
    }

    @Test
    void patternHasTime() {
        ZonedDateTime time = ZonedDateTime.now();        
        reactor = new SemossDate(time);
        assertTrue(reactor.patternHasTime());

        reactor = new SemossDate(time, "yyyy-MM-dd");
        assertFalse(reactor.patternHasTime());
    }

    @Test
    void dateHasTimeNotZero() {
        ZonedDateTime zeroTime = ZonedDateTime.of(LocalDate.now(), LocalTime.of(0, 0, 0), zoneId);
        reactor = new SemossDate(zeroTime);
        assertFalse(reactor.dateHasTimeNotZero());

        ZonedDateTime time = ZonedDateTime.of(LocalDate.now(), LocalTime.of(1, 1, 1), zoneId);
        reactor = new SemossDate(time);
        assertTrue(reactor.dateHasTimeNotZero());
    }

    @Test
    void dateHasTimeNotZero_anyPartOfTheTime() {
        // a time on the hour or half hour, as typed into a schedule, has zero seconds
        for (LocalTime time : new LocalTime[] { LocalTime.of(9, 30), LocalTime.of(12, 0), LocalTime.of(0, 0, 1),
                LocalTime.of(0, 0, 0, 1) }) {
            reactor = new SemossDate(ZonedDateTime.of(LocalDate.of(2026, 3, 15), time, zoneId));
            assertTrue(reactor.dateHasTimeNotZero(), time.toString());
        }
    }

    @Test
    void getQueryDateTime_isTheStartOfTheDayWhenThePatternHasNoTime() {
        ZonedDateTime moment = ZonedDateTime.of(2026, 3, 4, 5, 6, 7, 0, ZoneId.of("Asia/Tokyo"));

        assertEquals(LocalDateTime.of(2026, 3, 4, 0, 0), new SemossDate(moment, "yyyy-MM-dd").getQueryDateTime());
        assertEquals(LocalDateTime.of(2026, 3, 4, 5, 6, 7),
                new SemossDate(moment, "dd/MM/yyyy HH:mm:ss").getQueryDateTime());
        assertNull(new SemossDate("not a date", "yyyy-MM-dd", ZoneId.of("UTC")).getQueryDateTime());
    }

    @Test
    void toStringTest() {
        ZonedDateTime time = ZonedDateTime.now();
        reactor = new SemossDate(time);
        assertEquals(time.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss", Locale.ENGLISH)).toString(), reactor.toString());
    }

    @Test
    void testToString() {
        reactor = new SemossDate("2025-01-01", "yyyy-MM-dd", zoneId);
        assertEquals("2025-01-01 ::: yyyy-MM-dd", reactor.testToString());
    }

    @Test
    void genDateObj() {
        assertNull(SemossDate.genDateObj(null, zoneId));

        SemossDate date = SemossDate.genDateObj("01/01/2025", zoneId);
        assertNotNull(date);
        assertEquals("01/01/2025", date.toString());
        
        date = SemossDate.genDateObj("2025-01-01", zoneId);
        assertNotNull(date);
        assertEquals("2025-01-01", date.toString());
        
        date = SemossDate.genDateObj("abcd", zoneId);
        assertNull(date);
    }

    @Test
    void genTimeStampDateObj() {
        assertNull(SemossDate.genTimeStampDateObj(null, zoneId));
        
        SemossDate date = SemossDate.genTimeStampDateObj("12/31/2025 23:59:59", zoneId);
        assertNotNull(date);
        assertEquals("12/31/2025 23:59:59", date.toString());
        
        date = SemossDate.genTimeStampDateObj("2025-12-31 23:59:59", zoneId);
        assertNotNull(date);
        assertEquals("2025-12-31 23:59:59", date.toString());
        
        date = SemossDate.genTimeStampDateObj("abcd", zoneId);
        assertNull(date);
    }

    @Test
    void genDateObj_andGenTimeStampDateObj_eachReadTheirOwnText() {
        assertNull(SemossDate.genDateObj("2024-03-15 10:30:00", NEW_YORK));
        assertNull(SemossDate.genTimeStampDateObj("2024-03-15", NEW_YORK));

        assertEquals("2024-03-15 ::: yyyy-MM-dd", SemossDate.genDateObj(" 2024-03-15 ", NEW_YORK).testToString());
        assertEquals("2024-03-15T10:30:00.123Z ::: yyyy-MM-dd'T'HH:mm:ss.SSSXXX",
                SemossDate.genTimeStampDateObj("2024-03-15T10:30:00.123Z", NEW_YORK).testToString());
    }

    @Test
    void genDateOrTimeStampObj_readsADateAloneAsTheStartOfItsDay() {
        assertEquals(LocalDateTime.of(2024, 3, 15, 0, 0),
                SemossDate.genDateOrTimeStampObj("3/15/2024", NEW_YORK).getLocalDateTime());
        assertEquals(LocalDateTime.of(2024, 3, 15, 14, 30),
                SemossDate.genDateOrTimeStampObj("3/15/2024 2:30 PM", NEW_YORK).getLocalDateTime());
        assertNull(SemossDate.genDateOrTimeStampObj("abcd", NEW_YORK));
        assertNull(SemossDate.genDateOrTimeStampObj(null, NEW_YORK));
    }

    @Test
    void aDayItsMonthDoesNotHave_isNotADate() {
        assertNull(SemossDate.genDateObj("02/31/2024", NEW_YORK));
        assertNull(new SemossDate("02/31/2024", "MM/dd/yyyy", NEW_YORK).getZonedDateTime());
        assertEquals(LocalDate.of(2024, 2, 29), new SemossDate("02/29/2024", "MM/dd/yyyy", NEW_YORK).getLocalDate());
        assertNull(new SemossDate("02/29/2023", "MM/dd/yyyy", NEW_YORK).getZonedDateTime());
    }

    @Test
    void getTimeForTimestamp_readsTheTimeInTheZoneGiven() {
        long time = ZonedDateTime.of(2024, 3, 15, 10, 30, 0, 0, NEW_YORK).toInstant().toEpochMilli();
        assertEquals(time, SemossDate.getTimeForTimestamp("2024-03-15 10:30:00", NEW_YORK));
        assertEquals(time, SemossDate.getTimeForTimestamp("2024-03-15 10:30:00", TIMESTAMP_PATTERN, NEW_YORK));
        assertEquals(time, SemossDate.getTimeForTimestamp("2024-03-15 10:30:00", "", NEW_YORK));

        long day = ZonedDateTime.of(2024, 3, 15, 0, 0, 0, 0, NEW_YORK).toInstant().toEpochMilli();
        assertEquals(day, SemossDate.getTimeForTimestamp("2024-03-15", NEW_YORK));
        assertNull(SemossDate.getTimeForTimestamp("abcd", NEW_YORK));
    }

    @Test
    void getFormattedTimestamp_keepsTheFractionOfASecond() {
        assertEquals("2024-03-15 10:30:45.123",
                SemossDate.genTimeStampDateObj("3/15/2024 10:30:45.123", NEW_YORK).getFormattedTimestamp());
        assertEquals("2024-03-15 10:30:00",
                SemossDate.genTimeStampDateObj("2024-03-15 10:30", NEW_YORK).getFormattedTimestamp());
        assertNull(new SemossDate("abcd", "yyyy-MM-dd", NEW_YORK).getFormattedTimestamp());
    }

    @Test
    void compareTo() {
        ZonedDateTime time = ZonedDateTime.now();
        
        SemossDate compareTo = new SemossDate("", null, null);
        reactor = new SemossDate("", null, null);
        assertEquals(-1, reactor.compareTo(compareTo));

        reactor = new SemossDate(time);
        assertEquals(1, reactor.compareTo(compareTo));

        ZonedDateTime time2 = ZonedDateTime.now();
        compareTo = new SemossDate(time2);
        assertEquals(time.compareTo(time2), reactor.compareTo(compareTo));
    }

    @Test
    void equals() {
        ZonedDateTime time = ZonedDateTime.now();
        reactor = new SemossDate("", null, null);
        
        assertFalse(reactor.equals(null));
        
        
        SemossDate compareTo = new SemossDate("", null, null);
        assertTrue(reactor.equals(compareTo));
        
        reactor = new SemossDate(time);
        assertFalse(reactor.equals(compareTo));

        compareTo = new SemossDate(time);
        assertTrue(reactor.equals(compareTo));

    }

    @Test
    void hashCodeTest() {
        ZonedDateTime time = ZonedDateTime.now();
        reactor = new SemossDate(time);
        assertNotNull(reactor.hashCode());
        assertInstanceOf(Integer.class, reactor.hashCode());
    }

    @Test
    void datesThatAreNotValidHaveTheSameHashCode() {
        SemossDate empty = new SemossDate("", null, NEW_YORK);
        SemossDate unreadable = new SemossDate("nope", "yyyy-MM-dd", NEW_YORK);

        assertEquals(empty, unreadable);
        assertEquals(empty.hashCode(), unreadable.hashCode());
    }

    @Test
    void testToString_showsTheDateMadeFromATimeAndAPatternThatCannotWriteIt() {
        ZonedDateTime time = ZonedDateTime.of(2024, 3, 15, 10, 30, 0, 0, NEW_YORK);

        assertEquals("2024-03-15 10:30:00 ::: yyyy-MM-dd HH:mm:ss", new SemossDate(time).testToString());
        assertEquals("null ::: nope", new SemossDate(time, "nope").testToString());
        assertEquals("nope ::: yyyy-MM-dd", new SemossDate("nope", "yyyy-MM-dd", NEW_YORK).testToString());
    }

    ///
    /// a date never changes
    ///

    /**
     * ValueUtils.isImmutable lets the copies of a query share a date, so nothing in
     * a date may be able to change. A new field must be final and hold a type that
     * never changes. formattedDate is the one exception: it keeps text that is the
     * same every time it is worked out.
     */
    @Test
    void theClassAndItsFieldsAreFinal() {
        assertTrue(Modifier.isFinal(SemossDate.class.getModifiers()));

        List<String> changeable = new ArrayList<>();
        for (Field field : SemossDate.class.getDeclaredFields()) {
            if (!Modifier.isStatic(field.getModifiers()) && !Modifier.isFinal(field.getModifiers())) {
                changeable.add(field.getName());
            }
        }
        assertEquals(List.of("formattedDate"), changeable);
    }

    @Test
    void changingTheDateItWasMadeFromOrGaveOutDoesNotChangeIt() {
        Instant instant = Instant.parse("2024-03-15T14:30:00Z");
        Date date = Date.from(instant);
        Timestamp timestamp = Timestamp.valueOf("2024-03-15 10:30:00");
        SemossDate fromDate = new SemossDate(date, TIMESTAMP_PATTERN, NEW_YORK);
        SemossDate fromTimestamp = new SemossDate(timestamp, NEW_YORK, TIMESTAMP_PATTERN);

        date.setTime(0);
        timestamp.setTime(0);
        fromDate.getDate().setTime(0);

        for (SemossDate made : List.of(fromDate, fromTimestamp)) {
            assertEquals(instant, made.getZonedDateTime().toInstant());
            assertEquals("2024-03-15 10:30:00", made.getFormattedDate());
        }
    }

    ///
    /// Java serialization
    ///

    @Test
    void javaSerializationKeepsADateThatWasNeverFormatted() throws Exception {
        // to the nanosecond, which the pattern leaves out
        SemossDate made = new SemossDate(ZonedDateTime.of(2024, 3, 15, 10, 30, 0, 123456789, NEW_YORK));

        SemossDate read = readBack(write(made));

        assertEquals(made.getZonedDateTime(), read.getZonedDateTime());
        assertEquals(TIMESTAMP_PATTERN, read.getPattern());
        assertEquals(NEW_YORK, read.getZoneId());
        assertEquals("2024-03-15 10:30:00", read.getFormattedDate());
    }

    @Test
    void javaSerializationKeepsTheTextOfADateMadeFromTextAndADateThatIsNotValid() throws Exception {
        SemossDate text = readBack(write(new SemossDate("3/5/24", "M/d/yy", NEW_YORK)));
        assertEquals("3/5/24", text.getFormattedDate());
        assertEquals(LocalDate.of(2024, 3, 5), text.getLocalDate());

        SemossDate notValid = readBack(write(new SemossDate("nope", "yyyy-MM-dd", NEW_YORK)));
        assertNull(notValid.getZonedDateTime());
        assertEquals("nope ::: yyyy-MM-dd", notValid.testToString());
    }

    @Test
    void aSavedDateThatHoldsOnlyItsTextIsReadFromTheText() throws Exception {
        // a serialized date with a text, a pattern and a zone, and no date and time
        byte[] saved = Base64.getDecoder().decode(
                "rO0ABXNyABZwcmVybmEuZGF0ZS5TZW1vc3NEYXRlAAAAAAAAAAECAANMAAdwYXR0ZXJudAASTGphdmEvbGFuZy9T"
                        + "dHJpbmc7TAAHc3RyRGF0ZXEAfgABTAAGem9uZUlkdAASTGphdmEvdGltZS9ab25lSWQ7eHB0ABN5eXl5LU1NLWRk"
                        + "IEhIOm1tOnNzdAATMjAyNC0wMy0xNSAxMDozMDowMHNyAA1qYXZhLnRpbWUuU2VylV2EuhsiSLIMAAB4cHcTBwAQ"
                        + "QW1lcmljYS9OZXdfWW9ya3g=");

        SemossDate read = readBack(saved);

        assertEquals(ZonedDateTime.of(2024, 3, 15, 10, 30, 0, 0, NEW_YORK), read.getZonedDateTime());
        assertEquals("2024-03-15 10:30:00", read.getFormattedDate());
        assertEquals(TIMESTAMP_PATTERN, read.getPattern());
    }

    ///
    /// the constructors that take the application's zone
    ///

    /**
     * Queries and the projects' own code call these, so they stay and give the same
     * date as the ones that name the zone.
     */
    @Test
    void theConstructorsWithoutAZoneUseTheApplicationsZone() {
        ZoneId zone = ZoneId.of(Utility.getApplicationZoneId());
        Instant instant = Instant.parse("2024-03-15T14:30:00Z");
        Long time = instant.toEpochMilli();
        Date date = Date.from(instant);
        LocalDate day = LocalDate.of(2024, 3, 15);
        LocalDateTime dayAndTime = LocalDateTime.of(2024, 3, 15, 10, 30);

        assertSameDate(new SemossDate(instant, zone), new SemossDate(date));
        assertSameDate(new SemossDate("2024-03-15", "yyyy-MM-dd", zone), new SemossDate("2024-03-15", "yyyy-MM-dd"));
        assertSameDate(new SemossDate(date, "yyyy-MM-dd", zone), new SemossDate(date, "yyyy-MM-dd"));
        assertSameDate(new SemossDate(instant, zone), new SemossDate(instant));
        assertSameDate(new SemossDate(time, zone), new SemossDate(time));
        assertSameDate(new SemossDate(time, true, zone), new SemossDate(time, true));
        assertSameDate(new SemossDate(time, "yyyy-MM-dd", zone), new SemossDate(time, "yyyy-MM-dd"));
        assertSameDate(new SemossDate(day, zone), new SemossDate(day));
        assertSameDate(new SemossDate(dayAndTime, zone), new SemossDate(dayAndTime));
    }

    private static void assertSameDate(SemossDate expected, SemossDate actual) {
        assertEquals(expected.getZonedDateTime(), actual.getZonedDateTime());
        assertEquals(expected.getPattern(), actual.getPattern());
        assertEquals(expected.getZoneId(), actual.getZoneId());
        assertEquals(expected.getFormattedDate(), actual.getFormattedDate());
    }

    private static byte[] write(SemossDate date) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
            out.writeObject(date);
        }
        return bytes.toByteArray();
    }

    private static SemossDate readBack(byte[] bytes) throws IOException, ClassNotFoundException {
        try (ObjectInputStream in = new ObjectInputStream(new ByteArrayInputStream(bytes))) {
            return (SemossDate) in.readObject();
        }
    }
}
