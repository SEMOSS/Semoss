package prerna.util.gson;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import java.io.ObjectInputStream;
import java.io.Serializable;
import java.math.BigDecimal;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;

import org.junit.jupiter.api.Test;

import prerna.date.SemossDate;
import prerna.util.gson.IHeadersDataRowAdapter.SerializedValuesAndTypes;

class IHeadersDataRowAdapterUnitTests {

	private static boolean made;

	@Test
	void valuesAreTheSameAfterTheyAreReadBack() {
		Object[] values = { "north", null, 1, 2.5, 3L, true, new BigDecimal("10.25"), new Date(0), new Timestamp(5),
				new SemossDate("2020-01-01", "yyyy-MM-dd"), LocalDate.of(2020, 1, 1),
				ZonedDateTime.of(2020, 1, 1, 10, 0, 0, 0, ZoneId.of("America/New_York")),
				new ArrayList<>(List.of("a", new Date(0))), new Object[] { "b", 1 } };

		assertArrayEquals(values, readBack(values));
	}

	@Test
	void aValueOfAnotherClassIsNotMade() {
		made = false;

		assertArrayEquals(new Object[] { null, null },
				readBack(new Object[] { new Other(), new ArrayList<>(List.of(new Other())) }));
		assertFalse(made);
	}

	private static Object[] readBack(Object[] values) {
		SerializedValuesAndTypes stored = IHeadersDataRowAdapter.serializeValues(values);
		return IHeadersDataRowAdapter.deserializeValues(stored.getSerializedValues(), stored.getSerializedValueTypes());
	}

	private static class Other implements Serializable {

		private static final long serialVersionUID = 1L;

		private void readObject(ObjectInputStream in) {
			made = true;
		}
	}
}
