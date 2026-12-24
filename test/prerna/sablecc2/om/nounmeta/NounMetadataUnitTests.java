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
package prerna.sablecc2.om.nounmeta;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import prerna.date.SemossDate;
import prerna.query.querystruct.selectors.QueryColumnSelector;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;

/**
 * Covers copying a noun: which values the copy shares, which it gets its own
 * of, and that changing the copy leaves the original as it was.
 */
class NounMetadataUnitTests {

	private static final ZoneId TOKYO = ZoneId.of("Asia/Tokyo");

	@Test
	void copy_sharesAValueThatCannotChange() {
		String text = "text";
		NounMetadata noun = new NounMetadata(text, PixelDataType.CONST_STRING);

		NounMetadata copy = noun.copy();

		assertNotSame(noun, copy);
		assertSame(text, copy.getValue());
		assertEquals(PixelDataType.CONST_STRING, copy.getNounType());
	}

	@Test
	void copy_keepsADatesPatternAndZone() {
		SemossDate date = new SemossDate(ZonedDateTime.of(2026, 3, 4, 5, 6, 7, 0, TOKYO), "dd/MM/yyyy HH:mm:ss");

		SemossDate copied = (SemossDate) new NounMetadata(date, PixelDataType.CONST_TIMESTAMP).copy().getValue();

		assertEquals(date, copied);
		assertEquals("04/03/2026 05:06:07", copied.getFormattedDate());
		assertEquals(TOKYO, copied.getZoneId());
	}

	@Test
	void copy_givesACollectionOfSharedValuesItsOwnList() {
		List<Object> values = new ArrayList<>(Arrays.asList("a", null, 3));
		NounMetadata copy = new NounMetadata(values, PixelDataType.CONST_STRING).copy();

		((List<?>) copy.getValue()).remove("a");

		assertEquals(Arrays.asList(null, 3), copy.getValue());
		assertEquals(Arrays.asList("a", null, 3), values);
	}

	@Test
	void copy_givesAMapItsOwnMap() {
		Map<String, Object> value = new HashMap<>(Map.of("key", "a"));
		NounMetadata copy = new NounMetadata(value, PixelDataType.MAP).copy();

		assertNotSame(value, copy.getValue());
		assertEquals(value, copy.getValue());
	}

	@Test
	void copy_givesASelectorItsOwnSelector() {
		QueryColumnSelector column = new QueryColumnSelector("TABLE__COLUMN");
		NounMetadata copy = new NounMetadata(column, PixelDataType.COLUMN).copy();

		assertNotSame(column, copy.getValue());
		assertEquals("TABLE__COLUMN", ((QueryColumnSelector) copy.getValue()).getQueryStructName());
	}

	@Test
	void copy_givesTheOperationTypesTheirOwnList() {
		NounMetadata noun = new NounMetadata(1, PixelDataType.CONST_INT);

		noun.copy().addAdditionalOpTypes(PixelOperationType.WARNING);

		assertEquals(List.of(PixelOperationType.OPERATION), noun.getOpType());
	}

	@ParameterizedTest
	@ValueSource(doubles = { Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY })
	void copy_readsANumberThatIsNotFiniteAsNull(double number) {
		assertNull(new NounMetadata(number, PixelDataType.CONST_DECIMAL).copy().getValue());
		assertEquals(Arrays.asList(1.5, null),
				new NounMetadata(List.of(1.5, number), PixelDataType.CONST_DECIMAL).copy().getValue());
	}

	@Test
	void copy_readsADateThatIsNotValidAsNull() {
		SemossDate date = new SemossDate("not a date", "yyyy-MM-dd", TOKYO);

		assertNull(new NounMetadata(date, PixelDataType.CONST_DATE).copy().getValue());
	}

	@Test
	void copy_keepsANullValue() {
		NounMetadata copy = new NounMetadata(null, PixelDataType.CONST_TIMESTAMP).copy();

		assertNull(copy.getValue());
		assertEquals(PixelDataType.CONST_TIMESTAMP, copy.getNounType());
	}

	@Test
	void copy_returnsANounOfNullTypeItself() {
		NounMetadata noun = new NounMetadata(null, PixelDataType.NULL_VALUE);

		assertSame(noun, noun.copy());
	}
}
