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
package prerna.poi.main.helper;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedStatic;

import dev.hardwood.HardwoodContext;
import dev.hardwood.InputFile;
import dev.hardwood.OutputFile;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.LogicalType.TimeUnit;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowReader;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ParquetFileWriter;
import prerna.algorithm.api.SemossDataType;

/**
 * Reads real parquet files, written by each test, and checks what happens when
 * a file cannot be read or closed.
 */
class ParquetFileHelperUnitTests {

	private static final FileSchema SCHEMA = FileSchema.builder("orders")
			.primitive("id", PhysicalType.INT64, RepetitionType.REQUIRED)
			.primitive("customer", LogicalType.string(), RepetitionType.OPTIONAL)
			.primitive("price", LogicalType.decimal(9, 2), RepetitionType.OPTIONAL)
			.primitive("paid", PhysicalType.BOOLEAN, RepetitionType.OPTIONAL)
			.primitive("ordered", LogicalType.date(), RepetitionType.OPTIONAL)
			.primitive("shipped", LogicalType.timestamp(true, TimeUnit.MICROS), RepetitionType.OPTIONAL).build();

	@TempDir
	Path folder;

	@Test
	void getNextRow_returnsTheValuesOfEveryRowAndThenNull() throws IOException {
		ParquetFileHelper helper = new ParquetFileHelper();
		helper.parse(writeOrders());

		assertArrayEquals(new String[] { "id", "customer", "price", "paid", "ordered", "shipped" },
				helper.getHeaders());
		assertArrayEquals(new Object[] { 1L, "Ann", 12.5, true, LocalDate.of(2026, 1, 2),
				LocalDateTime.of(2026, 1, 3, 4, 5, 6) }, helper.getNextRow());
		assertArrayEquals(new Object[] { 2L, null, null, null, null, null }, helper.getNextRow());
		assertNull(helper.getNextRow());
		helper.clear();
	}

	@Test
	void getNextRow_returnsOnlyTheChosenColumnsInTheirOrder() throws IOException {
		ParquetFileHelper helper = new ParquetFileHelper();
		helper.parse(writeOrders());
		helper.parseColumns(new String[] { "paid", "id" });

		assertArrayEquals(new Object[] { true, 1L }, helper.getNextRow());
		helper.clear();
	}

	@Test
	void reset_startsAgainAtTheFirstRow() throws IOException {
		ParquetFileHelper helper = new ParquetFileHelper();
		helper.parse(writeOrders());
		helper.getNextRow();
		helper.getNextRow();

		helper.reset();

		assertEquals(1L, helper.getNextRow()[0]);
		helper.clear();
	}

	@Test
	void getHeadersAndDataTypes_mapsEachColumnToItsSemossType() throws IOException {
		Map<String, SemossDataType> expected = new LinkedHashMap<>();
		expected.put("id", SemossDataType.INT);
		expected.put("customer", SemossDataType.STRING);
		expected.put("price", SemossDataType.DOUBLE);
		expected.put("paid", SemossDataType.BOOLEAN);
		expected.put("ordered", SemossDataType.DATE);
		expected.put("shipped", SemossDataType.TIMESTAMP);

		assertEquals(expected, ParquetFileHelper.getHeadersAndDataTypes(writeOrders()));
	}

	@Test
	void getHeadersAndDataTypes_throwsAnIOExceptionForADamagedFile() throws IOException {
		Path file = Path.of(writeOrders());
		byte[] whole = Files.readAllBytes(file);
		Files.write(file, Arrays.copyOf(whole, whole.length / 2));

		assertThrows(IOException.class, () -> ParquetFileHelper.getHeadersAndDataTypes(file.toString()));
	}

	@Test
	void getNextRow_throwsWhenTheFileCannotBeReadAnyFurther() throws IOException {
		IOException cause = new IOException("disk is gone");
		RowReader rows = mock(RowReader.class);
		when(rows.hasNext()).thenThrow(cause);

		try (MockedStatic<ParquetFileReader> files = mockStatic(ParquetFileReader.class)) {
			ParquetFileHelper helper = open(files, mock(ParquetFileReader.class), rows);

			UncheckedIOException thrown = assertThrows(UncheckedIOException.class, helper::getNextRow);
			assertSame(cause, thrown.getCause());
		}
	}

	@Test
	void clear_closesTheFileWhenTheRowReaderCannotBeClosed() throws IOException {
		RowReader rows = mock(RowReader.class);
		doThrow(new IOException("disk is gone")).when(rows).close();
		ParquetFileReader file = mock(ParquetFileReader.class);

		try (MockedStatic<ParquetFileReader> files = mockStatic(ParquetFileReader.class)) {
			open(files, file, rows).clear();
		}

		verify(file).close();
	}

	/**
	 * Opens a helper on a file and a row reader that the test controls.
	 */
	private static ParquetFileHelper open(MockedStatic<ParquetFileReader> files, ParquetFileReader file,
			RowReader rows) throws IOException {
		when(file.getFileSchema()).thenReturn(SCHEMA);
		when(file.rowReader()).thenReturn(rows);
		files.when(() -> ParquetFileReader.open(any(InputFile.class), any(HardwoodContext.class))).thenReturn(file);
		ParquetFileHelper helper = new ParquetFileHelper();
		helper.parse("orders.parquet");
		return helper;
	}

	/**
	 * Writes a file with one full row and one row that holds only its id.
	 */
	private String writeOrders() throws IOException {
		Path file = this.folder.resolve("orders.parquet");
		try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(file), SCHEMA)) {
			writer.rowWriter()
					.writeRow(row -> row.setLong("id", 1).setString("customer", "Ann")
							.setDecimal("price", new BigDecimal("12.50")).setBoolean("paid", true)
							.setDate("ordered", LocalDate.of(2026, 1, 2))
							.setTimestamp("shipped", Instant.parse("2026-01-03T04:05:06Z")));
			writer.rowWriter().writeRow(row -> row.setLong("id", 2).setNull("customer").setNull("price")
					.setNull("paid").setNull("ordered").setNull("shipped"));
		}
		return file.toString();
	}
}
