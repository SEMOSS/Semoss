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

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import dev.hardwood.HardwoodContext;
import dev.hardwood.InputFile;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.ParquetReadException;
import dev.hardwood.reader.RowReader;
import dev.hardwood.schema.ColumnSchema;
import dev.hardwood.schema.FileSchema;
import prerna.algorithm.api.SemossDataType;
import prerna.om.HeadersException;

/**
 * Reads a parquet file row by row with Hardwood, for loading it into a frame,
 * and predicts the SEMOSS data type of each column. Only flat files, where
 * every column is a single value, are supported.
 */
public class ParquetFileHelper {

	private static final Logger classLogger = LogManager.getLogger(ParquetFileHelper.class);

	private static final String COMPLEX_TYPES_NOT_SUPPORTED = "Complex types not supported.";

	private String fileLocation = null;
	private ParquetFileReader fileReader = null;
	private RowReader rowReader = null;
	private FileSchema schema = null;
	// how each column is read, in file order
	private ParquetColumnType[] columnTypes = null;
	// we need to keep two sets of headers
	// we will keep the headers as is within the physical file
	private String[] allParquetHeaders = null;
	// that is all good and all, but when we have duplicates, it
	// messes things up. to reduce complexity elsewhere, we will just
	// create a new unique csv headers string[] to store the values
	// this will in essence become the new "physical names" for each column
	private List<String> newUniqueParquetHeaders = null;

	// keep track of integer with values s.t. we can easily reset to get all the
	// values without getting an error when there are duplicate headers within the
	// univocity api
	// this will literally be [0,1,2,3,...,n] where n = number of columns - 1
	private Integer[] headerIntegerArray = null;

	// keep track of the current headers being used
	public String[] currHeaders = null;

	/*
	 * THIS IS REALLY ANNOYING In thick client, need to know if the last column is
	 * the path to the prop file location for csv upload
	 */
	private boolean propFileExists = false;

	/**
	 * Holds the Hardwood context every parquet read shares, with its pool of decode
	 * threads. It is created the first time a parquet file is read, and its threads
	 * are daemon threads.
	 */
	private static final class SharedHardwoodContext {
		private static final HardwoodContext INSTANCE = HardwoodContext.create();
	}

	/**
	 * How the values of one parquet column are read, and the SEMOSS data type they
	 * load as. It is decided once per column from the column's physical and logical
	 * type.
	 */
	private enum ParquetColumnType {
		BOOLEAN(SemossDataType.BOOLEAN), INT(SemossDataType.INT), LONG(SemossDataType.INT),
		FLOAT(SemossDataType.DOUBLE), DOUBLE(SemossDataType.DOUBLE), DECIMAL(SemossDataType.DOUBLE),
		DATE(SemossDataType.DATE), UTC_TIMESTAMP(SemossDataType.TIMESTAMP), LOCAL_TIMESTAMP(SemossDataType.TIMESTAMP),
		UUID(SemossDataType.STRING), STRING(SemossDataType.STRING);

		private final SemossDataType semossType;

		ParquetColumnType(SemossDataType semossType) {
			this.semossType = semossType;
		}

		/**
		 * Picks how a column is read from its physical type and its logical type
		 * annotation.
		 *
		 * @param column The column's schema
		 * @return How the column's values are read
		 */
		static ParquetColumnType of(ColumnSchema column) {
			LogicalType logicalType = column.logicalType();
			// a decimal can be stored as INT32, INT64
			// or bytes and reads the same way from each
			if (logicalType instanceof LogicalType.DecimalType) {
				return DECIMAL;
			}
			return switch (column.type()) {
			case BOOLEAN -> BOOLEAN;
			case INT32 -> logicalType instanceof LogicalType.DateType ? DATE : INT;
			case INT64 -> {
				if (logicalType instanceof LogicalType.TimestampType timestamp) {
					yield timestamp.isAdjustedToUTC() ? UTC_TIMESTAMP : LOCAL_TIMESTAMP;
				}
				yield LONG;
			}
			// INT96 holds the UTC timestamps that Spark, Hive and Impala write by default
			case INT96 -> UTC_TIMESTAMP;
			case FLOAT -> FLOAT;
			case DOUBLE -> DOUBLE;
			case BYTE_ARRAY, FIXED_LEN_BYTE_ARRAY -> logicalType instanceof LogicalType.UuidType ? UUID : STRING;
			};
		}

		/**
		 * Reads this column's value from the row the reader is on.
		 *
		 * @param row         The row reader, positioned on a row
		 * @param columnIndex The column's index in the file
		 * @return The value, or null when the row holds none
		 */
		Object read(RowReader row, int columnIndex) {
			if (row.isNull(columnIndex)) {
				return null;
			}
			return switch (this) {
			case BOOLEAN -> row.getBoolean(columnIndex);
			case INT -> row.getInt(columnIndex);
			case LONG -> row.getLong(columnIndex);
			case FLOAT -> row.getFloat(columnIndex);
			case DOUBLE -> row.getDouble(columnIndex);
			case DECIMAL -> row.getDecimal(columnIndex).doubleValue();
			case DATE -> row.getDate(columnIndex);
			// UTC instants load as their UTC wall clock time
			case UTC_TIMESTAMP -> LocalDateTime.ofInstant(row.getTimestamp(columnIndex), ZoneOffset.UTC);
			case LOCAL_TIMESTAMP -> row.getLocalTimestamp(columnIndex);
			case UUID -> row.getUuid(columnIndex).toString();
			case STRING -> row.getString(columnIndex);
			};
		}
	}

	/**
	 * Creates a helper with no file open. Call parse to open one.
	 */
	public ParquetFileHelper() {

	}

	/**
	 * Returns whether the path names a parquet file, by its extension.
	 *
	 * @param filePath The path of the file
	 * @return true when the path ends in .parquet, in any case
	 */
	public static boolean isParquetFile(String filePath) {
		String file = filePath.toLowerCase();
		if (file.endsWith(".parquet")) {
			return true;
		}
		return false;
	}

	/**
	 * Opens a parquet file and collects its headers.
	 *
	 * @param fileLocation The path of the parquet file
	 * @throws UnsupportedOperationException for nested or repeated columns
	 */
	public void parse(String fileLocation) {
		this.fileLocation = fileLocation;
		createReader();
		collectHeaders();
	}

	/**
	 * Returns the current headers, the ones getNextRow reads, collecting them from
	 * the file first when needed.
	 *
	 * @return The headers, in the order getNextRow returns their values
	 */
	public String[] getHeaders() {
		if (this.currHeaders == null) {
			collectHeaders();
			return this.newUniqueParquetHeaders.toArray(new String[this.newUniqueParquetHeaders.size()]);
		}
		return this.currHeaders;
	}

	/**
	 * Opens the file, reads its schema, and creates a row reader positioned before
	 * the first row.
	 *
	 * @throws UnsupportedOperationException for nested or repeated columns
	 */
	private void createReader() {
		try {
			this.fileReader = ParquetFileReader.open(InputFile.of(Path.of(this.fileLocation)),
					SharedHardwoodContext.INSTANCE);
			this.schema = this.fileReader.getFileSchema();
			if (!this.schema.isFlatSchema()) {
				clear();
				throw new UnsupportedOperationException(COMPLEX_TYPES_NOT_SUPPORTED);
			}
			this.columnTypes = new ParquetColumnType[this.schema.getColumnCount()];
			for (int i = 0; i < this.columnTypes.length; i++) {
				this.columnTypes[i] = ParquetColumnType.of(this.schema.getColumn(i));
			}
			this.rowReader = this.fileReader.rowReader();
		} catch (IOException e) {
			classLogger.error("Failed to create parquet reader: {}", e.getMessage(), e);
		}
	}

	/**
	 * Reads the column names from the file and makes each one a unique, trimmed
	 * header, which also become the current headers. Does nothing once the headers
	 * are collected.
	 */
	public void collectHeaders() {
		if (allParquetHeaders == null) {
			if (this.fileReader == null) {
				createReader();
			}

			int numCols = this.schema.getColumnCount();
			String[] cols = new String[numCols];
			for (int i = 0; i < numCols; ++i) {
				cols[i] = this.schema.getColumn(i).name();
			}
			allParquetHeaders = cols;

			// need to keep track and make sure our headers are good
			if (allParquetHeaders == null) {
				throw new IllegalArgumentException("No headers found");
			}
			numCols = allParquetHeaders.length;

			// TODO circle back on this
			/*
			 * THIS IS REALLY ANNOYING In thick client, need to know if the last column is
			 * the path to the prop file location for csv upload
			 */
			if (propFileExists) {
				numCols--;
			}
			newUniqueParquetHeaders = new ArrayList<>(numCols);

			// create the integer array s.t. we can reset the value to get in the future
			headerIntegerArray = new Integer[numCols];
			// grab the headerChecker
			HeadersException headerChecker = HeadersException.getInstance();

			for (int colIdx = 0; colIdx < numCols; colIdx++) {
				// just trim all the headers
				allParquetHeaders[colIdx] = allParquetHeaders[colIdx].trim();
				String origHeader = allParquetHeaders[colIdx];
				if (origHeader.trim().isEmpty()) {
					origHeader = "BLANK_HEADER";
				}
				String newHeader = headerChecker.recursivelyFixHeaders(origHeader, newUniqueParquetHeaders);

				// now update the unique headers, as this will be used to match duplications
				newUniqueParquetHeaders.add(newHeader);

				// fill in integer array
				headerIntegerArray[colIdx] = colIdx;
			}

			currHeaders = newUniqueParquetHeaders.toArray(new String[] {});
		}
	}

	/**
	 * Renames headers. A column that already has one of the new names is renamed to
	 * a placeholder, so every header stays unique.
	 *
	 * @param thisFileHeaderChanges New header to the header it replaces
	 */
	public void modifyCleanedHeaders(Map<String, String> thisFileHeaderChanges) {
		// iterate through all sets of oldHeader -> newHeader
		collectHeaders();
		for (String desiredNewHeaderValue : thisFileHeaderChanges.keySet()) {
			String oldHeader = thisFileHeaderChanges.get(desiredNewHeaderValue);

			// since the user may not want all the headers, we only check if new headers are
			// valid
			// based on the headers they want
			// thus, we need to check and see if the newHeaderValue is actually already used
			int newNameIndex = this.newUniqueParquetHeaders.indexOf(desiredNewHeaderValue);
			if (newNameIndex >= 0) {
				// this new header exists
				// lets modify it
				this.newUniqueParquetHeaders.set(newNameIndex, "NOT_USED_COLUMN_1234567890");
			}

			// now we modify what was the old header to be the new header
			int oldHeaderIndex = this.newUniqueParquetHeaders.indexOf(oldHeader);
			this.newUniqueParquetHeaders.set(oldHeaderIndex, desiredNewHeaderValue);
			currHeaders = newUniqueParquetHeaders.toArray(new String[] {});
		}
	}

	/**
	 * Limits each row getNextRow returns to the values of these headers, in this
	 * order.
	 *
	 * @param columns The headers to read
	 */
	public void parseColumns(String[] columns) {
		// map it back to clean columns
		if (newUniqueParquetHeaders == null) {
			collectHeaders();
		}
		// must use index for when there are duplicate values
		Integer[] values = new Integer[columns.length];
		for (int colIdx = 0; colIdx < columns.length; colIdx++) {
			values[colIdx] = newUniqueParquetHeaders.indexOf(columns[colIdx]);
		}
		currHeaders = columns;
	}

	/**
	 * Reads the next row, holding the values of the current headers in their order.
	 *
	 * @return The row's values, or null once every row has been read
	 * @throws UncheckedIOException when the file cannot be read any further
	 */
	public Object[] getNextRow() {
		try {
			if (!this.rowReader.hasNext()) {
				return null;
			}
			this.rowReader.next();
		} catch (IOException e) {
			throw new UncheckedIOException("Failed to read the next row of the parquet file: " + e.getMessage(), e);
		}

		Object[] row = new Object[this.currHeaders.length];
		for (int i = 0; i < this.currHeaders.length; i++) {
			int columnIndex = this.newUniqueParquetHeaders.indexOf(this.currHeaders[i]);
			row[i] = this.columnTypes[columnIndex].read(this.rowReader, columnIndex);
		}
		return row;
	}

	/**
	 * Closes the file and opens it again, so the next row read is the first row.
	 */
	public void reset() {
		clear();
		createReader();
	}

	/**
	 * Closes the row reader and the file. The shared Hardwood context stays open
	 * for other reads.
	 */
	public void clear() {
		if (this.rowReader != null) {
			// the file below is closed even when the row reader cannot be
			try {
				this.rowReader.close();
			} catch (IOException e) {
				classLogger.error("Failed to close parquet row reader: {}", e.getMessage(), e);
			}
			this.rowReader = null;
		}
		if (this.fileReader != null) {
			try {
				this.fileReader.close();
			} catch (IOException e) {
				classLogger.error("Failed to close parquet reader: {}", e.getMessage(), e);
			}
			this.fileReader = null;
		}
	}

	/**
	 * Returns the headers of the parquet file, each with the SEMOSS data type its
	 * values load as. Only the file's footer is read.
	 *
	 * @param fileLocation The path of the parquet file
	 * @return Each header with its data type, in file order
	 * @throws IOException                   when the file cannot be read or is
	 *                                       damaged
	 * @throws UnsupportedOperationException for nested or repeated columns
	 */
	public static Map<String, SemossDataType> getHeadersAndDataTypes(String fileLocation) throws IOException {
		try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(Path.of(fileLocation)),
				SharedHardwoodContext.INSTANCE)) {
			FileSchema fileSchema = reader.getFileSchema();
			if (!fileSchema.isFlatSchema()) {
				throw new UnsupportedOperationException(COMPLEX_TYPES_NOT_SUPPORTED);
			}

			Map<String, SemossDataType> headersPlusDataTypes = new LinkedHashMap<>();
			for (ColumnSchema column : fileSchema.getColumns()) {
				headersPlusDataTypes.put(column.name(), ParquetColumnType.of(column).semossType);
			}
			return headersPlusDataTypes;
		} catch (ParquetReadException e) {
			throw new IOException("Failed to read the parquet file: " + e.getMessage(), e);
		}
	}

}
