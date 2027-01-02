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
package prerna.util.gson;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputFilter;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.util.Base64;

import com.google.gson.TypeAdapter;
import com.google.gson.stream.JsonReader;
import com.google.gson.stream.JsonToken;
import com.google.gson.stream.JsonWriter;

import prerna.engine.api.IHeadersDataRow;

public class IHeadersDataRowAdapter extends AbstractSemossTypeAdapter<IHeadersDataRow> {

	/**
	 * The classes that an encoded value can have, which are the ones for a number,
	 * a date and a time, and lists of them
	 */
	private static final ObjectInputFilter VALUE_CLASSES = ObjectInputFilter.Config
			.createFilter("java.lang.*;java.math.*;java.time.*;java.util.*;java.sql.*;prerna.date.SemossDate;!*");

	private enum ValueType {

		// String
		STRING,

		// Null
		NULL,

		// The primitive types
		INT, DOUBLE, LONG, FLOAT, BOOLEAN, CHAR, BYTE, SHORT,

		// Anything else
		ENCODED;
	}

	@Override
	public IHeadersDataRow read(JsonReader in) throws IOException {
		if (in.peek() == JsonToken.NULL) {
			in.nextNull();
			return null;
		}

		// should start with the type
		in.beginObject();
		if (in.peek() != JsonToken.NAME || !in.nextName().equals("type")) {
			throw new IllegalArgumentException("Header is not serialized properly. Must start with type.");
		}

		String headerTypeString = in.nextString();
		IHeadersDataRow.HEADERS_DATA_ROW_TYPE headerType = IHeadersDataRow.convertStringToHeaderType(headerTypeString);

		TypeAdapter<IHeadersDataRow> reader = IHeadersDataRow.getAdapterForHeader(headerType);
		return reader.read(in);
	}

	@Override
	public void write(JsonWriter out, IHeadersDataRow value) throws IOException {
		if (value == null) {
			out.nullValue();
			return;
		}

		// go to the specific instance impl to write it
		IHeadersDataRow.HEADERS_DATA_ROW_TYPE headerType = value.getHeaderType();
		TypeAdapter<IHeadersDataRow> reader = IHeadersDataRow.getAdapterForHeader(headerType);

		reader.write(out, value);
	}

	// Methods for serializing and deserializing row values

	public static SerializedValuesAndTypes serializeValues(Object[] values) {
		return new SerializedValuesAndTypes(values);
	}

	public static Object[] deserializeValues(String[] serializedValues, String[] serializedValueTypes) {
		Object[] deserializedValues = new Object[serializedValues.length];
		for (int i = 0; i < serializedValues.length; i++) {
			ValueType valueType = ValueType.valueOf(serializedValueTypes[i]);
			String serializedValue = serializedValues[i];
			switch (valueType) {
			case STRING:
				deserializedValues[i] = serializedValue;
				break;
			case NULL:
				deserializedValues[i] = null;
				break;
			case INT:
				deserializedValues[i] = Integer.parseInt(serializedValue);
				break;
			case DOUBLE:
				deserializedValues[i] = Double.parseDouble(serializedValue);
				break;
			case LONG:
				deserializedValues[i] = Long.parseLong(serializedValue);
				break;
			case FLOAT:
				deserializedValues[i] = Float.parseFloat(serializedValue);
				break;
			case BOOLEAN:
				deserializedValues[i] = Boolean.parseBoolean(serializedValue);
				break;
			case CHAR:
				deserializedValues[i] = serializedValue.charAt(0);
				break;
			case BYTE:
				deserializedValues[i] = Byte.parseByte(serializedValue);
				break;
			case SHORT:
				deserializedValues[i] = Short.parseShort(serializedValue);
				break;
			case ENCODED:
				deserializedValues[i] = fromEncodedString(serializedValue);
				break;
			default:
				deserializedValues[i] = serializedValue;
				break;
			}
		}
		return deserializedValues;
	}

	public static class SerializedValuesAndTypes {

		private String[] serializedValues;
		private String[] serializedValueTypes;

		public SerializedValuesAndTypes(Object[] values) {
			serializedValueTypes = new String[values.length];
			serializedValues = new String[values.length];
			for (int i = 0; i < values.length; i++) {
				Object value = values[i];
				if (value == null) {
					serializedValueTypes[i] = ValueType.NULL.name();
					serializedValues[i] = null;
				} else if (value instanceof String) {
					serializedValueTypes[i] = ValueType.STRING.name();
					serializedValues[i] = value.toString();
				} else if (value instanceof Integer) {
					serializedValueTypes[i] = ValueType.INT.name();
					serializedValues[i] = value.toString();
				} else if (value instanceof Double) {
					serializedValueTypes[i] = ValueType.DOUBLE.name();
					serializedValues[i] = value.toString();
				} else if (value instanceof Long) {
					serializedValueTypes[i] = ValueType.LONG.name();
					serializedValues[i] = value.toString();
				} else if (value instanceof Float) {
					serializedValueTypes[i] = ValueType.FLOAT.name();
					serializedValues[i] = value.toString();
				} else if (value instanceof Boolean) {
					serializedValueTypes[i] = ValueType.BOOLEAN.name();
					serializedValues[i] = value.toString();
				} else if (value instanceof Character) {
					serializedValueTypes[i] = ValueType.CHAR.name();
					serializedValues[i] = value.toString();
				} else if (value instanceof Byte) {
					serializedValueTypes[i] = ValueType.BYTE.name();
					serializedValues[i] = value.toString();
				} else if (value instanceof Short) {
					serializedValueTypes[i] = ValueType.SHORT.name();
					serializedValues[i] = value.toString();
				} else {
					serializedValueTypes[i] = ValueType.ENCODED.name();
					serializedValues[i] = toEncodedString(value);
				}
			}
		}

		public String[] getSerializedValues() {
			return serializedValues;
		}

		public String[] getSerializedValueTypes() {
			return serializedValueTypes;
		}
	}

	// Helper methods

	/**
	 * Reads a value that was encoded because JSON has no type for it, such as a
	 * date.
	 *
	 * @param s the encoded value, or null
	 * @return the value, or null when it cannot be read or is not one of
	 *         {@link #VALUE_CLASSES}
	 */
	private static Object fromEncodedString(String s) {
		if (s == null) {
			return null;
		}
		byte[] data = Base64.getDecoder().decode(s);
		try (ObjectInputStream ois = new ObjectInputStream(new ByteArrayInputStream(data))) {
			ois.setObjectInputFilter(VALUE_CLASSES);
			return ois.readObject();
		} catch (IOException | ClassNotFoundException e) {
			return null;
		}
	}

	/**
	 * Encodes a value that JSON has no type for, such as a date.
	 *
	 * @param o the value, or null
	 * @return the encoded value, or null when it cannot be written
	 */
	private static String toEncodedString(Object o) {
		if (!(o instanceof Serializable)) {
			return null;
		}
		ByteArrayOutputStream baos = new ByteArrayOutputStream();
		try (ObjectOutputStream oos = new ObjectOutputStream(baos)) {
			oos.writeObject(o);
		} catch (IOException e) {
			return null;
		}
		// the bytes are complete once the stream that writes them is closed
		return Base64.getEncoder().encodeToString(baos.toByteArray());
	}
}
