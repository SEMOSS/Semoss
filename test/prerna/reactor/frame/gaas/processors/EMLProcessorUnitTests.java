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
package prerna.reactor.frame.gaas.processors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class EMLProcessorUnitTests {

	@TempDir
	Path folder;

	@Test
	void anHtmlEmailHasTheTextThatItsReaderSees() throws Exception {
		String row = read("""
				Subject: Report
				Content-Type: text/html; charset=utf-8

				<html><head><style>p { color: red; }</style></head>
				<body><p>Hello</p><p>See R&amp;D</p></body></html>
				""");

		assertTrue(row.contains("EMAIL BODY Hello See R&D"), row);
		assertTrue(!row.contains("color"), row);
	}

	@Test
	void thePlainTextIsUsedWhenAnEmailHasBothKinds() throws Exception {
		String row = read("""
				Subject: Report
				Content-Type: multipart/alternative; boundary=b

				--b
				Content-Type: text/html

				<p>as html</p>
				--b
				Content-Type: text/plain

				as text
				--b--
				""");

		assertTrue(row.contains("EMAIL BODY as text"), row);
		assertTrue(!row.contains("as html"), row);
	}

	@Test
	void namesAndTheImportanceAreReadable() throws Exception {
		String row = read("""
				From: =?UTF-8?Q?Ren=C3=A9e?= <renee@example.com>
				X-Priority: 1 (Highest)
				Content-Type: text/plain

				Hello
				""");

		assertTrue(row.contains("From: 'Ren\u00e9e' <renee@example.com>"), row);
		assertTrue(row.contains("Importance: High"), row);
	}

	@Test
	void attachmentsAreListedInOrder() throws Exception {
		String row = read("""
				Subject: Files
				Content-Type: multipart/mixed; boundary=b

				--b
				Content-Type: text/plain

				See the files
				--b
				Content-Type: text/plain
				Content-Disposition: attachment; filename=one.txt

				not in the body
				--b
				Content-Type: application/pdf
				Content-Disposition: attachment; filename=two.pdf

				x
				--b--
				""");

		assertTrue(row.contains("EMAIL BODY See the files  EMAIL ATTACHMENTS"), row);
		assertTrue(row.indexOf("Attachment 1: one.txt") < row.indexOf("Attachment 2: two.pdf"), row);
		assertTrue(!row.contains("not in the body"), row);
	}

	private String read(String email) throws Exception {
		Path file = folder.resolve("mail.eml");
		Files.writeString(file, email.replace("\n", "\r\n"), StandardCharsets.UTF_8);
		List<String> rows = ProcessorRows.read(folder.resolve("mail.csv"),
				writer -> new EMLProcessor(file.toString(), writer));
		assertEquals(1, rows.size());
		return rows.get(0);
	}

}
