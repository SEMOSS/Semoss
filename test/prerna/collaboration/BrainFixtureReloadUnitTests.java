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
package prerna.collaboration;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.nio.file.Files;
import java.nio.file.Path;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class BrainFixtureReloadUnitTests {
	@TempDir
	Path directory;

	@Test
	void newHeaderAndBodyReadsSeeMessagesAppendedAfterAnEarlierRead() throws Exception {
		Path fixture = directory.resolve("mail.json");
		Files.writeString(fixture, "[]");
		assertNull(BrainFixtureHeaderSource.of(fixture.toString()).message(null, "new-mail"));
		assertNull(BrainFixtureMessageSource.of(fixture.toString()).fetch(null, "email", null, "new-mail"));
		Files.writeString(fixture, """
				[{"id":"new-mail","conversationId":"impact-day","receivedDateTime":"2026-12-01T10:00:00Z",
				  "from":{"emailAddress":{"name":"Sender","address":"sender@example.com"}},
				  "toRecipients":[],"ccRecipients":[],"body":{"contentType":"text","content":"Impact Day"}}]
				""");
		assertNotNull(BrainFixtureHeaderSource.of(fixture.toString()).message(null, "new-mail"));
		assertNotNull(BrainFixtureMessageSource.of(fixture.toString()).fetch(null, "email", null, "new-mail"));
	}
}
