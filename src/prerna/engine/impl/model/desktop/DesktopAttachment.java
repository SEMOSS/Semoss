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
package prerna.engine.impl.model.desktop;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;

/**
 * A file that goes to the program beside the prompt. A file in the room folder
 * is read when a client takes the step, so a waiting step does not hold its
 * bytes.
 *
 * @param name       the file's name, as the prompt names it
 * @param mimeType   its type, such as {@code image/png}
 * @param file       the file in the room folder, or null for one held in memory
 * @param base64Data the content of a file held in memory, or null
 */
public record DesktopAttachment(String name, String mimeType, Path file, String base64Data) {

	/**
	 * Reads the file's content.
	 *
	 * @return the content in base64
	 * @throws IOException when the file cannot be read, with a message that names
	 *                     it
	 */
	public String readBase64() throws IOException {
		if (this.file == null) {
			return this.base64Data;
		}
		try {
			return Base64.getEncoder().encodeToString(Files.readAllBytes(this.file));
		} catch (IOException e) {
			throw new IOException("The attached file " + this.name + " could not be read", e);
		}
	}
}
