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

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.zip.GZIPInputStream;

/**
 * A small Word document in the format of Office 97 to 2003, which the libraries
 * can read but not make. It has three pages with page breaks of the author.
 */
final class OldWordFile {

	/** The compressed file as Base64 text. */
	private static final String CONTENT = """
			H4sIAAAAAAAC/+2cTUwTQRTH/92W0lY+tiBYwY+KBk00pkZNTDQGIiJiAigkXvkWEgqkLSo3LiYeMR68mBhIOJkYjcSr6MGbyoWD\
			nOBIYiJy42DX92an0FKQlhgBeb/m7czOd9/Mzs5s9u30V//c2JuyeazhKpyIW164k8IcJMcSJyZwXIfFLcvioCCJJewqvk980B26\
			WPTe7mU/daqDO76VpACdBDaglBOg+aEtIfwZyyrc1J+gTx3H9dk4NofT7EfmvCPJI/mo3QQ/SJawfczTJRU0Vs9nSUog7HS+rBlH\
			grDz6UYvIogiRnfvQbThHrqQT+M4Sm4HBtCPzpSYNpqZoxQeTEnBOWLoUWWlphd2OPo+vyya2CPkNdY7cZvkWn1gdZ23IIr5T6A1\
			ef6nSuSFjFbXqHvKs+gL5jcVjvhfF8+VmIGqspTEK/0v7EkcooK9TREK4aNh0EuuAaf6XQCqfloGuzQ9NNAaL4KwWvkBhtpl862D\
			byNN+lYSrvO60su+guqqJWuMXJ6Vamg92E2lDFE5vNpsIn9ErRP5OEirxyBq1XoyllZSSD8n4OdM6qhnLVfSCiYnyc8TmmGmZLaf\
			ZHGGG+7RjIZ9CyklTI2OUsMayH1A7h1qIKuin+IvUjlGBuU0Y5jytFNOVuD5DGuvJrX0aqVfzjBPHbWyD/fpGKO8HZSbH8q5EPI8\
			DmBxmhrbo8qZvdVXyZI+AzjUuQtO05EWmggJOrFoypWzRSbcU7mTmMQIikJ/v3QejxWrlyL1k0dULgiCIAiCIAiCTZx21C5f+u6S\
			Q+YevVhabuwxXz7x4PTJt994vxLQcSym3nAs/BI9CoIgCIIgCIIgCMJu3f8bM59nnp8tN58+o/3/meVXsv8XBEEQBEEQBEEQhN2J\
			Q+/hnbBfjue36PlN+VzY33Xwkusj2QfbupktOgtICnW8H2xDABTDtr5nS/VSkgM6/iC5bHJUTnKI5DDJEZKjOp6lIskfl08y/FPY\
			oGFA2WNcV5YXEQxnNX5KkeNIlMVjyO21TSKm7Oja9fKcIBnR/nNoQRva0YeuLY3fAhq9yf8nkzzqlXhtwXBXWbd0oobcDgwpg4/1\
			LFA2ogyGg6+hbOpHUv05aFa1hpU1zDBuUu3dKxY3bMYxoIxNNuIU1W/oazfT+s2U+tf+8+zac4nqz1b/gaT6BUEQhO3hN1GYfgUA\
			TAAA\
			""";

	private OldWordFile() {

	}

	/**
	 * Saves the document in a folder.
	 *
	 * @param name the name of the file
	 * @return the path of the file
	 */
	static Path save(Path folder, String name) throws IOException {
		byte[] compressed = Base64.getDecoder().decode(CONTENT);
		try (GZIPInputStream content = new GZIPInputStream(new ByteArrayInputStream(compressed))) {
			return Files.write(folder.resolve(name), content.readAllBytes());
		}
	}

}
