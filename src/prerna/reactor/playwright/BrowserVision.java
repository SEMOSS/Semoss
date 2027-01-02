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
package prerna.reactor.playwright;

import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import com.microsoft.playwright.Page;
import com.microsoft.playwright.options.ScreenshotType;

import prerna.engine.api.IModelEngine;
import prerna.engine.api.ModelModalityEnum;
import prerna.engine.impl.model.Room;
import prerna.engine.impl.model.RoomUtils;
import prerna.engine.impl.model.message.InputMessage;
import prerna.engine.impl.model.message.MessageInputMedia;
import prerna.engine.impl.model.message.ResponseMessage;
import prerna.om.Insight;
import prerna.util.FileSystemUtil;

final class BrowserVision {
	private BrowserVision() {}

	static boolean supported(IModelEngine model) {
		try {
			var inputs = model.getInputModalities();
			return inputs != null && inputs.contains(ModelModalityEnum.IMAGE);
		} catch (RuntimeException unavailable) {
			return false;
		}
	}

	static MessageInputMedia capture(Page page) {
		try {
			String url = page.url();
			if (!url.matches("https?://.*") || url.toLowerCase(java.util.Locale.ROOT)
					.matches(".*(login|sign[-_]?in|password|checkout|payment|oauth|token=|verification).*")
					|| page.locator("input[type=password], [autocomplete^=cc-], [autocomplete=one-time-code], [autocomplete*=password]").count() > 0) {
				return null;
			}
			var mask = page.locator("input, textarea, select, [contenteditable], iframe, frame");
			byte[] jpeg = page.screenshot(new Page.ScreenshotOptions().setFullPage(false)
					.setType(ScreenshotType.JPEG).setQuality(70).setTimeout(3000).setMask(List.of(mask)));
			if (jpeg.length > 2_000_000 || !url.equals(page.url())) return null;
			return MessageInputMedia.fromBase64("viewport.jpg", "image/jpeg", Base64.getEncoder().encodeToString(jpeg));
		} catch (RuntimeException unavailable) {
			return null;
		}
	}

	static Map<String, String> save(String folder, MessageInputMedia image) {
		String path = "/screenshots/" + UUID.randomUUID() + ".jpg";
		FileSystemUtil.saveAssetFilesBase64(folder, List.of(path), List.of(image.getBase64Data()), true, false);
		return Map.of("path", path, "mimeType", "image/jpeg");
	}

	static ResponseMessage ask(Insight insight, IModelEngine model, String prompt, MessageInputMedia image) {
		Room inference = RoomUtils.createRoomForStatelessAsk(UUID.randomUUID().toString(), insight, model, null);
		var builder = InputMessage.builder(inference).withText(prompt)
				.withParamMap(Map.of(Room.WITHOUT_ROOM_TOOLS_PARAM, true));
		if (image != null) builder.withMediaInputs(List.of(image));
		return inference.ask(builder.build(), model, null, false);
	}
}
