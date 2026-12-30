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
package prerna.io.connector.ms;

import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.jsoup.Jsoup;
import org.jsoup.nodes.Element;
import org.jsoup.nodes.Node;
import org.jsoup.nodes.TextNode;

/**
 * Bounded, untrusted source content for a client renderer; never persisted as
 * model context.
 */
public final class MicrosoftMessageDisplay {

	public static final int MAX_DISPLAY_CHARS = 128 * 1024;
	/** The most pasted images listed for one message. */
	public static final int MAX_HOSTED_IMAGES = 50;

	private static final Logger classLogger = LogManager.getLogger(MicrosoftMessageDisplay.class);
	// .../messages/<id>[/replies/<id>]/hostedContents/<id>/$value, as Teams writes it in a body
	private static final Pattern HOSTED_IMAGE = Pattern.compile(
			"/messages/([^/?#]+)(?:/replies/([^/?#]+))?/hostedContents/([^/?#]+)/(?:\\$|%24)value",
			Pattern.CASE_INSENSITIVE);

	private MicrosoftMessageDisplay() {
	}

	/**
	 * Keep the original body intact, or fall back to text rather than cutting
	 * through HTML.
	 */
	public static Map<String, Object> body(Map<String, Object> message, String fallback) {
		Map<?, ?> body = message.get("body") instanceof Map<?, ?> map ? map : Map.of();
		String content = body.get("content") instanceof String text ? text : fallback;
		String type = "html".equalsIgnoreCase(String.valueOf(body.get("contentType"))) ? "html" : "text";
		boolean truncated = content.length() > MAX_DISPLAY_CHARS;
		Map<String, Object> result = new LinkedHashMap<>();
		result.put("contentType", truncated ? "text" : type);
		result.put("content",
				truncated ? fallback.substring(0, Math.min(fallback.length(), MAX_DISPLAY_CHARS)) : content);
		result.put("isTruncated", truncated);
		List<Map<String, String>> attachments = new ArrayList<>();
		if (message.get("attachments") instanceof List<?> items) {
			for (Object item : items) {
				if (item instanceof Map<?, ?> attachment) {
					String name = attachment.get("name") instanceof String n && !n.isBlank() ? n : "Attachment or card";
					attachments.add(Map.of("name", name));
				}
			}
		}
		if (!attachments.isEmpty()) {
			result.put("attachments", attachments);
		}
		return result;
	}

	/**
	 * Teams text has no email signatures or quoted-history trimming; preserve code
	 * whitespace.
	 */
	public static String text(Map<String, Object> message) {
		if (!(message.get("body") instanceof Map<?, ?> body)) {
			return "";
		}
		String content = body.get("content") instanceof String text ? text : "";
		if (!"html".equalsIgnoreCase(String.valueOf(body.get("contentType")))) {
			return content.strip();
		}
		Element root = Jsoup.parse(content).body();
		root.select("script,style,template").remove();
		StringBuilder out = new StringBuilder();
		append(root, out, false);
		return out.toString().strip();
	}

	/**
	 * The ids of the images pasted into a Teams message, read from its HTML body.
	 *
	 * <p>
	 * A pasted image is hosted content, not an attachment: the body carries an
	 * {@code <img>} that points at {@code .../messages/<id>/hostedContents/<id>/$value}.
	 * Only an image that belongs to this very message is returned. A quoted or
	 * forwarded one points at another message and could not be downloaded from this
	 * one.
	 * </p>
	 *
	 * @param message the message as Graph returned it
	 * @return the decoded hosted content ids in the order they appear, without
	 *         repeats and at most {@link #MAX_HOSTED_IMAGES}; empty when the body is
	 *         not HTML, holds none, or cannot be read
	 */
	public static List<String> hostedImageIds(Map<String, Object> message) {
		List<String> ids = new ArrayList<>();
		try {
			if (!(message.get("body") instanceof Map<?, ?> body)
					|| !"html".equalsIgnoreCase(String.valueOf(body.get("contentType")))
					|| !(body.get("content") instanceof String content) || !content.contains("hostedContents")) {
				return ids;
			}
			String messageId = message.get("id") == null ? "" : message.get("id").toString();
			String replyToId = message.get("replyToId") == null ? "" : message.get("replyToId").toString();
			for (Element image : Jsoup.parse(content).select("img[src]")) {
				Matcher address = HOSTED_IMAGE.matcher(image.attr("src"));
				if (!address.find()) {
					continue;
				}
				// a channel reply is addressed through the message it answers
				boolean reply = address.group(2) != null;
				String owner = decode(reply ? address.group(2) : address.group(1));
				if (!owner.equals(messageId) || (reply && !replyToId.isEmpty() && !decode(address.group(1)).equals(replyToId))) {
					continue;
				}
				String id = decode(address.group(3));
				if (!id.isBlank() && !ids.contains(id)) {
					ids.add(id);
					if (ids.size() >= MAX_HOSTED_IMAGES) {
						break;
					}
				}
			}
		} catch (RuntimeException e) {
			// a body that cannot be read just has no images; it must never fail the listing
			classLogger.warn("Could not read the pasted images of a Microsoft Teams message.", e);
			ids.clear();
		}
		return ids;
	}

	/**
	 * Percent-decodes one part of an address. A {@code +} stays a plus, because
	 * these ids are base64 and it is part of them.
	 */
	private static String decode(String part) {
		try {
			return URLDecoder.decode(part.replace("+", "%2B"), StandardCharsets.UTF_8);
		} catch (IllegalArgumentException e) {
			return part;
		}
	}

	private static void append(Node node, StringBuilder out, boolean pre) {
		if (node instanceof TextNode text) {
			out.append(pre ? text.getWholeText() : text.getWholeText().replaceAll("\\s+", " "));
			return;
		}
		if (!(node instanceof Element element)) {
			return;
		}
		String tag = element.normalName();
		if ("br".equals(tag)) {
			out.append('\n');
			return;
		}
		boolean block = element.isBlock();
		if (block && !out.isEmpty() && out.charAt(out.length() - 1) != '\n') {
			out.append('\n');
		}
		for (Node child : element.childNodes()) {
			append(child, out, pre || "pre".equals(tag) || "code".equals(tag));
		}
		if (block && !out.isEmpty() && out.charAt(out.length() - 1) != '\n') {
			out.append('\n');
		}
	}
}
