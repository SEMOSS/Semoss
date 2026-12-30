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

import java.awt.Color;
import java.awt.Graphics2D;
import java.awt.RenderingHints;
import java.awt.image.BufferedImage;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.Base64;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;

import javax.imageio.ImageIO;
import javax.imageio.ImageReader;
import javax.imageio.stream.ImageInputStream;
import javax.imageio.stream.ImageOutputStream;
import javax.imageio.stream.MemoryCacheImageInputStream;
import javax.imageio.stream.MemoryCacheImageOutputStream;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.User;
import prerna.engine.api.IModelEngine;
import prerna.engine.impl.model.Room;
import prerna.engine.impl.model.message.InputMessage;
import prerna.engine.impl.model.message.MediaMessagePart;
import prerna.engine.impl.model.message.MessageInputMedia;
import prerna.engine.impl.model.message.MessagePart;
import prerna.engine.impl.model.responses.AskModelEngineResponse;
import prerna.om.Insight;
import prerna.util.Constants;
import prerna.util.InternalUtility;
import prerna.util.Utility;

/**
 * Draws a Digital Twin's headshot, full-body options and scenes with the platform avatar model.
 * Only the headshot uses a personal photo. Each later drawing uses the selected character as its reference.
 * Each request uses an unsaved room and is subject to the model's usage limits.
 */
public final class WorkTwinAvatar {

	private static final Logger classLogger = LogManager.getLogger(WorkTwinAvatar.class);

	static final int DESCRIPTION_CHARS = 500;
	static final int OPTION_SIDE = 512;
	/** Full-length portraits need extra height to keep the character's face readable. */
	public static final int BODY_SIDE = 768;
	/** Room for a base64 PNG even when the model returns a square instead of a portrait. */
	public static final int MAX_BODY_CHARS = 3_200_000;
	// as the catalog image upload: a picture larger than this is not decoded
	private static final long MAX_PIXELS = 25_000_000L;
	// the largest size Graph holds
	static final String PHOTO = "/me/photo/$value";

	// the photo goes to the model as a small copy on purpose: enough to read hair, skin tone and glasses from, too
	// coarse to copy a face from. Given the full photo, the model hands it back with a filter on it
	static final int REFERENCE_SIDE = 128;

	// Some image engines only offer a 3:2 landscape canvas, even with a 16:9 aspect request.
	private enum Frame {
		HEADSHOT("1024x1024", OPTION_SIDE), BODY("1024x1536", BODY_SIDE), SCENE("1536x1024", 1536);

		final String size;
		final int maxSide;

		Frame(String size, int maxSide) {
			this.size = size;
			this.maxSide = maxSide;
		}
	}

	// it opens with the feature's name because the usage log names the call after the prompt's first words
	static final String OPENING = "Digital Twin avatar. Draw a brand-new cartoon avatar character in this style: ";
	// Avatar Studio uses these indices for its translated style names. Append new looks to keep those IDs stable.
	// Give each look its own pose and background, with a complete face that reads at chat thumbnail size.
	static final String[] LOOKS = {
			"A friendly 3D avatar from a social virtual-world app: smooth rounded shapes with clean, soft lighting, "
					+ "a slightly oversized head, large bright eyes with coloured irises, neat eyebrows, a small "
					+ "rounded nose and a wide smile, and hair modelled in soft chunky locks. Three-quarter view "
					+ "with one hand waving, on a warm yellow background.",
			"A flat 2D vector portrait: solid colour shapes with clean bold outlines, no gradients and no realistic "
					+ "shading, round eyes with pupils, eyebrows, a nose drawn as one short curved line and an open "
					+ "smile. Front view with a slight head tilt, on a coral background.",
			"A cel-shaded anime-style game avatar: large detailed eyes with bright highlights, fine eyebrows, a "
					+ "small neatly drawn nose and a gentle smile, hair in a few sharp simplified shapes, flat "
					+ "colours with hard-edged shadows. Three-quarter view, on a violet background.",
			"A lead character from a modern 3D animated family film: exaggerated cartoon proportions, soft rounded "
					+ "features under warm studio lighting, very big expressive eyes with detailed irises, full "
					+ "eyebrows, a soft rounded nose and a warm smile, and hair in thick sculpted strands. Front "
					+ "view with the shoulders turned a little, on a teal background.",
			"A hand-inked cartoon portrait in a modern graphic-novel style: bold ink outlines, flat colours with "
					+ "simple two-tone shading, stylised features with expressive eyes under strong eyebrows, a "
					+ "clearly drawn nose and a confident grin. Three-quarter view, on a mint green background.",
			"A hand-painted storybook illustration: soft visible brush strokes in gentle warm colours, stylised "
					+ "proportions with large kind eyes, soft eyebrows, a small painted nose, rosy cheeks and a "
					+ "friendly smile. Front view, on a sky blue background.",
			"A stop-motion character sculpted in matte clay, with tiny thumbprints, rolled locks of hair and soft "
					+ "shadows under warm light from above. Glossy eyes with coloured irises, shaped eyebrows, a "
					+ "rounded nose and a smile pressed into the clay. Turning towards us against pistachio green.",
			"A retro pixel art portrait on a crisp square grid, with stepped edges, a limited palette and two "
					+ "tones of shadow. Bright eyes with square highlights, angled eyebrows, a small nose shaped "
					+ "by a cluster of pixels and a clear smile. Facing forward against deep cobalt blue.",
			"A luminous watercolour portrait on textured white paper, with translucent washes and soft blooms "
					+ "of pigment. Fine brushwork defines the eyes, eyebrows, nose and smiling lips. Shoulders "
					+ "angled to the left, looking at the viewer against a pale apricot wash.",
			"A layered cut-paper portrait assembled from coloured cardstock. Light from the left casts fine "
					+ "shadows beneath each cut edge. Almond eyes with irises, curved eyebrows, a folded paper "
					+ "nose and a cut-out smile. Three-quarter view to the right against a marigold paper backdrop.",
			"A neon synthwave portrait with cyan and magenta rim lighting tracing the hair and shoulders. Keep "
					+ "natural skin tones in the light across the face, with luminous eyes, sculpted eyebrows, a "
					+ "highlight on the nose and a bright smile. Looking back over one shoulder against midnight blue.",
			"A coloured pencil portrait on warm ivory paper, with visible grain, lively contour strokes and "
					+ "delicate crosshatching. Clear eyes with dark pupils, feathery eyebrows, a softly shaded nose "
					+ "and a sketched smile. Leaning slightly towards the viewer against a light sage scribble.",
			"An original Pixar-inspired 3D character with softly glowing cheeks and a finely textured knit "
					+ "collar. Expressive eyes with sparkling reflections, arched eyebrows, a button nose and "
					+ "a lopsided smile. Looking up towards us, with golden sunlight tracing the silhouette "
					+ "against a blur of peach and lavender lights.",
			"A full-colour comic book cover portrait with sweeping black brush lines, bold blocks of shadow "
					+ "and printed halftone shading. Bright eyes, sharply angled eyebrows, a nose defined by a "
					+ "single wedge of shadow and a broad grin. Shoulders on a dramatic diagonal, face turned "
					+ "towards us against a red and yellow starburst.",
			"A royal portrait in rich oil colours, wearing a low gold crown set with rubies and a velvet "
					+ "mantle with gold embroidery. Luminous eyes, elegant eyebrows, a softly modelled nose and "
					+ "a composed smile. Seated upright against a deep emerald curtain. Keep the whole crown "
					+ "inside the circular crop with 10% clear space above its highest point." };
	static final String FRAMING = " Show the head and shoulders only, centred. Leave 10% clear space above the "
			+ "hair so the whole head stays visible when cropped to a circle. Square picture, no text, no logo, "
			+ "no border. It must read as a cartoon at a glance, never as a photograph or a photo with a filter.";
	static final String FROM_PHOTO = " The attached picture is only a small, rough reference of the person this "
			+ "avatar stands in for. Take from it just the hair colour and general hair style, the skin tone, "
			+ "glasses if they wear them, and a beard or moustache if they have one. Everything else is new: a "
			+ "face drawn in the style above with all of its features, not a copy of the person's real ones, "
			+ "different clothes, and the pose and background described above. Do not retouch, trace or restyle "
			+ "the reference picture.";
	static final String FROM_DESCRIPTION = " The person: ";

	// Only these cues reach the image model. Persona text stays out of the request.
	private static final Map<String, String> MOODS = Map.of(
			"warm", "a welcoming smile, kind eyes and an open posture",
			"calm", "a quiet smile, a steady gaze and relaxed shoulders",
			"bold", "a confident grin, a lifted chin and an upright posture",
			"playful", "a bright grin, one raised eyebrow and a lively tilt of the head");
	private static final String CHARACTER = "Digital Twin avatar. Draw the same cartoon character as the attached "
			+ "reference. Match the face, hair, skin tone, glasses, proportions and illustration style. "
			+ "One character only, no words, logos, borders or photographs. ";
	// Each group of three keeps the studio's Casual, Tailored and Creative order. A retry uses the same ID.
	private static final String[] OUTFITS = {
			"Relaxed casual outfit with a soft sage crewneck, straight-leg blue jeans and white sneakers.",
			"Smart tailored outfit with a navy blazer, ivory shirt, pressed grey trousers and polished loafers.",
			"Creative layered outfit with a saffron overshirt, striped tee, wide-leg navy pants and high-tops.",

			"Relaxed casual outfit with a faded denim jacket over a white tee, olive chinos and suede boots.",
			"Smart tailored outfit with a fitted charcoal waistcoat, rolled-sleeve blue shirt, matching pleated "
					+ "trousers and brogues.",
			"Creative layered outfit with a plum corduroy jacket, mint mock neck, cropped cream trousers "
					+ "and leather ankle boots.",

			"Relaxed casual outfit with a rust knit polo, sand drawstring trousers and canvas slip-ons.",
			"Smart tailored outfit with a long camel coat over a black turtleneck, slim black trousers and Chelsea boots.",
			"Creative layered outfit with a bold geometric knit vest over a crisp shirt, dark denim culottes "
					+ "and platform loafers.",

			"Relaxed casual outfit with a chambray shirt over a striped tank, cuffed tan cargo pants and trail sneakers.",
			"Smart tailored outfit with a forest green wrap jacket, matching wide-leg trousers and brown leather lace-ups.",
			"Creative layered outfit with cobalt coveralls over a peach tee, rolled cuffs and bright yellow trainers.",

			"Relaxed casual outfit with a cream cable-knit cardigan, heather tee, burgundy cords and desert boots.",
			"Smart tailored outfit with a belted stone linen suit, pale blue open-collar shirt and woven leather shoes.",
			"Creative layered outfit with an asymmetric teal tunic over a long-sleeved top, tapered black pants and red boots.",

			"Relaxed casual outfit with a navy half-zip fleece, pale grey joggers and retro running shoes.",
			"Smart tailored outfit with a burgundy collarless jacket, silk shell, high-waisted black trousers "
					+ "and pointed flats.",
			"Creative layered outfit with a cropped patchwork bomber, lavender tee, loose indigo jeans and chunky sneakers." };
	private static final String[] SCENES = {
			"Waving hello to the viewer with an open hand beside the face in a bright, welcoming office. "
					+ "Show a sunlit workspace with desks, monitors, a leafy plant and a glass meeting room behind them.",
			"Focused at a desk, seated by a window and taking notes beside an open laptop.",
			"Presenting at a whiteboard, gesturing to a diagram of simple geometric shapes." };

	private WorkTwinAvatar() {
	}

	/**
	 * Whether avatars can be made on this server: an admin turned the feature on
	 * and named its image model. The page hides the feature when this is false.
	 */
	public static boolean available() {
		return enabled() && engineId() != null;
	}

	// off unless an admin turns it on, like the platform's other optional features
	private static boolean enabled() {
		return Boolean.parseBoolean(setting(Constants.COLLAB_AVATAR_GENERATION_ENABLED));
	}

	// the image model an admin set for avatars, or null when none is
	private static String engineId() {
		return setting(Constants.COLLAB_AVATAR_ENGINE_ID);
	}

	// RDF_Map first, then an environment variable of the same name: a container gets its RDF_Map from its image, so
	// the environment is where one instance is told apart from the next
	static String setting(String name) {
		String value = Utility.getDIHelperProperty(name);
		if (value == null || value.isBlank()) {
			value = System.getenv(name);
		}
		return value == null || value.isBlank() ? null : value.trim();
	}

	/**
	 * One avatar option for this person.
	 *
	 * @param description how the avatar should look; blank to use their Microsoft
	 *                    profile photo
	 * @param variant     which look to draw, counted round the looks there are, so
	 *                    three numbers in a row are three different looks; null
	 *                    for any
	 * @return {@code image}, a base64 PNG, or {@code needsDescription} true when
	 *         they have no photo and sent no description
	 */
	public static Map<String, Object> generate(User user, String description, Integer variant) {
		return generate(user, description, variant, null, null, null);
	}

	/**
	 * Draws one headshot (the default) or one body based on a previously chosen headshot.
	 * A headshot reference replaces the Microsoft photo. A body always needs a reference.
	 * The optional mood affects only expression and posture.
	 */
	public static Map<String, Object> generate(User user, String description, Integer variant, String stage,
			String reference, String mood) {
		IModelEngine model = model();
		String expression = mood == null ? "" : expression(mood);
		if ("body".equals(stage)) {
			byte[] headshot = reference(reference, OPTION_SIDE, WorkMainTwin.MAX_IMAGE_CHARS);
			String prompt = CHARACTER + "Show the entire figure from head to shoes in a vertical portrait. "
					+ "Leave 10% clear space above the hair and visible floor below both feet. Use a simple studio "
					+ "backdrop in the reference background colour and a soft ground shadow. Replace any clothing "
					+ "visible in the headshot with this outfit. " + choice(OUTFITS, variant) + expression;
			return Map.of("image", draw(user, model, prompt, headshot, Frame.BODY));
		}
		if (stage != null && !"headshot".equals(stage)) {
			throw new IllegalArgumentException("Choose headshot or body.");
		}
		return headshot(user, description, variant, reference, expression, BrainMailHeaderSource.current(), model);
	}

	/** Draws a saved character in a 16:9 scene with room beside them for a page heading. */
	public static String scene(User user, String body, String mood, int variant) {
		if (variant < 0 || variant >= SCENES.length) {
			throw new IllegalArgumentException("Choose a scene from 0 to 2.");
		}
		String prompt = CHARACTER + "Keep the exact outfit, colours, shoes and accessories from the full-body "
				+ "reference. Compose a wide, full-bleed 16:9 landscape illustration. " + SCENES[variant]
				+ " Pull the camera back. Place the character on the right third, with the entire head, hair, "
				+ "headwear and both hands fully visible. Leave the top 12% of the frame as uninterrupted "
				+ "background above the hair and any raised hand. "
				+ (variant == 1 ? "Show the desktop and the character's complete seated upper body. "
						: "Fit the entire standing figure in the frame with floor visible below both shoes. ")
				+ "Keep the left side quiet, with only soft background colour and light in the leftmost quarter. "
				+ "Draw no lettering or interface elements." + expression(mood);
		return draw(user, model(), prompt, reference(body, BODY_SIDE, MAX_BODY_CHARS), Frame.SCENE);
	}

	/** Checks the mood before a character is saved for later scene generation. */
	public static String validateMood(String mood) {
		if (mood == null || !MOODS.containsKey(mood)) {
			throw new IllegalArgumentException("Choose warm, calm, bold or playful.");
		}
		return mood;
	}

	private static String expression(String mood) {
		return " For expression and posture, use " + MOODS.get(validateMood(mood)) + ".";
	}

	private static IModelEngine model() {
		// refused here too: hiding the button does not stop a call
		if (!enabled()) {
			throw new IllegalArgumentException("Avatar generation is turned off on this server; an admin sets "
					+ Constants.COLLAB_AVATAR_GENERATION_ENABLED + " to true in RDF_Map.prop or the environment");
		}
		String id = engineId();
		if (id == null) {
			throw new IllegalArgumentException("Avatar generation has no image model; an admin sets "
					+ Constants.COLLAB_AVATAR_ENGINE_ID + " in RDF_Map.prop or the environment");
		}
		IModelEngine model = InternalUtility.getPlatformModel(id);
		if (model == null) {
			throw new IllegalArgumentException("The avatar model could not be loaded; an admin checks "
					+ Constants.COLLAB_AVATAR_ENGINE_ID + " in RDF_Map.prop or the environment");
		}
		return model;
	}

	private static String choice(String[] options, Integer variant) {
		return options[variant == null ? ThreadLocalRandom.current().nextInt(options.length)
				: Math.floorMod(variant, options.length)];
	}

	// the words for one option: its look, how to frame it, then who it is of
	static String prompt(Integer variant, String look) {
		return OPENING + choice(LOOKS, variant) + FRAMING + (look.isEmpty() ? FROM_PHOTO : FROM_DESCRIPTION + look);
	}

	static Map<String, Object> generate(User user, String description, Integer variant, BrainMailHeaderSource source,
			IModelEngine model) {
		return headshot(user, description, variant, null, "", source, model);
	}

	private static Map<String, Object> headshot(User user, String description, Integer variant, String reference,
			String expression, BrainMailHeaderSource source, IModelEngine model) {
		String look = description == null ? "" : description.trim();
		if (look.length() > DESCRIPTION_CHARS) {
			throw new IllegalArgumentException(
					"Keep the description to " + DESCRIPTION_CHARS + " characters or fewer");
		}
		byte[] photo = null;
		if (reference != null) {
			photo = reference(reference, REFERENCE_SIDE, WorkMainTwin.MAX_IMAGE_CHARS);
			look = "";
		} else if (look.isEmpty()) {
			photo = photo(user, source);
		}
		if (look.isEmpty() && photo == null) {
			return Map.of("needsDescription", true);
		}
		return Map.of("image", draw(user, model, prompt(variant, look) + expression, photo, Frame.HEADSHOT));
	}

	// Apply the same input bounds and PNG conversion on generation and save.
	static byte[] reference(String base64, int maxSide, int maxChars) {
		if (base64 == null || base64.isBlank()) {
			throw new IllegalArgumentException("Choose a reference picture first.");
		}
		if (base64.length() > maxChars) {
			throw new IllegalArgumentException("That picture is too large. Choose a smaller one.");
		}
		byte[] picture = png(decode(base64), maxSide);
		if (picture == null) {
			throw new IllegalArgumentException("That picture could not be read. Choose another one.");
		}
		return picture;
	}

	private static String draw(User user, IModelEngine model, String prompt, byte[] reference, Frame frame) {
		Insight insight = new Insight();
		insight.setUser(user);
		// never saved: Room.ask would keep the photo and the picture in a chat folder and in cloud storage
		Room room = new Room();
		// the usage log files the call under the insight's id
		room.setId(insight.getInsightId());
		room.setInsight(insight);
		InputMessage.Builder message = InputMessage.builder(room).withModelType(model.getModelType())
				.withText(prompt);
		if (reference != null) {
			message.withMediaInputs(List.of(MessageInputMedia.fromBase64("photo.png", "image/png",
					Base64.getEncoder().encodeToString(reference))));
		}
		// askRoom writes into the map it is given; a model that does not know a key ignores it
		Map<String, Object> params = new HashMap<>();
		params.put("size", frame.size);
		if (frame == Frame.SCENE) {
			params.put("aspect_ratio", "16:9");
			// The image client's default read timeout outlasts the studio's eight-minute slot.
			// Return the slot to the owner for an explicit retry if a provider stalls.
			params.put("timeout", 180);
			params.put("max_retries", 0);
		}
		params.put("quality", "medium");
		params.put("output_format", "jpeg");
		params.put("stream", false);
		AskModelEngineResponse<?> answer = model.askRoom(message.build(), room, params);
		for (MessagePart part : answer.getParts()) {
			if (part instanceof MediaMessagePart media && media.getMediaInfo() != null) {
				byte[] option = encode(decode(media.getMediaInfo().getBase64Data()), frame.maxSide,
						frame == Frame.SCENE ? Output.WIDE_PNG : Output.PNG);
				if (option != null) {
					return Base64.getEncoder().encodeToString(option);
				}
			}
		}
		throw new IllegalArgumentException("The image model returned no picture. Try again, or upload your own.");
	}

	// the owner's own photo as a small PNG, the format the image clients name every upload; no Microsoft login, no
	// photo set and a failed read all count as having none
	private static byte[] photo(User user, BrainMailHeaderSource source) {
		try {
			return png(source.photo(user, PHOTO), REFERENCE_SIDE);
		} catch (Exception e) {
			classLogger.debug("No Microsoft photo to make an avatar from: {}", e.getMessage());
			return null;
		}
	}

	private static byte[] decode(String base64) {
		try {
			return base64 == null ? null : Base64.getDecoder().decode(base64);
		} catch (IllegalArgumentException e) {
			return null;
		}
	}

	/**
	 * The picture as a PNG no larger than {@code maxSide} on its longer side, or
	 * null when the bytes are not a picture or it is too large to decode.
	 */
	static byte[] png(byte[] image, int maxSide) {
		return encode(image, maxSide, Output.PNG);
	}

	/** A lighter copy for Home. Keep the framing of both current and older square scenes. */
	static String scenePreview(String picture) {
		byte[] preview = encode(decode(picture), 1024, Output.PREVIEW_JPEG);
		return preview == null ? null : Base64.getEncoder().encodeToString(preview);
	}

	private enum Output {
		PNG, WIDE_PNG, PREVIEW_JPEG
	}

	/** Fit the full height. A centre crop would lose 80 pixels of hair and shoes on a 1536 x 1024 model image. */
	private static void drawScene(Graphics2D graphics, BufferedImage source, int width, int height) {
		int sourceWidth = source.getWidth();
		int sourceHeight = source.getHeight();
		double scale = (double) height / sourceHeight;
		int fitted = (int) Math.round(sourceWidth * scale);
		if (fitted >= width) {
			// Native 16:9, or an unusually wide result with surplus background at the left.
			graphics.drawImage(source, width - fitted, 0, fitted, height, null);
			return;
		}
		// The prompt reserves the left quarter for background. Extend only that area, keeping
		// the character, gestures and props on the right at the same scale in both dimensions.
		int background = sourceWidth / 4;
		int join = width - (int) Math.round((sourceWidth - background) * scale);
		graphics.drawImage(source, 0, 0, join, height, 0, 0, background, sourceHeight, null);
		graphics.drawImage(source, join, 0, width, height, background, 0, sourceWidth, sourceHeight, null);
	}

	private static byte[] encode(byte[] image, int maxSide, Output format) {
		if (image == null || image.length == 0) {
			return null;
		}
		// memory streams throughout: ImageIO's own defaults cache to temp files
		try (ImageInputStream input = new MemoryCacheImageInputStream(new ByteArrayInputStream(image))) {
			Iterator<ImageReader> readers = ImageIO.getImageReaders(input);
			if (!readers.hasNext()) {
				return null;
			}
			ImageReader reader = readers.next();
			try {
				reader.setInput(input, true, true);
				int width = reader.getWidth(0);
				int height = reader.getHeight(0);
				if (width <= 0 || height <= 0 || (long) width * height > MAX_PIXELS) {
					return null;
				}
				boolean wide = format == Output.WIDE_PNG;
				if (wide) {
					int units = Math.min(Math.min(maxSide, width) / 16, height / 9);
					if (units == 0) {
						return null;
					}
					width = units * 16;
					height = units * 9;
				} else {
					double scale = Math.min(1.0, (double) maxSide / Math.max(width, height));
					width = Math.max(1, (int) Math.round(width * scale));
					height = Math.max(1, (int) Math.round(height * scale));
				}
				BufferedImage read = reader.read(0);
				boolean jpeg = format == Output.PREVIEW_JPEG;
				boolean opaque = jpeg || (wide && !read.getColorModel().hasAlpha());
				int type = opaque ? BufferedImage.TYPE_INT_RGB : BufferedImage.TYPE_INT_ARGB;
				BufferedImage scaled = new BufferedImage(width, height, type);
				Graphics2D graphics = scaled.createGraphics();
				try {
					graphics.setRenderingHint(RenderingHints.KEY_INTERPOLATION,
							jpeg ? RenderingHints.VALUE_INTERPOLATION_BILINEAR : RenderingHints.VALUE_INTERPOLATION_BICUBIC);
					if (wide) {
						drawScene(graphics, read, width, height);
					} else {
						graphics.drawImage(read, 0, 0, width, height, jpeg ? Color.WHITE : null, null);
					}
				} finally {
					graphics.dispose();
				}
				ByteArrayOutputStream bytes = new ByteArrayOutputStream();
				try (ImageOutputStream output = new MemoryCacheImageOutputStream(bytes)) {
					if (!ImageIO.write(scaled, jpeg ? "jpeg" : "png", output)) {
						return null;
					}
				}
				return bytes.toByteArray();
			} finally {
				reader.dispose();
			}
		} catch (IOException | RuntimeException e) {
			// a reader throws either on bytes that only look like a picture
			return null;
		}
	}
}
