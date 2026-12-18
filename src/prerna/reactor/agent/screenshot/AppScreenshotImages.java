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
package prerna.reactor.agent.screenshot;

import java.awt.RenderingHints;
import java.awt.image.BufferedImage;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.Iterator;

import javax.imageio.IIOImage;
import javax.imageio.ImageIO;
import javax.imageio.ImageReader;
import javax.imageio.ImageWriteParam;
import javax.imageio.ImageWriter;
import javax.imageio.stream.ImageInputStream;
import javax.imageio.stream.ImageOutputStream;

/** Reads a screenshot's size and shrinks it to the longest edge the model should be sent. */
public final class AppScreenshotImages {

	/** An image's bytes and size. */
	public record Image(byte[] bytes, int width, int height) {
	}

	private AppScreenshotImages() {
	}

	/**
	 * The image no larger than {@code maxLongEdge} on its longest side. An image
	 * that already fits is returned as it is.
	 *
	 * @param data        the encoded image, PNG or JPEG
	 * @param png         whether to write PNG; false writes JPEG
	 * @param jpegQuality JPEG quality, 1 to 100
	 * @param maxLongEdge the longest side allowed
	 * @throws IOException when the bytes are not an image
	 */
	public static Image fit(byte[] data, boolean png, int jpegQuality, int maxLongEdge) throws IOException {
		int[] size = size(data);
		int longest = Math.max(size[0], size[1]);
		if (longest <= maxLongEdge) {
			return new Image(data, size[0], size[1]);
		}
		BufferedImage source = ImageIO.read(new ByteArrayInputStream(data));
		if (source == null) {
			throw new IOException("The screenshot could not be decoded");
		}
		double scale = (double) maxLongEdge / longest;
		int width = Math.max(1, (int) Math.round(size[0] * scale));
		int height = Math.max(1, (int) Math.round(size[1] * scale));
		BufferedImage scaled = new BufferedImage(width, height,
				png ? BufferedImage.TYPE_INT_ARGB : BufferedImage.TYPE_INT_RGB);
		java.awt.Graphics2D graphics = scaled.createGraphics();
		try {
			graphics.setRenderingHint(RenderingHints.KEY_INTERPOLATION, RenderingHints.VALUE_INTERPOLATION_BICUBIC);
			graphics.setRenderingHint(RenderingHints.KEY_RENDERING, RenderingHints.VALUE_RENDER_QUALITY);
			graphics.drawImage(source, 0, 0, width, height, null);
		} finally {
			graphics.dispose();
		}
		return new Image(encode(scaled, png, jpegQuality), width, height);
	}

	/** The width and height read from the header, without decoding the pixels. */
	static int[] size(byte[] data) throws IOException {
		try (ImageInputStream input = ImageIO.createImageInputStream(new ByteArrayInputStream(data))) {
			Iterator<ImageReader> readers = ImageIO.getImageReaders(input);
			if (!readers.hasNext()) {
				throw new IOException("The screenshot is not a readable image");
			}
			ImageReader reader = readers.next();
			try {
				reader.setInput(input, true, true);
				return new int[] { reader.getWidth(0), reader.getHeight(0) };
			} finally {
				reader.dispose();
			}
		}
	}

	private static byte[] encode(BufferedImage image, boolean png, int jpegQuality) throws IOException {
		ByteArrayOutputStream out = new ByteArrayOutputStream();
		if (png) {
			ImageIO.write(image, "png", out);
			return out.toByteArray();
		}
		Iterator<ImageWriter> writers = ImageIO.getImageWritersByFormatName("jpeg");
		if (!writers.hasNext()) {
			throw new IOException("No JPEG writer is available");
		}
		ImageWriter writer = writers.next();
		try (ImageOutputStream stream = ImageIO.createImageOutputStream(out)) {
			ImageWriteParam params = writer.getDefaultWriteParam();
			params.setCompressionMode(ImageWriteParam.MODE_EXPLICIT);
			params.setCompressionQuality(Math.max(1, Math.min(100, jpegQuality)) / 100f);
			writer.setOutput(stream);
			writer.write(null, new IIOImage(image, null, null), params);
		} finally {
			writer.dispose();
		}
		return out.toByteArray();
	}
}
