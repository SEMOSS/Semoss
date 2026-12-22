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
package prerna.logging;

import java.util.IdentityHashMap;
import java.util.Map;
import java.util.function.UnaryOperator;

/**
 * An exception as it is written to the log: the same stack trace, with the
 * secrets in its message masked. Its causes and its suppressed exceptions are
 * masked too. Each message is masked on its own, so a value with no end hides
 * the rest of its message and never a line of the stack trace.
 */
public final class MaskedThrowable extends Throwable {

	private static final long serialVersionUID = 1L;

	private Throwable maskedCause;

	private MaskedThrowable(String description, StackTraceElement[] stackTrace) {
		super(description);
		setStackTrace(stackTrace);
	}

	/**
	 * Copies an exception with its secrets masked the way
	 * {@link MaskingPatternConverter#mask(String)} masks a log message. The log
	 * does this to every exception it writes.
	 *
	 * @param thrown the exception
	 * @return the copy, which prints like the exception
	 */
	static MaskedThrowable of(Throwable thrown) {
		return of(thrown, MaskingPatternConverter::mask);
	}

	/**
	 * Copies an exception with secrets masked that only the caller knows, such as
	 * the password of a connection that is not saved as an engine.
	 *
	 * @param thrown the exception
	 * @param mask   masks the secrets in a text, which is the class and message of
	 *               the exception, of a cause or of a suppressed exception
	 * @return the copy, which prints like the exception
	 */
	public static MaskedThrowable of(Throwable thrown, UnaryOperator<String> mask) {
		return copy(thrown, mask, new IdentityHashMap<>());
	}

	private static MaskedThrowable copy(Throwable thrown, UnaryOperator<String> mask,
			Map<Throwable, MaskedThrowable> copies) {
		MaskedThrowable copy = copies.get(thrown);
		if (copy != null) {
			// causes can form a loop, which printing the stack trace ends
			return copy;
		}
		copy = new MaskedThrowable(mask.apply(thrown.toString()), thrown.getStackTrace());
		copies.put(thrown, copy);
		if (thrown.getCause() != null) {
			copy.maskedCause = copy(thrown.getCause(), mask, copies);
		}
		for (Throwable suppressed : thrown.getSuppressed()) {
			copy.addSuppressed(copy(suppressed, mask, copies));
		}
		return copy;
	}

	@Override
	public synchronized Throwable getCause() {
		return this.maskedCause;
	}

	/**
	 * The class and message of the exception this is a copy of, which is how its
	 * stack trace starts.
	 */
	@Override
	public String toString() {
		return getMessage();
	}
}
