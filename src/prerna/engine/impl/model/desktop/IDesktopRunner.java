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
import java.util.Map;
import java.util.function.Consumer;

/**
 * Asks one {@link DesktopProgram} what a step says. Every program has a class
 * that does this, which {@link DesktopProgram#newRunner} makes.
 * <p>
 * The program is asked from one of two places, and each has a method here:
 * </p>
 * <ul>
 * <li>{@link #run}, when SEMOSS runs on the person's own computer: this server
 * asks the program itself;</li>
 * <li>{@link #describeForClient}, when SEMOSS runs somewhere else: a client on
 * the person's computer asks the program, with what this method gives it.</li>
 * </ul>
 */
public interface IDesktopRunner {

	/**
	 * Asks the program on this computer and waits for its answer.
	 *
	 * @param request what the program is asked
	 * @param onText  takes the text of the answer part by part while the program
	 *                writes it, on a thread of its own, or null when nobody reads
	 *                it. A part can still arrive just after a stop
	 * @return the program's answer
	 * @throws InterruptedException  when the call is stopped, which stops the
	 *                               program too
	 * @throws IllegalStateException when the program is missing or could not
	 *                               answer, with a message for the person
	 */
	DesktopStepAnswer run(DesktopStepRequest request, Consumer<String> onText) throws InterruptedException;

	/**
	 * Writes what a client needs to ask the program on its own computer.
	 *
	 * @param request what the program is asked
	 * @return the fields the client is given with the step
	 * @throws IOException when an attached file cannot be read
	 */
	Map<String, Object> describeForClient(DesktopStepRequest request) throws IOException;
}
