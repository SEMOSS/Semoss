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
package prerna.util;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Hashtable;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import prerna.sablecc2.om.nounmeta.NounMetadata;

/**
 * The allow-list guards every {@code Class.forName} that is driven by a class
 * name read from JSON or an smss property, so it must refuse classes that are
 * not ours while still admitting each concrete type the serializers write.
 */
class SafeClassNameValidatorUnitTests {

	@Test
	void firstPartyClassesAreAllowed() {
		assertTrue(SafeClassNameValidator.isAllowed(NounMetadata.class.getName()));
		assertTrue(SafeClassNameValidator.isAllowed("prerna.reactor.frame.FrameFactory"));
	}

	@ParameterizedTest
	@ValueSource(strings = { "java.lang.String", "java.lang.Integer", "java.lang.Double", "java.math.BigDecimal",
			"java.util.HashMap", "java.util.LinkedHashMap", "java.util.ArrayList", "java.util.Date",
			"java.sql.Timestamp", "java.time.LocalDate", "java.util.UUID" })
	void commonJdkValueTypesAreAllowed(String className) {
		assertTrue(SafeClassNameValidator.isAllowed(className), className);
	}

	@Test
	void hashtableTaskOutputIsAllowed() {
		// the bar chart, histogram and "as task" reactors store their output in a Hashtable
		assertTrue(SafeClassNameValidator.isAllowed(Hashtable.class.getName()));
	}

	@ParameterizedTest
	@ValueSource(strings = {
			"java.lang.ProcessBuilder",
			"java.lang.Runtime",
			"javax.script.ScriptEngineManager",
			"java.net.URL",
			"java.io.ObjectInputStream",
			"org.apache.commons.collections.functors.InvokerTransformer",
			"com.sun.org.apache.xalan.internal.xsltc.trax.TemplatesImpl",
			"org.springframework.context.support.ClassPathXmlApplicationContext" })
	void classesThatAreNotOursAreRefused(String className) {
		assertFalse(SafeClassNameValidator.isAllowed(className), className);
	}

	@Test
	void nullAndEmptyAreRefused() {
		assertFalse(SafeClassNameValidator.isAllowed(null));
		assertFalse(SafeClassNameValidator.isAllowed(""));
	}

	@Test
	void prefixMustBeAPackageNotJustAString() {
		// "prerna." with the dot is what makes a name first party
		assertFalse(SafeClassNameValidator.isAllowed("prernaevil.Gadget"));
		assertFalse(SafeClassNameValidator.isAllowed("evil.prerna.Gadget"));
		assertFalse(SafeClassNameValidator.isAllowed(" prerna.Gadget"));
		assertFalse(SafeClassNameValidator.isAllowed(List.class.getName() + "x"));
	}
}
