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
package prerna.engine.impl.pipeline;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;

import prerna.engine.api.IEngine;
import prerna.engine.api.IModelEngine;
import prerna.engine.api.IModelRouterEngine;
import prerna.engine.api.IOpenAIDecisionsEngine;
import prerna.engine.api.IRerankEngine;
import prerna.engine.api.ITypeSafeEngine;
import prerna.engine.impl.CaseInsensitiveProperties;

/**
 * A guarded model keeps each capability interface its engine implements, so a
 * caller can cast the proxy to it. The capability interfaces are the ones in
 * {@code prerna.engine.api} that extend {@link IModelEngine}, so one that
 * {@link EngineProxyFactory#createGuardedModelEngine(IModelEngine)} does not
 * carry fails this test.
 */
class EngineProxyFactoryUnitTests {

	private static final String API_PACKAGE = "prerna.engine.api";

	@Test
	void aGuardedModelKeepsExactlyTheCapabilitiesItsEngineHas() throws IOException, ClassNotFoundException {
		List<Class<? extends IModelEngine>> capabilities = modelCapabilities();
		assertTrue(capabilities.containsAll(List.of(IModelRouterEngine.class, ITypeSafeEngine.class,
				IOpenAIDecisionsEngine.class, IRerankEngine.class)), capabilities.toString());
		for (Class<? extends IModelEngine> capability : capabilities) {
			IModelEngine guarded = EngineProxyFactory.createGuardedModelEngine(configured(mock(capability)));
			assertEquals(List.of(capability), heldBy(guarded, capabilities), capability.getSimpleName());
		}
		IModelEngine plain = EngineProxyFactory.createGuardedModelEngine(configured(mock(IModelEngine.class)));
		assertEquals(List.of(), heldBy(plain, capabilities));
	}

	private static List<Class<? extends IModelEngine>> modelCapabilities() throws IOException, ClassNotFoundException {
		ClassLoader loader = EngineProxyFactoryUnitTests.class.getClassLoader();
		List<Class<? extends IModelEngine>> capabilities = new ArrayList<>();
		try (Stream<Path> files = Files.list(Path.of("src", API_PACKAGE.split("\\.")))) {
			for (Path file : files.sorted().toList()) {
				String name = file.getFileName().toString();
				if (!name.endsWith(".java")) {
					continue;
				}
				Class<?> type = Class.forName(API_PACKAGE + "." + name.substring(0, name.length() - 5), false, loader);
				if (type.isInterface() && type != IModelEngine.class && IModelEngine.class.isAssignableFrom(type)) {
					capabilities.add(type.asSubclass(IModelEngine.class));
				}
			}
		}
		return capabilities;
	}

	private static List<Class<? extends IModelEngine>> heldBy(IModelEngine guarded,
			List<Class<? extends IModelEngine>> capabilities) {
		Set<Class<?>> held = Set.of(guarded.getClass().getInterfaces());
		return capabilities.stream().filter(held::contains).toList();
	}

	private static IModelEngine configured(IModelEngine engine) {
		when(engine.getSmssProp()).thenReturn(new CaseInsensitiveProperties());
		when(engine.getCatalogType()).thenReturn(IEngine.CATALOG_TYPE.MODEL);
		when(engine.getEngineId()).thenReturn("engine");
		when(engine.getCatalogSubType(any())).thenReturn("OPEN_AI");
		when(engine.getCatalogSubType()).thenReturn("OPEN_AI");
		return engine;
	}
}
