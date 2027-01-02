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
package prerna.cluster.sync.impl;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.util.List;

import org.apache.curator.framework.CuratorFramework;
import org.apache.zookeeper.data.Stat;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import com.google.gson.JsonParseException;

import prerna.cluster.sync.IClusterSynchronizer;
import prerna.cluster.util.ClusterSyncMethod;
import prerna.cluster.util.clients.AppCloudClientProperties;
import sun.misc.Unsafe;

class ZKClusterSynchronizerUnitTests {

	/**
	 * Reads a private static String constant from {@link ZKClusterSynchronizer}
	 * (the sync paths / server key are implementation details).
	 */
	private static String staticString(String fieldName) throws Exception {
		Field f = ZKClusterSynchronizer.class.getDeclaredField(fieldName);
		f.setAccessible(true);
		return (String) f.get(null);
	}

	@Nested
	class ConstantsTests {
		@Test
		void testZkServerStringConstant() throws Exception {
			assertEquals("ZK_SERVER", staticString("ZK_SERVER_STRING"));
		}

		@Test
		void testHostIpConstant() {
			assertEquals("HOST_IP", AppCloudClientProperties.HOST_IP);
		}

		@Test
		void testSyncProjectPathConstant() throws Exception {
			assertEquals("/sync/project", staticString("SYNC_PROJECT_PATH"));
		}

		@Test
		void testSyncEnginePathConstant() throws Exception {
			assertEquals("/sync/engine", staticString("SYNC_ENGINE_PATH"));
		}
	}

	@Nested
	class UnsafeInstanceTests {
		private ZKClusterSynchronizer instance;
		private CuratorFramework mockClient;

		@BeforeEach
		void setUp() throws Exception {
			Field unsafeField = Unsafe.class.getDeclaredField("theUnsafe");
			unsafeField.setAccessible(true);
			Unsafe unsafe = (Unsafe) unsafeField.get(null);
			instance = (ZKClusterSynchronizer) unsafe.allocateInstance(ZKClusterSynchronizer.class);

			mockClient = mock(CuratorFramework.class, RETURNS_DEEP_STUBS);
			Field clientField = ZKClusterSynchronizer.class.getDeclaredField("client");
			clientField.setAccessible(true);
			clientField.set(instance, mockClient);
		}

		@Test
		void testClientFieldDefaultNullAfterUnsafe() throws Exception {
			Field unsafeField = Unsafe.class.getDeclaredField("theUnsafe");
			unsafeField.setAccessible(true);
			Unsafe unsafe = (Unsafe) unsafeField.get(null);
			ZKClusterSynchronizer raw = (ZKClusterSynchronizer) unsafe.allocateInstance(ZKClusterSynchronizer.class);
			Field clientField = ZKClusterSynchronizer.class.getDeclaredField("client");
			clientField.setAccessible(true);
			assertNull(clientField.get(raw));
		}

		@Test
		void testPublishEngineChange_pathDoesNotExist_createsPath() throws Exception {
			when(mockClient.checkExists().forPath(anyString())).thenReturn(null);
			when(mockClient.setData().forPath(anyString(), any(byte[].class))).thenReturn(new Stat());
			instance.publishEngineChange("engine1", ClusterSyncMethod.PULL_OWL, "param1");
			verify(mockClient.checkExists()).forPath(eq("/sync/engine/engine1"));
			verify(mockClient.create().creatingParentsIfNeeded()).forPath(eq("/sync/engine/engine1"));
		}

		@Test
		void testPublishEngineChange_pathExists_doesNotCreate() throws Exception {
			when(mockClient.checkExists().forPath(anyString())).thenReturn(new Stat());
			when(mockClient.setData().forPath(anyString(), any(byte[].class))).thenReturn(new Stat());
			instance.publishEngineChange("engine1", ClusterSyncMethod.PULL_OWL, "param1");
			verify(mockClient.create().creatingParentsIfNeeded(), never()).forPath(anyString());
		}

		@Test
		void testPublishEngineChange_setsSerializedData() throws Exception {
			when(mockClient.checkExists().forPath(anyString())).thenReturn(new Stat());
			when(mockClient.setData().forPath(anyString(), any(byte[].class))).thenReturn(new Stat());
			instance.publishEngineChange("engine1", ClusterSyncMethod.PULL_OWL, "param1", "param2");
			verify(mockClient.setData()).forPath(eq("/sync/engine/engine1"), any(byte[].class));
		}

		@Test
		void testPublishProjectChange_pathDoesNotExist_createsPath() throws Exception {
			when(mockClient.checkExists().forPath(anyString())).thenReturn(null);
			when(mockClient.setData().forPath(anyString(), any(byte[].class))).thenReturn(new Stat());
			instance.publishProjectChange("project1", ClusterSyncMethod.PULL_INSIGHTS_DB, "p1");
			verify(mockClient.checkExists()).forPath(eq("/sync/project/project1"));
			verify(mockClient.create().creatingParentsIfNeeded()).forPath(eq("/sync/project/project1"));
		}

		@Test
		void testPublishProjectChange_pathExists_doesNotCreate() throws Exception {
			when(mockClient.checkExists().forPath(anyString())).thenReturn(new Stat());
			when(mockClient.setData().forPath(anyString(), any(byte[].class))).thenReturn(new Stat());
			instance.publishProjectChange("project1", ClusterSyncMethod.PULL_INSIGHTS_DB, "p1");
			verify(mockClient.create().creatingParentsIfNeeded(), never()).forPath(anyString());
		}

		@Test
		void testPublishProjectChange_setsSerializedData() throws Exception {
			when(mockClient.checkExists().forPath(anyString())).thenReturn(new Stat());
			when(mockClient.setData().forPath(anyString(), any(byte[].class))).thenReturn(new Stat());
			instance.publishProjectChange("project1", ClusterSyncMethod.PULL_INSIGHTS_DB, "p1");
			verify(mockClient.setData()).forPath(eq("/sync/project/project1"), any(byte[].class));
		}

		@Test
		void testPublishEngineChange_serializedDataContainsNodeId() throws Exception {
			when(mockClient.checkExists().forPath(anyString())).thenReturn(new Stat());
			final byte[][] captured = new byte[1][];
			when(mockClient.setData().forPath(anyString(), any(byte[].class))).thenAnswer(inv -> {
				captured[0] = inv.getArgument(1);
				return new Stat();
			});
			instance.publishEngineChange("eng1", ClusterSyncMethod.PULL_OWL, "p1");
			assertNotNull(captured[0]);
			ClusterSyncEvent syncEvent = ClusterSyncEvent.fromJson(new String(captured[0], StandardCharsets.UTF_8));
			// nodeId is sourced from the shared CONTAINER_IP resolved by
			// AppCloudClientProperties
			assertEquals(IClusterSynchronizer.CONTAINER_IP, syncEvent.getNodeId());
			assertEquals("/sync/engine/eng1", syncEvent.getPath());
			assertEquals("pullOwl", syncEvent.getMethodName());
			List<Object> params = syncEvent.getParams();
			assertEquals(1, params.size());
			assertEquals("p1", params.get(0));
		}

		@Test
		void testPublishProjectChange_serializedDataContainsNodeId() throws Exception {
			when(mockClient.checkExists().forPath(anyString())).thenReturn(new Stat());
			final byte[][] captured = new byte[1][];
			when(mockClient.setData().forPath(anyString(), any(byte[].class))).thenAnswer(inv -> {
				captured[0] = inv.getArgument(1);
				return new Stat();
			});
			instance.publishProjectChange("proj1", ClusterSyncMethod.PULL_INSIGHTS_DB, "x", "y");
			assertNotNull(captured[0]);
			ClusterSyncEvent syncEvent = ClusterSyncEvent.fromJson(new String(captured[0], StandardCharsets.UTF_8));
			assertEquals(IClusterSynchronizer.CONTAINER_IP, syncEvent.getNodeId());
			assertEquals("/sync/project/proj1", syncEvent.getPath());
			assertEquals("pullInsightsDB", syncEvent.getMethodName());
			List<Object> params = syncEvent.getParams();
			assertEquals(2, params.size());
			assertEquals("x", params.get(0));
			assertEquals("y", params.get(1));
		}

		@Test
		void testPublishEngineChange_noParams() throws Exception {
			when(mockClient.checkExists().forPath(anyString())).thenReturn(new Stat());
			final byte[][] captured = new byte[1][];
			when(mockClient.setData().forPath(anyString(), any(byte[].class))).thenAnswer(inv -> {
				captured[0] = inv.getArgument(1);
				return new Stat();
			});
			instance.publishEngineChange("eng1", ClusterSyncMethod.PULL_OWL);
			ClusterSyncEvent syncEvent = ClusterSyncEvent.fromJson(new String(captured[0], StandardCharsets.UTF_8));
			assertTrue(syncEvent.getParams().isEmpty());
		}

		@Test
		void aPublishedEventIsReadByItsPeers() throws Exception {
			when(mockClient.checkExists().forPath(anyString())).thenReturn(new Stat());
			final byte[][] captured = new byte[1][];
			when(mockClient.setData().forPath(anyString(), any(byte[].class))).thenAnswer(inv -> {
				captured[0] = inv.getArgument(1);
				return new Stat();
			});
			instance.publishEngineChange("eng1", ClusterSyncMethod.PULL_ENGINE_FOLDER, "eng1",
					"/db/Ventes \u00e9t\u00e9__eng1/assets", "assets");

			ClusterSyncEvent syncEvent = ClusterSyncEvent.fromJson(new String(captured[0], StandardCharsets.UTF_8));

			assertEquals("/sync/engine/eng1", syncEvent.getPath());
			assertEquals("pullEngineFolder", syncEvent.getMethodName());
			assertEquals(List.of("eng1", "/db/Ventes \u00e9t\u00e9__eng1/assets", "assets"), syncEvent.getParams());
		}

		@Test
		void dataThatIsNotAnEventIsRefused() {
			assertThrows(JsonParseException.class, () -> ClusterSyncEvent.fromJson(""));
			assertThrows(JsonParseException.class, () -> ClusterSyncEvent.fromJson("[\"pullOwl\"]"));
			assertThrows(JsonParseException.class, () -> ClusterSyncEvent.fromJson("not an event"));
		}
	}
}
