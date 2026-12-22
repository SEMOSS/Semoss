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
package prerna.reactor.agent.run;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import org.junit.jupiter.api.Test;

import prerna.reactor.agent.run.ClusterRoomTurnLock.RoomTurnLease;

/** A run's claim gives back the cluster turn however its release is timed. */
class AgentRunRegistryUnitTests {

	private final AgentRunRegistry registry = new AgentRunRegistry();
	private final RoomTurnLease lease = mock(RoomTurnLease.class);

	@Test
	void aLeaseGrantedAfterTheCancelIsReleased() {
		AgentRunRegistry.ActiveRun run = registry.claimRoom("run", "room").orElseThrow();
		// The cancel lands while the turn is being granted, before the lease is attached
		assertTrue(registry.requestCancel("run"));

		run.attachLease(lease);

		verify(lease).close();
	}

	@Test
	void anAttachedLeaseIsHeldUntilTheRunCloses() {
		AgentRunRegistry.ActiveRun run = registry.claimRoom("run", "room").orElseThrow();
		run.attachLease(lease);
		verify(lease, never()).close();

		run.close();

		verify(lease).close();
	}
}
