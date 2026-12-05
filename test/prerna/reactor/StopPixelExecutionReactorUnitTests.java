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
package prerna.reactor;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

import org.junit.jupiter.api.Test;

import prerna.auth.AccessToken;
import prerna.auth.AuthProvider;
import prerna.auth.User;
import prerna.om.Insight;
import prerna.sablecc2.comm.PixelJobManager;
import prerna.sablecc2.comm.PixelJobStatus;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.tcp.client.SocketClient;

class StopPixelExecutionReactorUnitTests {

	@Test
	void stoppingACompletedJobKeepsItAvailableForResultRetrieval() {
		AccessToken login = new AccessToken();
		login.setId("owner");
		login.setProvider(AuthProvider.NATIVE);
		User user = spy(new User());
		user.setAccessToken(login);
		SocketClient python = mock(SocketClient.class);
		doReturn(python).when(user).getPythonSocketClient(false);
		Insight insight = new Insight();
		insight.setUser(user);

		PixelJobManager jobs = PixelJobManager.getManager();
		var job = jobs.makeJob(insight, "session", "route");
		String jobId = job.getJobId();
		try {
			job.setStatus(PixelJobStatus.PROGRESS_COMPLETE);
			StopPixelExecutionReactor reactor = new StopPixelExecutionReactor();
			reactor.setInsight(insight);
			NounStore inputs = new NounStore("StopPixelExecution");
			inputs.makeNoun(ReactorKeysEnum.ID.getKey()).addLiteral(jobId);
			reactor.setNounStore(inputs);

			assertEquals("Pixel job " + jobId + " already completed", reactor.execute().getValue());
			verify(python, never()).interruptInsightJob(insight.getInsightId(), jobId);
			assertSame(job, jobs.getJob(jobId));
		} finally {
			jobs.clearJob(jobId);
			jobs.removeJob(jobId);
		}
	}
}
