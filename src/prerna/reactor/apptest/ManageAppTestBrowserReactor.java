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
package prerna.reactor.apptest;

import java.util.Map;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.nounmeta.NounMetadata;

/** Internal browser-worker transport, deliberately not exposed in the agent toolbox. */
public class ManageAppTestBrowserReactor extends AbstractAppTestReactor {
    public ManageAppTestBrowserReactor() {
        keysToGet = new String[] { "project", "action", "clientId", "jobId", "lease", "payload" };
        keyRequired = new int[] { 1, 1, 1, 0, 0, 0 };
    }
    @Override public NounMetadata execute() {
        organizeKeys();
        if (!AppTestBrowserPolicy.usesWasm()) throw new IllegalArgumentException("TinyBrowser WASM is not enabled for this instance");
        String target = targetProject(), owner = AppTestRuns.ownerOf(requireUser()), client = getString("clientId");
        Object result = switch (getString("action")) {
            case "claim" -> AppTestWasm.claim(owner, target, client);
            case "request" -> AppTestWasm.request(owner, target, client, getString("jobId"), getString("lease"), getMap("payload"));
            case "finish" -> AppTestWasm.finish(owner, target, client, getString("jobId"), getString("lease"), getMap("payload"));
            default -> throw new IllegalArgumentException("Browser worker action must be claim, request or finish");
        };
        return new NounMetadata(result, PixelDataType.MAP, PixelOperationType.OPERATION);
    }
    @Override public ReactorDefinition getReactorDefinition() {
        return super.getReactorDefinition().description("Internal experimental TinyBrowser WASM worker bridge. Requires app edit access. Browser reports are untrusted client evidence and cannot authorize automatic merges. Never call from the app agent.")
                .key("project", "Explicit app project ID")
                .key("action", "claim, request or finish")
                .key("clientId", "Ephemeral UI tab UUID")
                .key("jobId", "Job UUID from claim, for request/finish")
                .key("lease", "Private opaque lease from claim; never log or persist")
                .key("payload", key -> key.type(Map.class).description("Bounded synthetic request or per-test result"))
                .output(Map.class, "Private worker manifest, isolated response or acknowledgement");
    }
}
