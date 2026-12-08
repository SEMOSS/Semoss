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

import prerna.util.Utility;

/** Instance-wide browser capability shared by replay validation and the UI configuration response. */
public final class AppTestBrowserPolicy {
    public static final String USE_TINYBROWSER_PROPERTY = "APP_TEST_USE_TINYBROWSER";
    public static final String ALLOW_HEADED_PROPERTY = "APP_TEST_ALLOW_HEADED";

    private AppTestBrowserPolicy() { }

    /** TinyBrowser is opt-in; a missing/invalid flag keeps the normal Chromium provider. */
    static boolean usesTinyBrowser() {
        String configured = Utility.getDIHelperProperty(USE_TINYBROWSER_PROPERTY);
        return configured != null && Boolean.parseBoolean(configured.trim());
    }

    /** The experimental UI branch hosts WASM by default; NATIVE retains the daemon pilot. */
    static boolean usesWasm() {
        String runtime = Utility.getDIHelperProperty("APP_TEST_TINYBROWSER_RUNTIME");
        if (usesTinyBrowser() && runtime != null && !runtime.isBlank()
                && !runtime.equalsIgnoreCase("WASM") && !runtime.equalsIgnoreCase("NATIVE"))
            throw new IllegalArgumentException("APP_TEST_TINYBROWSER_RUNTIME must be WASM or NATIVE");
        return usesTinyBrowser() && (runtime == null || runtime.isBlank() || runtime.equalsIgnoreCase("WASM"));
    }

    static String engine() { return usesWasm() ? "TINYBROWSER_WASM" : usesTinyBrowser() ? "TINYBROWSER" : "CHROMIUM"; }

    /** Missing, blank and invalid settings keep headed playback disabled. */
    public static boolean allowsHeaded() {
        String configured = Utility.getDIHelperProperty(ALLOW_HEADED_PROPERTY);
        return !usesTinyBrowser() && configured != null && Boolean.parseBoolean(configured.trim());
    }

    static void requireHeadedAllowed() {
        if (usesTinyBrowser()) {
            throw new IllegalArgumentException("TinyBrowser supports headless playback only. Use headless=true and keepOpen=false.");
        }
        if (!allowsHeaded()) {
            throw new IllegalArgumentException("Headed regression testing is disabled for this instance. Use headless=true, or enable "
                    + ALLOW_HEADED_PROPERTY + " in RDF_Map.prop on a backend with a graphical desktop.");
        }
    }
}
