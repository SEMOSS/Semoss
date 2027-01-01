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
package prerna.util.sandbox;

import java.io.IOException;

import prerna.util.SymlinkHelper;

/**
 * Moves host paths into an external sandbox.
 *
 * <p>
 * The counterpart of {@link SandboxInjector} for the sandboxes that keep their
 * own copies of files. Both are the per-mode collaborator that
 * {@link SymlinkHelper} hands a path to where another mode would symlink it:
 *
 * <table>
 * <caption>mode collaborators</caption>
 * <tr>
 * <th>Mode</th>
 * <th>Collaborator</th>
 * <th>What it does with the path</th>
 * </tr>
 * <tr>
 * <td>NAMESPACE</td>
 * <td>{@link SandboxInjector}</td>
 * <td>adds it to the namespace jail's allowed set over the control socket</td>
 * </tr>
 * <tr>
 * <td>OPENSHELL</td>
 * <td>{@link SandboxTransporter}</td>
 * <td>copies the tree into the sandbox</td>
 * </tr>
 * <tr>
 * <td>NONO</td>
 * <td>{@link NonoTransporter}</td>
 * <td>copies the tree into the user's workspace folder on this host</td>
 * </tr>
 * </table>
 *
 * <p>
 * The distinction is worth stating because it is not an implementation detail:
 * a namespace jail sees the real folders of this host, so binding the real path
 * is enough. The other two read their own copies, so the bytes have to be
 * transferred. <b>Making the path visible is not making it present.</b> A
 * worker that calls {@code sys.path.insert} on an asset path, or opens an asset
 * by absolute path, needs the file itself in the sandbox, not only its path.
 */
public interface SandboxTransporter {

	/**
	 * Makes {@code absPath} (a file or directory tree on this host) available
	 * inside the sandbox, at the path {@link #resolveSandboxPath(String)} gives.
	 *
	 * <p>
	 * Implementations must be idempotent: the same path is requested repeatedly
	 * (every insight, project open and MCP call re-symlinks), and re-transferring a
	 * tree on each call would be a per-request cost with no benefit.
	 *
	 * @param absPath host path, already normalised
	 * @return true if the path is present in the sandbox after the call
	 */
	boolean transport(String absPath);

	/**
	 * Same as {@link #transport(String)}, for a project's app root that the user
	 * may only view: the sandbox gets the read-only user's copy, which leaves out
	 * the custom reactor source, the compiled classes, the portals and the git
	 * folder, the same as in the other sandbox modes. Sending the root again in
	 * full, with {@code viewOnly} false, is how an upgrade to edit access is
	 * followed.
	 *
	 * @param absPath  host path, already normalised
	 * @param viewOnly true to send the read-only user's copy
	 * @return true if the path is present in the sandbox after the call
	 */
	boolean transport(String absPath, boolean viewOnly);

	/**
	 * Withdraws a transported path when the backend supports revocation (e.g.,
	 * deleting a local deposit in {@code NONO} mode). Backends that cannot revoke
	 * return {@code false}.
	 *
	 * @param absPath host path, already normalised
	 * @return true if a grant was withdrawn
	 */
	default boolean revoke(String absPath) {
		return false;
	}

	/**
	 * Copies modified or newly created files of a transported read-write root back
	 * to the host. Backends that manage write-back elsewhere return {@code 0}.
	 *
	 * @param absPath host path, already normalised
	 * @return number of files written back to the host
	 * @throws IOException when write-back fails
	 */
	default int fetchBack(String absPath) throws IOException {
		return 0;
	}

	/**
	 * Copies one file the worker wrote back to its host path, when the sandbox
	 * holds a newer one than the host. Backends that do not keep a copy on this
	 * host do nothing.
	 *
	 * @param absPath host path of the file, which may not exist on the host yet
	 * @return true if the file was copied
	 * @throws IOException when the copy fails, or the worker put a symbolic link on
	 *                     the way to it
	 */
	default boolean fetchFile(String absPath) throws IOException {
		return false;
	}

	/**
	 * Maps a host path to the path visible inside the sandbox. Backends whose
	 * sandbox uses the same absolute paths as the host return {@code hostAbsPath}
	 * unchanged.
	 *
	 * @param hostAbsPath absolute host path
	 * @return path usable inside the sandbox
	 */
	default String resolveSandboxPath(String hostAbsPath) {
		return hostAbsPath;
	}

	/**
	 * Refreshes deposited copies in the sandbox with any files created or updated
	 * more recently on the host (e.g. by Java-side {@code WriteFile} /
	 * {@code EditFile} / {@code WriteObjectToFile}). Backends that do not mirror
	 * host files locally do nothing.
	 */
	default void refreshFromHost() {
		// no-op by default
	}

	/**
	 * Called when a project is placed in this user's sandbox, so a backend that
	 * hands the project's secrets to the sandbox only at start can pick up one
	 * loaded later. Most backends do nothing.
	 *
	 * @param projectId the project that was just placed
	 */
	default void projectActivated(String projectId) {
		// no-op by default
	}

	/**
	 * Releases what the collaborator holds when the worker goes away, as far as it
	 * can.
	 *
	 * @return true if the collaborator released cleanly
	 */
	boolean close();
}
