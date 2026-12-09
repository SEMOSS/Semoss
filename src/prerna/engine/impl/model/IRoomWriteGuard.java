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
package prerna.engine.impl.model;

/**
 * A check {@link RoomMessageStore} runs before it saves a room's messages, so
 * work that may no longer write to a room, such as an agent run that was
 * stopped, is refused before anything is saved.
 *
 * <p>
 * A guard belongs to one thread: {@link RoomMessageStore#setWriteGuard}
 * installs it for the calling thread only, and the code that installs it hands
 * it to any thread it starts for the same work.
 */
@FunctionalInterface
public interface IRoomWriteGuard {

	/**
	 * Checks that the calling work may still save the messages of a room.
	 *
	 * @param roomId the room about to be saved
	 * @throws RuntimeException when the work may no longer write to the room;
	 *                          nothing is saved
	 */
	void checkCanWrite(String roomId);
}
