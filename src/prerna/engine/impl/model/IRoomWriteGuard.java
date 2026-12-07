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
