package prerna.om;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
import java.nio.file.Path;
import java.nio.file.Paths;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import prerna.util.SymlinkHelper;
import prerna.util.sandbox.SandboxSettings;

/**
 * Where an engine query's result file goes for a jailed python worker: the worker's own server
 * folder, named as the host and the worker each see it.
 */
class ClientProcessWrapperScratchFolderUnitTests {

	@TempDir
	Path temp;

	private static ClientProcessWrapper wrapper(SymlinkHelper helper, String serverDirectory) throws Exception {
		ClientProcessWrapper cpw = new ClientProcessWrapper();
		set(cpw, "chrootSymlinkHelper", helper);
		set(cpw, "serverDirectory", serverDirectory);
		return cpw;
	}

	private static void set(ClientProcessWrapper cpw, String name, Object value) throws Exception {
		Field field = ClientProcessWrapper.class.getDeclaredField(name);
		field.setAccessible(true);
		field.set(cpw, value);
	}

	private static SymlinkHelper helper(SandboxSettings.Mode mode, String chroot) {
		SymlinkHelper helper = mock(SymlinkHelper.class);
		when(helper.getSandboxMode()).thenReturn(mode);
		when(helper.getUserChrootFolder()).thenReturn(chroot);
		return helper;
	}

	@Test
	void namespaceWorkerUsesItsServerFolderAtTheSamePath() throws Exception {
		Path server = temp.resolve("InsightCache").resolve("a123");
		ClientProcessWrapper cpw = wrapper(helper(SandboxSettings.Mode.NAMESPACE, temp.resolve("chroot").toString()),
				server.toString());

		ClientProcessWrapper.WorkerScratchFolder folder = cpw.jailedWorkerScratchFolder();

		assertNotNull(folder);
		assertEquals(server.toAbsolutePath().normalize(), folder.host());
		assertEquals(server.toAbsolutePath().normalize().toString().replace("\\", "/"), folder.inWorker());
	}

	@Test
	void fakechrootWorkerSeesItsServerFolderRelativeToTheChroot() throws Exception {
		Path chroot = temp.resolve("chroot").resolve("viewer-1");
		Path server = chroot.resolve("opt").resolve("semosshome").resolve("a456");
		ClientProcessWrapper cpw = wrapper(helper(SandboxSettings.Mode.FAKECHROOT, chroot.toString()),
				server.toString());

		ClientProcessWrapper.WorkerScratchFolder folder = cpw.jailedWorkerScratchFolder();

		assertNotNull(folder);
		assertEquals(server.toAbsolutePath().normalize(), folder.host());
		assertEquals("/opt/semosshome/a456", folder.inWorker());
	}

	@Test
	void fakechrootServerFolderOutsideTheChrootIsNotUsed() throws Exception {
		Path chroot = temp.resolve("chroot").resolve("viewer-1");
		ClientProcessWrapper cpw = wrapper(helper(SandboxSettings.Mode.FAKECHROOT, chroot.toString()),
				temp.resolve("elsewhere").resolve("a789").toString());

		assertNull(cpw.jailedWorkerScratchFolder());
	}

	@Test
	void fakechrootServerFolderThatIsTheChrootItselfIsNotUsed() throws Exception {
		Path chroot = temp.resolve("chroot").resolve("viewer-1");
		ClientProcessWrapper cpw = wrapper(helper(SandboxSettings.Mode.FAKECHROOT, chroot.toString()),
				chroot.toString());

		assertNull(cpw.jailedWorkerScratchFolder());
	}

	@Test
	void unjailedWorkerKeepsTheInsightFolder() throws Exception {
		assertNull(wrapper(null, temp.resolve("a1").toString()).jailedWorkerScratchFolder());
	}

	@Test
	void otherSandboxModesAreNotHandledHere() throws Exception {
		String server = temp.resolve("a1").toString();
		assertNull(wrapper(helper(SandboxSettings.Mode.NONO, null), server).jailedWorkerScratchFolder());
		assertNull(wrapper(helper(SandboxSettings.Mode.OPENSHELL, null), server).jailedWorkerScratchFolder());
	}

	@Test
	void debugWorkerStartedElsewhereIsNotUsed() throws Exception {
		ClientProcessWrapper cpw = wrapper(helper(SandboxSettings.Mode.NAMESPACE, null), temp.resolve("a1").toString());
		set(cpw, "debug", true);

		assertNull(cpw.jailedWorkerScratchFolder());
	}

	@Test
	void workerWithoutAServerFolderIsNotUsed() throws Exception {
		assertNull(wrapper(helper(SandboxSettings.Mode.NAMESPACE, null), null).jailedWorkerScratchFolder());
		assertNull(wrapper(helper(SandboxSettings.Mode.NAMESPACE, null), " ").jailedWorkerScratchFolder());
	}

	@Test
	void serverFolderPathIsNormalized() throws Exception {
		Path server = temp.resolve("x").resolve("..").resolve("a1");
		ClientProcessWrapper cpw = wrapper(helper(SandboxSettings.Mode.NAMESPACE, null), server.toString());

		assertEquals(Paths.get(temp.resolve("a1").toString()).toAbsolutePath().normalize(),
				cpw.jailedWorkerScratchFolder().host());
	}
}
