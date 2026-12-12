package prerna.reactor.collaboration;

import java.util.Map;

import prerna.collaboration.CollaborationWikiUtils;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.nounmeta.NounMetadata;

public class WorkSetupNotesReactor extends AbstractCollaborationReactor {
	private static final String ACTION = "action";

	public WorkSetupNotesReactor() {
		this.keysToGet = new String[] { ACTION };
		this.keyRequired = new int[] { 1 };
	}

	@Override
	public NounMetadata execute() {
		return mapResult(CollaborationWikiUtils.setupNotes(getUser(), getString(ACTION)));
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description("Prepare personal Notes or build a starter overview")
				.key(ACTION, "initialize, upgrade, repair, or build")
				.output(Map.class, "Whether Notes changed");
	}
}
