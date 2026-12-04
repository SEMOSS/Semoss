package prerna.util.layout;

import java.util.concurrent.TimeUnit;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.graphstream.ui.layout.Layout;

/**
 * Runs the force layouts the platform's diagrams start from, such as the
 * metamodel page and the catalog dependency map, within a limit on steps and on
 * time, so a large or restless graph cannot keep a request waiting.
 */
public final class ForceLayouts {

	private static final Logger classLogger = LogManager.getLogger(ForceLayouts.class);

	/** How settled the force layout has to be before it stops */
	private static final double LAYOUT_STABILIZATION = 0.9;
	/** The most steps the force layout runs, however unsettled */
	private static final int MAX_LAYOUT_STEPS = 1_000;
	/** The longest the force layout runs, however unsettled */
	private static final long LAYOUT_TIME_LIMIT_MS = 5_000;

	private ForceLayouts() {
	}

	/**
	 * Runs a force layout until it settles, or until it has run
	 * {@value #MAX_LAYOUT_STEPS} steps or {@value #LAYOUT_TIME_LIMIT_MS}
	 * milliseconds. A layout stopped early is still usable, since the boxes it
	 * places are separated afterwards ({@link Rectangles}).
	 *
	 * @param layout the layout the graph sends its nodes and edges to
	 */
	public static void settle(Layout layout) {
		long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(LAYOUT_TIME_LIMIT_MS);
		int steps = 0;
		// Each step moves every node once; the run ends when the layout is settled
		// enough, at the step limit or at the time limit, whichever comes first
		while (steps < MAX_LAYOUT_STEPS && layout.getStabilization() < LAYOUT_STABILIZATION) {
			layout.compute();
			steps++;
			if (System.nanoTime() - deadline >= 0) {
				break;
			}
		}
		// A layout that did not settle is still used, and the log says how far it got
		if (layout.getStabilization() < LAYOUT_STABILIZATION) {
			classLogger.info("Stopped a force layout after {} steps, before it settled", steps);
		}
	}
}
