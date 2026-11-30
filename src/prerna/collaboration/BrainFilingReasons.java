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
package prerna.collaboration;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

// what a filed or suggested thread link remembers about why, kept small: the best few scores, not every topic's
final class BrainFilingReasons {

	static final int KEEP = 3;

	private BrainFilingReasons() {
	}

	// scores as whole percents for the best few topics (and this one), plus whether a topic VIP lifted it
	static Map<String, Object> forLink(Map<String, Double> scores, String topicId, boolean vip) {
		List<Map.Entry<String, Double>> ranked = new ArrayList<>(scores.entrySet());
		ranked.sort((a, b) -> Double.compare(b.getValue(), a.getValue()));
		Map<String, Object> kept = new LinkedHashMap<>();
		for (Map.Entry<String, Double> e : ranked.subList(0, Math.min(KEEP, ranked.size()))) {
			kept.put(e.getKey(), percent(e.getValue()));
		}
		if (!kept.containsKey(topicId) && scores.containsKey(topicId)) {
			kept.put(topicId, percent(scores.get(topicId)));
		}
		Map<String, Object> signals = new LinkedHashMap<>();
		signals.put("v", 2);
		signals.put("scores", kept);
		if (vip) {
			signals.put("vip", true);
		}
		return signals;
	}

	// the reason to show for one link; reads the older shape too, which stored every topic's score as a fraction
	static Map<String, Object> read(Map<String, Object> signals, String topicId) {
		if (signals == null || signals.isEmpty()) {
			return null;
		}
		Map<String, Object> reason = new LinkedHashMap<>();
		boolean current = signals.get("v") != null;
		Map<String, Double> percents = new LinkedHashMap<>();
		if ((current ? signals.get("scores") : signals) instanceof Map<?, ?> scores) {
			for (Map.Entry<?, ?> e : scores.entrySet()) {
				if (e.getValue() instanceof Number n) {
					percents.put(String.valueOf(e.getKey()), current ? n.doubleValue() : 100 * n.doubleValue());
				}
			}
		}
		if (percents.containsKey(topicId)) {
			reason.put("score", (int) Math.round(percents.get(topicId)));
		}
		String otherId = null;
		for (Map.Entry<String, Double> e : percents.entrySet()) {
			if (!e.getKey().equals(topicId) && (otherId == null || e.getValue() > percents.get(otherId))) {
				otherId = e.getKey();
			}
		}
		// a topic scored 0 is not worth showing as a runner-up
		if (otherId != null && Math.round(percents.get(otherId)) > 0) {
			Map<String, Object> other = new LinkedHashMap<>();
			other.put("topicId", otherId);
			other.put("score", (int) Math.round(percents.get(otherId)));
			reason.put("other", other);
		}
		if (Boolean.TRUE.equals(signals.get("vip"))) {
			reason.put("vip", true);
		}
		if (Boolean.TRUE.equals(signals.get("folder"))) {
			reason.put("folder", true);
		}
		return reason.isEmpty() ? null : reason;
	}

	private static int percent(double score) {
		return (int) Math.round(100 * score);
	}
}
