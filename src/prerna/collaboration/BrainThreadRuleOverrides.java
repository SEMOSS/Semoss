package prerna.collaboration;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

/** Explicit chat consent waives topic exclusions for one thread, never global rules. */
final class BrainThreadRuleOverrides {
	private BrainThreadRuleOverrides() {
	}

	static List<BrainRulesGate.Rule> rules(String ownerId, String ownerType, String threadId,
			List<BrainRulesGate.Rule> rules) {
		if (threadId == null || rules.stream().noneMatch(rule -> BrainRuleUtils.EXCLUDE_TOPIC.equals(rule.kind()))) {
			return rules;
		}
		Set<String> overridden = new HashSet<>(CollaborationDbUtils.query(
				"SELECT RULE_ID FROM BRAIN_THREAD_RULE_OVERRIDE WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND THREAD_ID = ?",
				rs -> rs.getString(1), ownerId, ownerType, threadId));
		return rules.stream().filter(rule -> !BrainRuleUtils.EXCLUDE_TOPIC.equals(rule.kind())
				|| !overridden.contains(rule.id())).toList();
	}

	/** Caller holds the ingestion lock and a transaction; only rule-caused state is repaired. */
	static void include(String ownerId, String ownerType, String threadId) {
		BrainTopicReviewProfiles.lock(ownerId, ownerType);
		BrainThreadTopicDecisions.lockThread(ownerId, ownerType, threadId);
		Set<String> people = new HashSet<>(CollaborationDbUtils.query(
				"SELECT PERSON_ID FROM BRAIN_THREAD_PARTICIPANT WHERE OWNER_ID = ? AND OWNER_TYPE = ? AND THREAD_ID = ?",
				rs -> rs.getString(1), ownerId, ownerType, threadId));
		for (BrainRulesGate.Rule rule : BrainRulesGate.activeRules(ownerId, ownerType)) {
			if (!BrainRuleUtils.EXCLUDE_TOPIC.equals(rule.kind()) || !people.contains(rule.personId())) {
				continue;
			}
			if (!CollaborationDbUtils.exists("SELECT 1 FROM BRAIN_THREAD_RULE_OVERRIDE WHERE OWNER_ID = ? "
					+ "AND OWNER_TYPE = ? AND THREAD_ID = ? AND RULE_ID = ?", ownerId, ownerType, threadId, rule.id())) {
				CollaborationDbUtils.update("INSERT INTO BRAIN_THREAD_RULE_OVERRIDE "
						+ "(OWNER_ID, OWNER_TYPE, THREAD_ID, RULE_ID, CHANGED_BY, CHANGED_AT) VALUES (?, ?, ?, ?, ?, ?)",
						ownerId, ownerType, threadId, rule.id(), BrainProfileUtils.YOU, CollaborationDbUtils.now());
			}
			CollaborationDbUtils.update("UPDATE BRAIN_THREAD_PARTICIPANT SET INCLUDED = ?, EXCLUDED_BY = NULL, "
					+ "EXCLUDED_RULE_ID = NULL, EXCLUDED_AT = NULL, HIDDEN_COUNT = 0 WHERE OWNER_ID = ? AND OWNER_TYPE = ? "
					+ "AND THREAD_ID = ? AND EXCLUDED_BY = ? AND EXCLUDED_RULE_ID = ?", true, ownerId, ownerType,
					threadId, BrainThreadUtils.RULE, rule.id());
			CollaborationDbUtils.update("UPDATE BRAIN_MESSAGE SET DECISION = ?, RULE_ID = NULL WHERE OWNER_ID = ? "
					+ "AND OWNER_TYPE = ? AND THREAD_ID = ? AND DECISION = ? AND RULE_ID = ?",
					BrainRulesGate.INGESTED, ownerId, ownerType, threadId, BrainRulesGate.EXCLUDED, rule.id());
		}
		for (String topic : BrainThreadTopicDecisions.rejected(ownerId, ownerType, threadId)) {
			BrainThreadTopicDecisions.remember(ownerId, ownerType, threadId, topic, false);
		}
		WorkThreadInsights.markStale(ownerId, ownerType, threadId);
	}
}
