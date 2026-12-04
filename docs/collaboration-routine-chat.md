# Chat about routine output

The latest completed inbox daily brief and weekly meeting agendas expose **Chat
about this**. Opening it creates a private Collaboration room whose first visible
assistant message is the exact saved output. No model or routine run is started
until the user sends a follow-up. Reopening the same output resumes its discussion;
a new routine run gets a separate room. **Open session** still opens the original
automation execution.

```text
WorkOpenRoutineRoom(
  routineId=["inbox-daily-brief"],
  startedAt=["2026-10-15T12:00:00Z"]
);
```

`routineId` is `inbox-daily-brief` or `weekly-meeting-agendas`. The response is
`{ "roomId": "…" }`. The UI sends the displayed run's `startedAt`; a changed latest
run is rejected with instructions to refresh. Missing, blank, running, and failed
outputs cannot open a discussion. The server resolves the owner from the signed-in
session and reads the saved summary itself.

Rooms use `SYSTEM__COLLABORATION`, the configured accessible Collaboration model,
and the existing chat lifecycle. Existing mail search and Microsoft 365 email and
calendar tools are available through the normal Collaboration assistant. Direct
Microsoft tools require the user's existing Microsoft sign-in and granted scopes;
scheduled-run credentials are not copied into the room. Existing tool approval
behavior is preserved.

Deploy the new backend reactor with the frontend change. No database migration is
needed. Deterministic room and initial-message identifiers let failed creation or
message persistence be retried without duplicating the conversation.

Focused verification: `WorkRoutineRoomUnitTests` exercises persistence, owner
isolation, reuse, and stale output; frontend routine tests exercise both actions,
pending and error states, response validation, and navigation. Live model and
Microsoft access remain integration checks after deployment.

## Mail added as chat context

The mailbox list's **Add to Chat** and the opened message/thread's **Add to
Context** use `BrainImportChatMail` to import the permitted conversation and file
it under relevant existing topics. Merely opening mail does not import it.
Adding to chat is consent to ingest, not a topic assignment. The normal Brain
classifier scores permitted message content against existing topics, including
the "Something else" option, and uses the existing filing/review thresholds.
Folder links alone do not file explicitly added mail. Unrelated or low-confidence
threads stay unassigned; near matches retain Brain's normal suggested/review state.
Re-adding a thread re-evaluates automatic links (including earlier folder-based
filing); manually assigned and accepted onboarding links remain unchanged.
Classifier failures are surfaced and do not erase existing topic links.

Explicitly adding mail waives existing person-level topic exclusions for that
thread, including future replies. The topic rules remain active for other
threads. Previously excluded participant/message state is repaired, and previous
topic rejections on this thread are cleared so normal topic matching can run
again; unrelated rejected topics are not forcibly linked. A newly created topic
rule requires fresh explicit consent.

Global never-ingest rules always win, including sender, domain, folder, keyword,
and exclude-everywhere rules. A blocked selection fails without saving an import
or changing its topic overrides. Blocked members of an otherwise permitted
conversation are skipped. Channel-wide and manually excluded thread participants
are not topic-rule overrides and remain excluded.

Deploy the backend and restart: Collaboration schema initialization creates
`BRAIN_THREAD_RULE_OVERRIDE` and its owner/thread/rule index automatically.
Exceptions are scoped to both owner ID and authentication type, store rule IDs
rather than message bodies, and are removed by **Reset my data**.
