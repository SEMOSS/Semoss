# Chat about routine output

**Chat about this** opens a private discussion of the completed daily brief.
The first assistant message contains the saved brief. For Executive Email
Assistant, it opens the agent's original run room with the report and tool
history. Reopening an output resumes its discussion. A new run gets its own
room. Opening an output starts no model call or routine run.

```text
WorkOpenRoutineRoom(
  routineId=["inbox-daily-brief"],
  startedAt=["2026-10-15T12:00:00Z"]
);
```

Use `inbox-daily-brief` or `executive-email-assistant` for a system routine.
Owners can also open a custom routine by its ID. The response is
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
