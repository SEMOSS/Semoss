# Local Collaboration mail fixture

For local testing without an Outlook login, set `COLLABORATION_FIXTURE_MAIL`
to the absolute path of a Graph-shaped JSON array. Configure it as an RDF_Map
property or as an environment variable in the backend process; the RDF_Map
property takes precedence. Restart the backend after configuring the setting.
New reads reload the fixture, so appended messages do not require a restart.
Do not configure this setting in production.

Each message needs a unique `id`, a `conversationId`, a `parentFolderId` ending
in `-inbox` or `-sentitems`, a Graph-shaped `from`, and a `receivedDateTime`.
Include at least one sent message whose sender is the fixture mailbox owner;
Brain uses it to identify that owner. For example:

```json
[
  {
    "id": "fixture-inbox-1",
    "conversationId": "fixture-thread-1",
    "parentFolderId": "fixture-inbox",
    "from": {"emailAddress": {"name": "Sender", "address": "sender@example.com"}},
    "toRecipients": [{"emailAddress": {"address": "owner@example.com"}}],
    "subject": "Test message",
    "receivedDateTime": "2026-01-01T10:00:00Z",
    "isRead": false,
    "body": {"contentType": "text", "content": "Test content"}
  },
  {
    "id": "fixture-sent-1",
    "conversationId": "fixture-thread-1",
    "parentFolderId": "fixture-sentitems",
    "from": {"emailAddress": {"name": "Owner", "address": "owner@example.com"}},
    "toRecipients": [{"emailAddress": {"address": "sender@example.com"}}],
    "subject": "Re: Test message",
    "receivedDateTime": "2026-01-02T10:00:00Z",
    "isRead": true,
    "body": {"contentType": "text", "content": "Test reply"}
  }
]
```

Sign in to SEMOSS, open a Collaboration chat, and use **Open Emails** with
Outlook selected. The existing `MicrosoftOutlookListMail`,
`MicrosoftOutlookListMailFolders`, and `MicrosoftOutlookGetMail` Pixels now
read the fixture without Microsoft login. IDs remain the fixture IDs so Brain
can fetch the selected message. The fixture applies server-wide to all users,
not just Collaboration, until the setting is removed. It does not populate a
real Outlook mailbox; Outlook writes and attachment downloads still use the
real Microsoft connector and require Microsoft login.

Opening an Outlook email from Collaboration's **Open Emails** imports the selected
conversation (up to 100 messages) through the existing folder and ingestion rules,
then classifies its permitted threads against the current topics. The Work/Topics
view refreshes after the operation. Ordinary Outlook connector reads remain
read-only. Mail must be enabled and onboarding import complete; blocked mail,
incomplete thread reads, and classification failures are reported without preventing
the mailbox viewer from opening. Assignment still uses the configured confidence
thresholds and preserves manually confirmed or rejected topic decisions. Opening
one conversation does not import unrelated conversations among newly added mail.
