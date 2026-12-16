# Attach files and handle sending

## Attach a verified room file

Create or locate the requested file, check its content, and use its room-relative
path. A file merely named in chat is not attached. To add files to the open email,
call `ComposeEmail` with `openEmailId` and an `attachments` array:

```json
{"openEmailId":"<openEmail.id from context>","attachments":["summary.docx","analysis.xlsx"]}
```

Omit `message`, recipients, and subject when they do not change. Existing attachments
stay. For a new email, include the usual draft fields and the same `attachments`
array. Never pass absolute paths, raw bytes, base64, or a file on another machine.

A call takes up to 10 files, and their total must fit the mailbox's message size
limit; the `attachments` key description gives the current size in MB. Large files
are fine under that limit, so never split one email into several because of size.
Check sizes before attempting the handoff. When over the limit, explain the constraint and offer a smaller output
or an authorized sharing route. Do not silently omit files or report a failed
handoff as success.

The result contains attachment descriptors with `path`, `name`, `size`, and `sha256`
for internal snapshots. The editor loads those snapshots. Do not edit their internal
paths or hashes, read their bytes into model history, or substitute them for the
owner's source files. Changes to an original file after handoff do not update the
already attached snapshot. Reattach the intended revised file when requested and
check for duplicates in the supplied open-email state.

After a successful result, state that the files were added to the email editor.
If the editor reports an attachment loading failure, address it before requesting
send. Do not claim that the mailbox draft was saved or delivered.

## Sending is the owner's

You cannot send email. When the owner asks to send, write the email with `ComposeEmail`
if none is open yet, then tell them to press Send in the editor. Pressing Send saves the
current draft and sends its actual content. Never guess an ID, manufacture a mailbox
`draftId`, or use a provider's send tool or Python/Pixel to bypass the editor. A
`ComposeEmail.shown` result is not proof of delivery; the owner sends from the editor.

## Rejection, cancellation, and failure

If the owner turns the email down, stop. Do not call a provider's send tool or use
Python/Pixel to bypass the decision. Continue with a requested revision, or ask briefly
what they want changed when that is missing.

On a clear failure of `ComposeEmail` or an attachment, report the cause and preserve
the editable draft for correction. Keep composing, attaching, and sending as distinct
states in the final answer: only the owner sends.
