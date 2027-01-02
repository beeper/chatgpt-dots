# Architecture

A Go connector that maps one existing ChatGPT Dot conversation to Matrix using
mautrix BridgeV2. It runs standalone or as a module in Megabridge.

## Ownership

| Component | Responsibility |
| --- | --- |
| `cmd/chatgpt-dots` | Standalone startup through `mxmain.BridgeMain`. |
| `pkg/chatgpt` | Native authentication, Dot discovery, messaging, task metadata and media. |
| `pkg/connector` | Login, identity, Matrix conversion and delivery checkpoints. |
| BridgeV2 | Provisioning, event mappings, database and Matrix encryption. |
| Megabridge / Megamanager | Cloud hosting and lifecycle. |
| Services / SDK / clients | Network availability, account setup and presentation. |

The cloud network ID is `chatgpt-dots`. Standalone development uses a separate
self-hosted registration; there is no embedded/on-device connector.

## Identity

The standard cookie login flow obtains renewable ChatGPT credentials. Account,
Dot, room and member IDs are verified before messaging; reauthentication keeps
the existing mappings. Credential scope and storage are covered in
[Security](../SECURITY.md).

The Dot's avatar, authenticated user's profile and client network icon are
separate. The account subtitle uses the authenticated email. Avatars refresh on
connect and every 30 minutes.

## Messages and recovery

When backfill is enabled, new logins import the latest 32 messages on room
creation so the chat appears immediately and live messaging works right away,
then seed the BridgeV2 backward backfill queue to import all older messages down
to the first message in 32-message batches (and on demand when scrolling up)
with zero notifications or unread counts. Existing logins backfill pre-link
history through the same backward backfill queue without recreating the room.
REST polling fetches new messages and rechecks recent ones every 3 seconds, or
every 30 seconds while the native WebSocket is connected. Normal polls skip
unchanged recent messages, and targeted refreshes update already-bridged
messages (including pre-link messages) when edits or reactions arrive.

Native message IDs and stable attachment-part IDs map to Matrix events.
Delivery is synchronous, with checkpoints saved after all parts are persisted.
Retries reuse completed parts. Outgoing request IDs derive from Matrix events,
allowing uncertain sends to be checked before retrying.

Native `reply_to.message_id` and `reply_root_message_id` become Matrix reply and
thread relationships. Outgoing replies send only the native parent message ID;
ChatGPT determines the reply root. Replies can include text or media and target
either participant's messages. Retry reservations include the reply target, and
an uncertain reply is reconciled through the native reply history before another
send is attempted. Targets must belong to the same bridged account and room.

Text is rendered as safe Matrix HTML. Outgoing media uses native room uploads
with a 20 MiB bridge limit; incoming media streams into Matrix up to the
homeserver's media upload limit. Task attachments become cards whose
title and status update in place, not Matrix threads. Cards refresh every few
seconds while changing and back off while unchanged. After a successful refresh
confirms a task has been finished for an hour, its card leaves frequent polling.
Full scans still refresh it to recover later resumes.

## Native activity

The native WebSocket supplies typing heartbeats and triggers reconciliation for
verified Dot rooms. Typing expires rather than being replayed after reconnect.
Read receipts use the native read cursors and timestamps, not inferred
activity. Reading the chat in Beeper moves your ChatGPT read cursor to the
newest message read, and reading it in ChatGPT marks the same message read in
Beeper. Reaction snapshots reconcile independently of message content.
Typing is incoming-only. Both participants' reactions are
synced, including the owner's reactions made in ChatGPT. The native protocol
allows one emoji per participant per message: adding another replaces it, and
removing it uses the native reaction DELETE endpoint. Before removing a reaction,
the bridge checks that it still matches the native one, so removing an older
Matrix reaction does not clear an already-observed replacement.

Reply and reaction request shapes follow the native web client's
[messaging implementation](https://chatgpt.com/cdn/assets/async/963553.432cebca7f.js),
inspected on October 25, 2026. The emoji picker accepts emoji beyond its quick
suggestions; the bridge does not restrict reactions to that suggestion list.

## Confirmations

Native `content.elicitation` requests remain attached to their original message.
The standard BridgeV2 command processor handles `!dots accept <code>`, `!dots decline <code>`
and `!dots check <code>` in the chat without requiring quoted replies. The code
binds the request definition to its persisted message in that account and room.
Before submitting a decision the
connector verifies the account, room members, original Dot sender, request
definition and provider's current request fingerprint. Only confirmations
with no form fields or one native confirmation checkbox, and Codex tool
approvals (`_meta.codex_approval_kind` `mcp_tool_call` with no form fields), can be
answered from Beeper; other requests link to the native ChatGPT interface.
`!dots accept-conversation <code>` and `!dots accept-always <code>` accept a tool
approval with `_meta.persist` `session` or `always`, only when the request lists
that option.

A request that can be answered from Beeper is bridged as a poll whose answer IDs
are those command names. A vote runs the same checks and submission as the
command and is refused once the poll has ended. The poll ends when ChatGPT marks
the request resolved or expired; open polls are re-read whenever the bridge
rechecks recent messages, including after a restart. Cards bridged before polls
existed stay text and keep their commands.

A request whose only form field is a fixed choice (a string `enum`, `oneOf` or
`anyOf` of constants, or a boolean) is a poll with one answer per option plus
Decline; a vote accepts the request with that field set. A Dot message with
`message_metadata.option_picker.options` is a poll too. A vote sends the chosen
option as a reply carrying `option_picker.selection`, the same message ChatGPT's
app sends, once and without retry. Those replies are hidden like in ChatGPT, and
the poll ends when one exists or the picker's `selected` is set.

The login metadata reserves the decision before submission using a hashed key
that works in PostgreSQL and SQLite. Existing SQLite reservations remain valid
after upgrading. Only a provider `applied` response is reported as confirmation.
An ambiguous response remains reserved across restart and can be inspected
without repeating the POST.

See the [README](../README.md) for supported features and limitations.
