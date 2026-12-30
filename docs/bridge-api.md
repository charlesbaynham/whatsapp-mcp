# whatsapp-bridge REST API

All endpoints are under `/api`, JSON in and out, served on the address in
`WHATSAPP_BRIDGE_ADDR` (a Unix socket in the hosted deployment: whoever can
open it has full access, so there is no authentication). Errors are
`{"error": "..."}` with a 4xx/5xx status. Endpoints marked *ready* return
`503` until the bridge is connected and logged in.

## Status

| Method | Path | Notes |
| --- | --- | --- |
| GET | `/status` | `{connected, logged_in, jid, nct_salt, reachout_timelock, send_queue}`; always 200 |
| GET | `/reachout-timelock` | *ready*. Asks WhatsApp directly for the account's reach-out time-lock state (see below) instead of waiting for a passive report, and updates it as a side effect. `502` if the query itself fails. |

`reachout_timelock`: `{active, enforcement_type, ends, checked_at}` —
WhatsApp's server-side rate limit on first-contact sends (error 463 on the
send that trips it). `ends` and `checked_at` are RFC 3339 or `null`. Tracked
from three sources: an unsolicited WhatsApp notification, a `/reachout-timelock`
query, and a 463 seen on a send — whichever last reported. A first-contact
`/send` is refused outright while it is active; an established chat is never
affected.

`send_queue`: `{pending, new_contacts_held}` — the main send queue's backlog
(the in-flight send included) and how many first-contact sends are still held
in the new-contact queue in front of it.

## Reading

| Method | Path | Query | Returns |
| --- | --- | --- | --- |
| GET | `/chats` | `query, limit, page, include_last_message, sort_by=last_active\|name, unread_only` | `[Chat]` |
| GET | `/chats/unread` | `limit, page` | `[Chat]` with unread incoming messages |
| GET | `/chats/{jid}` | `include_last_message` | `Chat` or 404 |
| GET | `/chats/by-phone/{number}` | | the 1:1 `Chat` whose JID contains the number, or 404 |
| GET | `/contacts` | `query` | `[Contact]` (non-group chats matching name or JID) |
| GET | `/contacts/{jid}/chats` | `limit, page` | `[Chat]` the contact has sent to, plus their 1:1 chat |
| GET | `/contacts/{jid}/last-interaction` | | newest `Message` involving the contact, or 404 |
| GET | `/messages` | `chat_jid, sender, query, after, before, limit, page, include_context, context_before, context_after` | `[Message]`, newest first; with `include_context` each hit is expanded to before/hit/after |
| GET | `/messages/{id}/context` | `before, after, chat_jid` | `{message, before, after}` (before/after in chronological order) |
| GET | `/typing` | | `[{chat_jid, started_at, expires_at}]` — the chats currently showing "typing…", oldest first. Always 200, including before the bridge is connected. |
| GET | `/polls` | `chat_jid, limit, page` | `[Message]` with `media_type: poll`, newest first, each with its `poll` outcome |
| GET | `/polls/{chat_jid}/{message_id}` | | `PollResults` or 404 |

Chats are keyed by bare JID: one per contact, whichever of their devices a
message came from. A device-suffixed `chat_jid` (`44…:7@s.whatsapp.net`) is
accepted anywhere and means the bare one. Older versions stored such chats
separately; they are merged when the store is opened. Events logged before
that keep the JID they were written with.

`Message`: `id, chat_jid, chat_name, sender, sender_name, content, timestamp
(RFC 3339), is_from_me, media_type?, filename?, transcript?,
transcription_status?, poll?, reply_to?`. `content` is what WhatsApp delivered (empty for a
voice note); `transcript` is the spoken text; `transcription_status` is
`ok`, `pending`, `failed`, `timeout` or `disabled`.

`reply_to` (set when the message quotes an earlier one — a swipe-to-reply):
`id, sender?, sender_name?, content?, media_type?, chat_jid?`. `id` is the
quoted message's id (look it up with `/messages/{id}/context`); `content` and
`media_type` are WhatsApp's own copy of the quoted message, so they are there
even when the original predates the store; `chat_jid` is set only when the
quoted message is in another chat ("reply privately" to a group message).
Messages stored before this field existed have no `reply_to`.

`Poll` (the `poll` field of a `media_type: poll` message, whose `content` is
the question): `question, options, selectable_count (1 = single choice, 0 =
any number), results, total_voters`. `results` is one `{option, votes,
voters}` per option in poll order, `voters` being names; it is the tally
*now* — a voter can change or withdraw their vote.

`PollResults`: the `Poll` fields plus `message_id, chat_jid, chat_name,
sender, sender_name, is_from_me, timestamp` and `votes`, one `{voter,
voter_name, selected, timestamp}` per person who has voted (a withdrawn
vote is an empty `selected`).

`Chat`: `jid, name, last_message_time, last_message, last_sender,
last_is_from_me, unread_count, last_read_at, is_group`.

`Contact`: `phone_number, name, jid`.

## Sending and media (*ready*)

| Method | Path | Body | Notes |
| --- | --- | --- | --- |
| POST | `/send` | JSON `{recipient, message, media_path?, media_id?, voice_note?, poll?, block?, idempotency_key?}` or `multipart/form-data` with the same fields (minus `poll`) plus a `file` part | `media_path` must name a file inside the store, checked at submission (`400`); an upload needs no store access. `media_id` sends a file uploaded through `/uploads`: a refused send leaves it usable, an accepted one uses it up (`404` afterwards). `voice_note: true` transcodes to Ogg Opus with ffmpeg and sends a playable voice message. `poll: {question, options, selectable_count?}` sends a poll instead of text or media (2–12 distinct options; `selectable_count` 1 = single choice, the default, 0 = any number); it is stored as a `media_type: poll` message and its votes are collected as they arrive. **Asynchronous by default**: answers `202` with `{success, queued: true, id, ahead, estimated_wait_seconds}` once the message is on the rate-limited send queue. A **first contact** (a person the bridge has no chat with) is held first in a separate new-contact queue spaced ~30 min apart (see the README): the `202` then has `new_contact: true`, `ahead` counts the new contacts in front of it and `estimated_wait_seconds` is hours rather than seconds. `block: true` waits for it to leave and answers `200`/`500` with the real outcome — minutes, potentially; for a poll the outcome's message names the poll's message id. A blocking send to a **first contact** is refused with `422` (`{success: false, new_contact: true, estimated_wait_seconds, message}`) and nothing is queued: it would block for hours, so resubmit without `block`. `idempotency_key` sends at most once: a repeat while the first is queued or after it was sent queues nothing and answers `200` with `{success: true, duplicate: true, id: <first>, queued}`; a failed send does not use the key up. `503` when the queue is full. The submission is durably journaled before the `202`/`200` is answered, so it survives a bridge restart or redeploy — see the README's "Outbound rate limiting". |
| GET | `/send/{id}` | | How a submission went: `{id, state, success, message, new_contact, queued_at, sent_at}`, `state` one of `queued`, `sent`, `failed`; `new_contact: true` marks a first contact, which stays `queued` for as long as the new-contact queue holds it. Survives a restart: a submission still `queued` when the bridge stopped resumes, with its place in the new-contact spacing intact. Finished sends are kept for a bounded time (newest 500, or 7 days); `404` once one ages out. |
| POST | `/uploads` | `{filename, mime_type, ttl_seconds?}` | Reserves an upload slot: `201` with `{media_id, upload_token, expires_at, max_bytes}`. `ttl_seconds` defaults to 900, max 3600. `400` for a type that isn't accepted or doesn't match the filename, `429` with 20 slots outstanding. Not *ready*-gated. |
| GET | `/uploads/{token}` | | `200` if the token can still take a file, `404` if unknown or expired, `409` if used |
| PUT | `/uploads/{token}` | the raw file | Fills the slot, once: `201` with `{success, media_id, bytes, expires_at}`. `413` over `max_bytes`, `415` when the content isn't the declared type; after any failure the token can be used again. An upload not sent by `expires_at` is deleted. |
| POST | `/download` | `{message_id, chat_jid}` | Downloads into the store; returns `{success, message, filename, path}` |
| GET | `/media/{chat_jid}/{message_id}` | | Streams the attachment's bytes (downloading first if needed) |
| POST | `/mark-read` | `{chat_jid, send_receipt}` | The only way read state changes. `send_receipt` sends real blue ticks. Emits `chat.read`. |
| POST | `/typing` | `{chat_jid, state?, duration_seconds?}` | Shows or clears "typing…" in a chat. `state` is `composing` (the default) or `paused`. A composing hold keeps the chatstate repeating until `duration_seconds` (default `WHATSAPP_BRIDGE_TYPING_TTL_SECONDS`, 300, max 1800) runs out, until a `paused` request, or until a message goes out to that chat — whichever comes first; it answers `{success, chat_jid, state, expires_at}`. Starting a hold that already exists extends it (never shortens it) rather than stacking a second refresher, and `paused` is accepted for a chat with no hold. `503` when the bridge has typing turned off (`WHATSAPP_BRIDGE_TYPING=off`). |
| POST | `/groups` | `{name, participants, description?}` | Creates a group owned by this account (the bot is added implicitly as admin). `name` is at most 25 characters; `participants` are phone numbers (optional leading `+`) or user JIDs. First-contact phone numbers are checked with WhatsApp first and skipped if unregistered. Answers `{success, message, group_jid, name, participants: [{requested, jid, added, error_code?, message?}], invite_link?, warnings?}`; `invite_link` is included when someone could not be added directly (e.g. `403`, privacy settings). `400` on bad input or when no participant is addable, `409` while the reach-out time-lock is active, `502` if WhatsApp rejects the create. |
| POST | `/resync` | `{chat_jid, oldest_message_id, oldest_message_timestamp, oldest_message_from_me?, count?}` | Asks WhatsApp for older history before a known message |
| POST | `/messages/{chat_jid}/{id}/transcribe` | | Queues an on-demand transcription of a voice note; a `message.updated` event follows. 503 if transcription is disabled. |

## Events (push)

`GET /api/events` is a `text/event-stream`. It replays every event with id
greater than `?since=` (or the `Last-Event-ID` header), then streams live,
with a `: ping` comment every 15 s. Each frame is

```
id: 123
event: message.new
data: {"id":123,"type":"message.new","chat_jid":"...","message_id":"...","is_from_me":false,"created_at":"...","data":{...}}
```

Persist the last `id` you have fully handled and pass it back as `since` on
reconnect; delivery is at-least-once and the bridge keeps no per-client
state. A consumer that falls too far behind the live feed is disconnected
so that it reconnects and replays, rather than silently skipping events.

Filters: `chat_jid` (events with no chat, like `bridge.status`, always
pass), `types` (comma-separated), `include_from_me` (default false).

| Event | Data | When |
| --- | --- | --- |
| `message.new` | message (`message_id, chat_jid, chat_name, sender, sender_name, content, timestamp, is_from_me, media_type?, filename?, has_media, transcript?, transcription_status?, duration_seconds?, poll?, reply_to?`) | A message became publishable. A reply carries `reply_to` (see `Message`), and the routine-facing `text` shows it inline as `(replying to <name> [<id>]: "<quoted>")`. A voice note is published once, after transcription (or after the transcription timeout), never as media first and text later. A poll carries its `poll` (question, options, empty tally). |
| `message.updated` | same | An on-demand transcription finished |
| `poll.vote` | same envelope, `sender` being the voter, plus `poll_vote: {poll_id, question, selected, results, total_voters}` | Someone voted on (or withdrew their vote from) a poll the bridge knows. `results` is the whole poll's tally after this vote. Fires webhooks like a message; not stored as a message. |
| `chat.read` | `{chat_jid, up_to, source: api\|receipt\|app_state}` | Read marker advanced |
| `bridge.status` | `{connected, logged_in, jid?}` | Connection state changed |

## Webhooks (outbound push to remote consumers)

Unchanged from before and fed from the same event log: `GET/POST
/webhooks`, `DELETE /webhooks/{id}`, `POST /webhooks/{id}/test`,
`POST /webhooks/{id}/enable`. Deliveries carry a bearer token per
subscription because the consumer is remote; they are single-attempt,
rate-capped and auto-disabling, and a subscription's `debounce_seconds` is a trailing window per chat (each message restarts it, capped at `WHATSAPP_WEBHOOK_DEBOUNCE_MAX_WAIT_SECONDS`, default 300, from the batch's first message), which suits firing a Claude routine but not
a consumer that must see every message. Use the event stream for that.

An incoming message matching an enabled `claude_routine` subscription also
starts a typing hold on its chat (`POST /api/typing` above), at dispatch
time rather than at delivery — with a debounce window the delivery, and the
session it wakes, can be a minute later, and the indicator is there to cover
exactly that gap. `generic` subscriptions do not start one.
