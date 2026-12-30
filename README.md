# WhatsApp MCP Server

This is a Model Context Protocol (MCP) server for WhatsApp.

With this you can search and read your personal Whatsapp messages (including images, videos, documents, and audio messages), search your contacts and send messages to either individuals or groups. You can also send media files including images, videos, documents, and audio messages.

It connects to your **personal WhatsApp account** directly via the Whatsapp web multidevice API (using the [whatsmeow](https://github.com/tulir/whatsmeow) library). All your messages are stored locally in a SQLite database and only sent to an LLM (such as Claude) when the agent accesses them through tools (which you control).

Here's an example of what you can do when it's connected to Claude.

![WhatsApp MCP](./example-use.png)

> To get updates on this and other projects I work on [enter your email here](https://docs.google.com/forms/d/1rTF9wMBTN0vPfzWuQa2BjfGKdKIpTbyeKxhPMcEzgyI/preview)

> *Caution:* as with many MCP servers, the WhatsApp MCP is subject to [the lethal trifecta](https://simonwillison.net/2025/Jun/16/the-lethal-trifecta/). This means that project injection could lead to private data exfiltration.

## Installation

### Prerequisites

- Go
- Python 3.11+
- Anthropic Claude Desktop app (or Cursor)
- UV (Python package manager), install with `curl -LsSf https://astral.sh/uv/install.sh | sh`
- FFmpeg (_optional_) - Only needed for audio messages. If you want to send audio files as playable WhatsApp voice messages, they must be in `.ogg` Opus format. With FFmpeg installed, the MCP server will automatically convert non-Opus audio files. Without FFmpeg, you can still send raw audio files using the `send_file` tool.

### Steps

1. **Clone this repository**

   ```bash
   git clone https://github.com/lharries/whatsapp-mcp.git
   cd whatsapp-mcp
   ```

2. **Run the WhatsApp bridge**

   Navigate to the whatsapp-bridge directory and run the Go application:

   ```bash
   cd whatsapp-bridge
   go run .
   ```

   The first time you run it, you will be prompted to scan a QR code. Scan the QR code with your WhatsApp mobile app to authenticate.

   After approximately 20 days, you will might need to re-authenticate.

3. **Connect to the MCP server**

   Copy the below json with the appropriate {{PATH}} values:

   ```json
   {
     "mcpServers": {
       "whatsapp": {
         "command": "{{PATH_TO_UV}}", // Run `which uv` and place the output here
         "args": [
           "--directory",
           "{{PATH_TO_SRC}}/whatsapp-mcp", // cd into the repo, run `pwd` and enter the output here
           "run",
           "--package", "whatsapp-mcp-server",
           "whatsapp-mcp-server/main.py"
         ]
       }
     }
   }
   ```

   For **Claude**, save this as `claude_desktop_config.json` in your Claude Desktop configuration directory at:

   ```
   ~/Library/Application Support/Claude/claude_desktop_config.json
   ```

   For **Cursor**, save this as `mcp.json` in your Cursor configuration directory at:

   ```
   ~/.cursor/mcp.json
   ```

4. **Restart Claude Desktop / Cursor**

   Open Claude Desktop and you should now see WhatsApp as an available integration.

   Or restart Cursor.

## Running as a hosted service

Both components can also run unattended on a server instead of a laptop.
The Go bridge listens on a Unix socket and stores its state in a
configurable directory; the Python MCP server (and any other client) talks
to that socket and can serve MCP over HTTP instead of stdio. `nix/whatsapp.nix`
is the reference deployment: one hardened systemd unit per client, each its
own user, admitted to the socket by group membership and nothing else.

### `whatsapp-bridge` environment variables

| Variable | Default | Purpose |
| --- | --- | --- |
| `WHATSAPP_STORE_DIR` | `store` | Directory for `whatsapp.db`, `messages.db`, `sendqueue.db` (the outbound send queue's own journal — see "Outbound rate limiting" below) and downloaded media |
| `WHATSAPP_BRIDGE_ADDR` | `127.0.0.1:8080` | Listen address: a TCP `host:port`, or `unix:/path/to.sock` (mode 0660) |
| `WHATSAPP_BRIDGE_SOCKET_GROUP` | unset | With a Unix socket, chgrp it to this group so clients are admitted by membership |
| `WHATSAPP_LOG_MESSAGE_BODIES` | unset | Set to `1` to log message content to stdout; by default only metadata (timestamp, direction, chat, media type) is logged |
| `WHATSAPP_SEND_GAP_MEAN_SECONDS` | `30` | Mean gap the outbound rate limit holds between sends, drawn Exponential per message. `0` disables the limit |
| `WHATSAPP_NEW_CONTACT_GAP_MEAN_SECONDS` | `1800` | Mean gap between sends to *new contacts* (people never messaged from this account), drawn Exponential per contact, floor 60 s. `0` disables the separate new-contact queue |
| `WHATSAPP_SEND_MAX_QUEUE_DEPTH` | `100` | Submissions accepted before the queue is full and further ones are refused |
| `WHATSAPP_TRANSCRIBE` | unset | Set to `1` to transcribe incoming voice notes locally with whisper.cpp |
| `WHATSAPP_BRIDGE_TYPING` | on | Set to `off` to stop the bridge showing "typing…" in a chat while an agent works on a reply (see "Typing indicators" below) |
| `WHATSAPP_BRIDGE_TYPING_TTL_SECONDS` | `300` | How long a typing hold lasts if nothing renews or rescinds it (max 1800) |
| `WHATSAPP_WHISPER_MODEL` | `<store>/models/ggml-base.bin` | whisper.cpp model file; downloaded on first use if missing |
| `WHATSAPP_WHISPER_BIN` | `whisper-cli` | whisper.cpp binary name or path |

### Outbound rate limiting

Sends are **asynchronous by default**. `POST /api/send` puts the message on a
queue and answers `202` immediately with `{success, queued: true, id}`; a single
worker sends them one at a time, spacing each by an **exponential** gap (mean
`WHATSAPP_SEND_GAP_MEAN_SECONDS`, default 30 s) — the inter-arrival time of a
Poisson process, so the traffic has the shape of someone typing rather than of a
metronome. Most gaps land under the mean, the occasional one is much longer.

`GET /api/send/{id}` reports how a submission went: `state` is `queued`, `sent`
or `failed`, with the bridge's own reason on a failure. Finished sends are kept
for a bounded time (the newest 500, or seven days, whichever is smaller), so an
unknown id has aged out rather than failed.

Pass `block: true` to wait for the message to actually leave and get the send's
real outcome instead. The wait is the rate limit's, so it can run to minutes. A
blocking caller that gives up loses only the outcome — the message is already
queued and still goes out.

Once `WHATSAPP_SEND_MAX_QUEUE_DEPTH` submissions are outstanding, further ones
are refused with `503` rather than queued behind an hour of backlog.

#### New contacts are spaced much more widely

The spacing above keeps messages from bunching. It does nothing about the
signal WhatsApp's spam heuristics weight most heavily: an account **starting
conversations with a run of people it has never messaged**, typically with the
same text — which is exactly what happens when a note goes out to everyone in a
group. Messaging strangers is treated very differently from replying in
existing chats (see [this summary of WhatsApp's 2026 detection
signals](https://achiya-automation.com/en/blog/whatsapp-spam-detection-2026/)),
and it is what earns the reach-out time-lock or an unlinked device.

So a send to a **new contact** — a person (phone number or LID, never a group)
with whom the bridge has no chat at all — does not join the main queue directly.
It waits in a separate new-contact queue, which releases one contact at a time
into the main queue spaced by its own exponential gap (mean
`WHATSAPP_NEW_CONTACT_GAP_MEAN_SECONDS`, default 30 min, floor 1 min). Once on
the main queue it is spaced by the ordinary gate like everything else. Ten
messages to ten strangers therefore take about five hours to go out, not five
minutes; a message into an existing chat is never delayed by any of this.

Only the *first* message to a contact pays the wait. Further messages to the
same person submitted while it is held queue behind it in the new-contact queue
and leave with it, so a two-message opener still counts as one new contact;
once someone has been released (or, after a restart, once a chat with them
exists) they are an ordinary recipient. If WhatsApp's reach-out time-lock is
active, releases also wait for it to end rather than going out to fail.

The `202` for such a send says so — `new_contact: true`, the number of new
contacts `ahead` of it and a rough `estimated_wait_seconds` — and `GET
/api/send/{id}` carries `new_contact` too. A **blocking** send (`block: true`)
to a new contact is refused with `422` and nothing queued: it would hold the
request open for hours, every client would time out first, and a timeout reads
as the bridge having died. Resubmit it asynchronously if it really is wanted. `GET /api/status` reports
`send_queue: {pending, new_contacts_held}`. The MCP tools pass this on as a
`warning` telling the agent to let the user know the message will go out later.

The `send_messages` MCP tool submits a whole batch this way: one tool call, one
approval, N messages onto the same queue in the order given, each still spaced
by the rate limit. The batch is validated before anything is queued, and
submission stops at the first refusal rather than leaving a gap mid-conversation
— the messages already queued still go out, and the rest are reported back as
not submitted.

**The queue survives a restart or redeploy.** Every submission is written to
`sendqueue.db` in the store directory before the `202` is answered, and updated
once it finishes; on the bridge's cattle-container deploys the store directory
is on the persistent volume, so a redeploy mid-queue does not abandon what was
still waiting. On start the bridge reloads every submission still `queued`, in
the order they arrived, and puts each back where it was — through the
new-contact stage first if it is (still) a first contact, or straight onto the
main queue otherwise — so a batch of held new contacts resumes with its
spacing intact rather than all leaving the moment the bridge comes back.
Stopping the bridge while a caller is blocked on `block: true` answers them
with the send still `queued`, not a failure: the message has not gone
anywhere, and picks up again on the next start. If the queue's database itself
cannot be opened, the bridge logs it loudly and falls back to the old
memory-only behaviour rather than refusing to serve sends at all.

⚠️ **This changed the default.** Before, `POST /api/send` sent synchronously and
its `success` was the send's own. It now reports only that the message was
accepted; the send can still fail afterwards, and `GET /api/send/{id}` is how
you find out. Pass `block: true` for the old behaviour.

A send can carry an **`idempotency_key`**, which makes it happen at most once:
a second submission with the same key, while the first is still queued or
after it has gone out, queues nothing and returns `200` with `duplicate: true`
and the first submission's `id`. A send that failed does not use its key up,
so a retry goes through. Keys are remembered as long as the send's outcome is
(a week, or the newest 500 finished sends), across restarts. It exists for two
agents woken for the same conversation both deciding to send the same drafted
reply — key it on the draft, not the attempt.

A send can also carry a **`latest_message_id`**: the newest message in the
chat its author had read (`""` for a chat believed empty). If anything has
arrived since, the send is refused with `409` and `stale: true`, and nothing is
queued. The check is made on submission only; a queued send always goes out. The
bridge's own `/api/send` messages don't count as new, so a batch of replies to
one chat can share an id. Messages typed on the phone do count. Chats report
`last_message_id` for this. The MCP `send_message` / `send_messages` tools
require it, and `list_messages` returns it per chat as `latest_message_ids`.

This exists because WhatsApp unlinked a bridge's device mid-way through a burst
of rapid first-contact messages: to their heuristics, a linked device sending
back-to-back is a spammer.

The REST API is documented in [`docs/bridge-api.md`](docs/bridge-api.md). It
starts before the QR/pairing step, so `GET /api/status` is answerable
immediately; endpoints that need WhatsApp return `503` until the bridge is
connected and logged in. On first run, scan the printed QR code from the
process's stdout (e.g. via `journalctl` if run under systemd).

### `whatsapp-mcp-server` environment variables

| Variable | Default | Purpose |
| --- | --- | --- |
| `WHATSAPP_BRIDGE_URL` | `http://127.0.0.1:8080` | `unix:/path/to.sock` or `http://host:port` of the bridge |
| `MCP_TRANSPORT` | `stdio` | `stdio` (upstream default) or `streamable-http` |
| `MCP_HOST` | `127.0.0.1` | Bind host when `MCP_TRANSPORT=streamable-http` |
| `MCP_PORT` | `8000` | Bind port when `MCP_TRANSPORT=streamable-http` |

When running with `MCP_TRANSPORT=streamable-http`, the MCP endpoint is served at `/mcp` and a liveness probe is served at `GET /health`, returning `200 {"status": "ok", "paired": bool, "connected": bool}` whenever the bridge's `/api/status` answered at all, and `503 {"status": "error", "reason": "bridge unreachable: ..."}` only when it doesn't.

### Windows Compatibility

If you're running this project on Windows, be aware that `go-sqlite3` requires **CGO to be enabled** in order to compile and work properly. By default, **CGO is disabled on Windows**, so you need to explicitly enable it and have a C compiler installed.

#### Steps to get it working:

1. **Install a C compiler**  
   We recommend using [MSYS2](https://www.msys2.org/) to install a C compiler for Windows. After installing MSYS2, make sure to add the `ucrt64\bin` folder to your `PATH`.  
   → A step-by-step guide is available [here](https://code.visualstudio.com/docs/cpp/config-mingw).

2. **Enable CGO and run the app**

   ```bash
   cd whatsapp-bridge
   go env -w CGO_ENABLED=1
   go run .
   ```

Without this setup, you'll likely run into errors like:

> `Binary was compiled with 'CGO_ENABLED=0', go-sqlite3 requires cgo to work.`

## Architecture Overview

This is a monorepo: one WhatsApp service and the clients that share it.

1. **Go WhatsApp bridge** (`whatsapp-bridge/`): connects to WhatsApp's web API, handles pairing via QR code, mirrors message history into SQLite, transcribes voice notes, and exposes everything over a REST API (Unix socket or loopback TCP) with a durable server-sent event stream for push. It is the only process that touches the database or media files.

2. **`whatsapp-client`** (`whatsapp-client/`): the Python client library every Python client uses.

3. **Python MCP server** (`whatsapp-mcp-server/`): MCP tools for Claude, a thin client of the bridge.

4. **Hindsight forwarder** (`hindsight-forwarder/`): consumes the event stream and retains messages into Hindsight memory. No LLM involved.

The design notes are in [`docs/rest-interface-plan.md`](docs/rest-interface-plan.md).

### Data Storage

- All message history is stored in a SQLite database within the bridge's store directory (`whatsapp-bridge/store/` by default)
- The database maintains tables for chats, messages, webhook subscriptions and the event log

## Usage

Once connected, you can interact with your WhatsApp contacts through Claude, leveraging Claude's AI capabilities in your WhatsApp conversations.

### MCP Tools

Claude can access the following tools to interact with WhatsApp:

- **search_contacts**: Search for contacts by name or phone number
- **list_messages**: Retrieve messages with optional filters and context, plus `latest_message_ids` (each chat's newest message id) to pass to the send tools
- **list_chats**: List available chats with metadata, optionally filtered to only chats with unread messages via `unread_only`
- **list_unread_chats**: List chats that currently have unread incoming messages
- **get_chat**: Get information about a specific chat
- **get_direct_chat_by_contact**: Find a direct chat with a specific contact
- **get_contact_chats**: List all chats involving a specific contact
- **get_last_interaction**: Get the most recent message with a contact
- **get_message_context**: Retrieve context around a specific message
- **send_message**: Send a WhatsApp message to a specified phone number or group JID; requires the chat's `latest_message_id` and refuses the send if newer messages have arrived
- **send_messages**: Queue several messages in one call — same queue, same spacing, one approval; reports how many are new contacts and when the last is expected to leave
- **send_poll**: Send a WhatsApp poll (question, 2–12 options, single or multiple choice) through the same queue
- **get_poll_results**: Read a poll's current outcome: per-option tallies with voter names, and each voter's selection
- **list_polls**: List polls, newest first, each with its current tally
- **media_upload_link**: Get a one-time URL to upload a file to, so an agent on another machine can send it by `media_id`
- **send_file**: Send a file (image, video, raw audio, document) to a specified recipient, from a `media_path` on the server, a `media_id` from `media_upload_link`, or inline `content_base64`
- **send_audio_message**: Send an audio file as a WhatsApp voice message (requires the file to be an .ogg opus file or ffmpeg must be installed)
- **download_media**: Download media from a WhatsApp message into the bridge's store and get its path (on the bridge host)
- **media_link**: Get a short-lived signed URL for a message's media, so an agent on another machine can download the file and decide whether to open it
- **mark_chat_read**: Explicitly mark a chat as read, optionally sending real read receipts
- **create_group**: Create a group owned by the bot with the given participants; returns the group JID and an invite link for anyone who could not be added directly
- **start_typing**: Show "typing…" in a chat while a reply is being worked out (the bridge starts this by itself when a message wakes an agent; this extends it)
- **stop_typing**: Take "typing…" away again when the decision turns out to be not to reply
- **subscribe_chat**: Push new messages in a chat (or `"*"` for all chats) to a URL as they arrive, instead of polling
- **unsubscribe_chat**: Remove a chat subscription created by `subscribe_chat`
- **enable_subscription**: Re-enable a subscription that the bridge auto-disabled, or that expired
- **list_subscriptions**: List all subscriptions (bearer tokens are masked, only a 4-character hint is shown)
- **test_subscription**: Send a one-off test event to a subscription's URL to confirm it's wired correctly

### Replies

When a message is a reply (WhatsApp's swipe-to-reply, quoting an earlier
message), it carries `reply_to`: the quoted message's `id`, its `sender` /
`sender_name` (`"Me"` for the bridge's own account), and `content` /
`media_type` copied from the quote itself, so it is readable even when the
original isn't in the store. Pass the `id` to `get_message_context` for the
surrounding conversation. Webhook text shows it inline:
`[time] 4477…: (replying to Me [3EB0…]: "Bus at 2:30?") yes please`.

### Polls

`send_poll(recipient, question, options, selectable_count=1)` queues a poll
like any other send. Once it has gone out it is a message with `media_type:
"poll"` whose `content` is the question and whose `poll` field carries the
options and the current tally, so it shows up in `list_messages` and
`get_chat` like anything else. Votes are collected as they arrive — WhatsApp
sends each one to the chat, encrypted against the poll, and the bridge
decrypts it, replaces the voter's previous choice, and publishes a
`poll.vote` event (which fires chat subscriptions, so a Routine watching the
chat hears each vote). `get_poll_results(chat_jid, message_id)` returns the
outcome: one `{option, votes, voters}` per option plus every voter's current
selection. It is a snapshot, not a log: a voter can change or withdraw their
vote, so read it again when you need the latest state. Polls sent from the
phone, and polls other people send, are tracked the same way.

Two limits worth knowing. Votes can only be decrypted for polls the bridge
saw created (live, or in history sync, which carries the key); a vote on a
poll it never saw is logged and dropped. And a vote's timestamp is the
voter's clock, used only to keep an out-of-order older vote from overwriting
a newer one.

### Chat subscriptions (webhooks)

Instead of polling, you can have the bridge push new messages to a URL as they arrive.

- `subscribe_chat(chat_jid, url, bearer_token, kind, headers, include_from_me, debounce_seconds, ttl_seconds=0, max_per_hour=60)` creates a subscription. `chat_jid` can be a specific chat's JID or `"*"` for every chat. Each new message triggers a `POST` to `url` with `Authorization: Bearer <bearer_token>` and a JSON body `{"text": <summary + JSON>, "events": [...]}`.
- `kind="claude_routine"` (default) targets a Claude Code Routine's API fire endpoint; the bridge automatically adds the `anthropic-version`/`anthropic-beta` headers that endpoint needs. `kind="generic"` posts the same body to any other webhook receiver.
- `unsubscribe_chat(subscription_id)`, `enable_subscription(subscription_id)`, `list_subscriptions()`, and `test_subscription(subscription_id)` manage and verify subscriptions. Bearer tokens are never echoed back — only a `bearer_token_hint` (last 4 characters) is returned.

**Reliability, limits, and expiry**

- Each delivery is a single attempt with no immediate retry. After a failed attempt (any kind of failure — bad status code, timeout, connection error, etc.) the subscription backs off for 5 minutes, holding and batching any new messages that arrive in that window into the next attempt. Three consecutive failed attempts auto-disable the subscription (a successful delivery resets the failure count to 0); the record's `disabled_reason` explains why, and `consecutive_failures` tracks the current streak. Call `enable_subscription` to revive it — but check and fix the underlying cause first, or it will likely just fail again.
- `max_per_hour` (default 60) caps how many times a single subscription can fire in a rolling hour.
- `ttl_seconds` (0 = never expires, max 30 days) sets an expiry (`expires_at` in the record) after which the subscription stops firing on its own. For a bounded task — "tell me about replies in this chat for the next hour" — always set `ttl_seconds` so nothing keeps firing into a dead session forever.

**Worked example: wiring a chat to a Claude Code Routine**

1. Create a Routine with an API trigger and copy its fire URL (`https://api.anthropic.com/v1/claude_code/routines/trig_.../fire`) and bearer token.
2. Write the Routine's prompt so it explicitly opts in to acting on the payload, e.g. "When a `<routine-fire-payload>` block is present, read the new WhatsApp messages in it and act on them." A Routine whose prompt doesn't mention the fire payload will simply ignore it.
3. Call `subscribe_chat(chat_jid="1234567890@s.whatsapp.net", url="https://api.anthropic.com/v1/claude_code/routines/trig_abc123/fire", bearer_token="<routine token>", debounce_seconds=60, ttl_seconds=3600)`.
4. Every new message in that chat now starts a new Routine run. `debounce_seconds` is recommended for busy chats since each `POST` starts a fresh run — without it, a burst of messages triggers a burst of runs. The debounce is trailing and per chat: a chat's messages are delivered together once it has been quiet for `debounce_seconds`, with each new message restarting the wait, but never more than 5 minutes after the batch's first message (`WHATSAPP_WEBHOOK_DEBOUNCE_MAX_WAIT_SECONDS`), so someone typing steadily still gets an answer. `ttl_seconds=3600` here means the subscription stops itself after an hour.
5. Use `test_subscription(subscription_id)` to confirm the fire URL accepts requests before relying on it live.

### Disappearing messages

Sends follow each chat's disappearing-messages timer, so the bot's messages
vanish on the same schedule as everyone else's rather than showing WhatsApp's
"conflict with the disappearing messages timer" mark. The bridge learns a
chat's timer from the setting-change message, the timer every incoming message
carries, group info, and history sync. A group is looked up the first time the
bridge sends there; a DM the bridge has never received a message in is assumed
to have the timer off until the other person writes. Messages are still kept
in the bridge's own store after they disappear from phones.

### Typing indicators

An agent answering a message takes time to do it: the session has to start,
read the thread, work out a reply and get it past whatever approval the
deployment puts in front of sending. From the other end that is silence, so
the bridge shows "typing…" in the chat for the duration.

It starts by itself, without anyone asking: when an incoming message matches
a `claude_routine` subscription — a subscription whose whole purpose is that
an agent answers that chat — the bridge sends the composing chatstate as soon
as the message has been delivered to that webhook, and repeats it every few
seconds (WhatsApp drops the indicator within seconds of the last one). That is
after the `debounce_seconds` window, while the guest may still be typing
themselves, but before the woken session exists, which can take a while to
spin up. A delivery that fails wakes nobody and starts nothing. A `generic`
subscription makes no promise that anyone is replying, so it gets no
indicator, and `WHATSAPP_BRIDGE_TYPING=off` turns the feature off entirely.

Every hold ends, three ways:

- **A message goes out to that chat.** The send path clears the hold, so the
  refresher cannot put "typing…" back up seconds after the reply lands.
- **Somebody rescinds it** — `stop_typing(chat_jid)`, or
  `POST /api/typing {"state": "paused"}`. This is what a session should do the
  moment it settles that nothing is being sent: a reply escalated for
  approval, a chat that is never replied to, nothing to say. An indicator
  left running is a promise of a reply that is not coming.
- **Its deadline passes** (`WHATSAPP_BRIDGE_TYPING_TTL_SECONDS`, 5 minutes by
  default). The agent may be an ephemeral session that dies mid-thought, so
  no hold outlives its TTL; the paused chatstate goes out when it lapses,
  rather than being left to WhatsApp's own few-second timeout.

`start_typing(chat_jid, duration_seconds)` starts or extends a hold by hand —
for a long piece of work, or for a chat being answered without a wake. Holds
do not stack: a second start extends the first, and can only ever push its
deadline further out.

WhatsApp only shows chat presence from a client it believes is online, so the
bridge marks the account available for as long as anything is typing and goes
back to unavailable once nothing is. That also makes delivery receipts active
while it is online (whatsmeow's behaviour for an available client). Read state
is unaffected: blue ticks still only move through `mark_chat_read`.

### Read/Unread Tracking

Chats carry an `unread_count` and `last_read_at`. Reading messages (`list_messages`, `get_chat`, etc.) never changes this state — the only way to mark a chat read is the explicit `mark_chat_read` tool, which has two modes: by default (`send_receipt=False`) it silently clears the unread count and syncs that state to your other WhatsApp devices without notifying the sender; with `send_receipt=True` it sends real WhatsApp read receipts (blue ticks) that the sender will see. On upgrade, or on first pairing a device, all pre-existing messages are treated as already read, so only new incoming messages from that point on will ever show up as unread.

### Media Handling Features

The MCP server supports both sending and receiving various media types:

#### Media Sending

You can send various media types to your WhatsApp contacts:

- **Images, Videos, Documents**: Use the `send_file` tool to share any supported media type.
- **Voice Messages**: Use the `send_audio_message` tool to send audio files as playable WhatsApp voice messages.
  - For optimal compatibility, audio files should be in `.ogg` Opus format.
  - With FFmpeg installed, the system will automatically convert other audio formats (MP3, WAV, etc.) to the required format.
  - Without FFmpeg, you can still send raw audio files using the `send_file` tool, but they won't appear as playable voice messages.

An agent that runs elsewhere (a cloud session, say) shares no filesystem with the server, so it can't use `media_path`. It uploads the file first:

1. `media_upload_link(filename, mime_type)` returns `{upload_url, media_id, expires_at, max_bytes}`;
2. `curl -fsS -T photo.jpg "$upload_url"`;
3. `send_file(recipient, media_id=...)`, or `send_audio_message`.

The URL is `<MEDIA_PUBLIC_URL>/media/upload/<token>`, with the token as its only credential: random, good for one successful upload to this one bridge, and valid for 15 minutes by default (1 h at most). Uploads are capped at 100 MB, must be an accepted type (images, audio, video, PDF, Office, zip, plain text) whose content matches it, and are deleted if not sent by `expires_at`. Outstanding uploads don't survive a bridge restart; a send already queued does. For an agent with no HTTP access at all, `content_base64` with `filename` takes a file of up to 1 MiB inline.

A `media_path` the bridge can't send is refused when the send is submitted, not when it reaches the front of the queue.

#### Media Downloading

By default, just the metadata of the media is stored in the local database. The message will indicate that media was sent. To access this media you need to use the download_media tool which takes the `message_id` and `chat_jid` (which are shown when printing messages containing the meda), this downloads the media and then returns the file path which can be then opened or passed to another tool.

An agent that runs elsewhere (a cloud session, say) can't open that path. `media_link` instead returns a URL of the form `<MEDIA_PUBLIC_URL>/media/<token>`, valid for 15 minutes by default (24 h at most), which serves the file over HTTP. The token is an HMAC over the chat, message and expiry, so it is the only credential the route checks: set `MEDIA_PUBLIC_URL` to a base URL the agent can reach, and have the ingress pass `/media/*` (which covers uploads too) through without the MCP auth layer. `MEDIA_LINK_SECRET` fixes the signing key; without it a random key is drawn at startup, so a restart invalidates outstanding links.

## Technical Details

1. Claude sends requests to the Python MCP server
2. The MCP server queries the Go bridge for WhatsApp data or directly to the SQLite database
3. The Go accesses the WhatsApp API and keeps the SQLite database up to date
4. Data flows back through the chain to Claude
5. When sending messages, the request flows from Claude through the MCP server to the Go bridge and to WhatsApp

## Troubleshooting

- If you encounter permission issues when running uv, you may need to add it to your PATH or use the full path to the executable.
- Make sure both the Go application and the Python server are running for the integration to work properly.

### Authentication Issues

- **QR Code Not Displaying**: If the QR code doesn't appear, try restarting the authentication script. If issues persist, check if your terminal supports displaying QR codes.
- **WhatsApp Already Logged In**: If your session is already active, the Go bridge will automatically reconnect without showing a QR code.
- **Device Limit Reached**: WhatsApp limits the number of linked devices. If you reach this limit, you'll need to remove an existing device from WhatsApp on your phone (Settings > Linked Devices).
- **No Messages Loading**: After initial authentication, it can take several minutes for your message history to load, especially if you have many chats.
- **WhatsApp Out of Sync**: If your WhatsApp messages get out of sync with the bridge, delete both database files (`whatsapp-bridge/store/messages.db` and `whatsapp-bridge/store/whatsapp.db`) and restart the bridge to re-authenticate.

For additional Claude Desktop integration troubleshooting, see the [MCP documentation](https://modelcontextprotocol.io/quickstart/server#claude-for-desktop-integration-issues). The documentation includes helpful tips for checking logs and resolving common issues.
