# AMuseD core design

AMuseD makes one Linux host available to Muse as one paired gadget. A Python daemon owns the connection. Local programs can use it to call Muse and can optionally expose typed commands for Muse to call on the host.

Relative links in this document resolve from the root of the daemon checkout or extracted source archive.

## Design decisions

- **One pairing per host.** Core owns the gadget identity, device credentials, token rotation, and registered Muse control session. Providers can start and stop independently.
- **Python core, Rust SDK.** The local protocol works across processes and languages. Clients can call Muse without publishing provider commands.
- **A built-in host shell.** `system.run` executes noninteractively as the operator’s configured normal login account, with that account’s existing host access.
- **Live command discovery.** Core asks each running provider which commands it currently serves. A provider can change that set while running.
- **Arbitrary file transfer is a core capability.** Each upload or download uses a dedicated, unidirectional pipe. Core passes one pipe end to the local client or provider. The control connection carries the transfer metadata and result.
- **Remote pairing through a trusted laptop.** The laptop may temporarily hold the target’s SDK token and issued device credentials in isolated state while it runs stock BLE pairing.

## Service layout and authority

| Component | Responsibilities |
| --- | --- |
| `amused.service` | Boot-time systemd service under a dedicated `amused` UID. Owns private gadget state, the upstream SDK lifecycle, local client connections, authorization, and command routing. Serves local status even while unpaired or offline. |
| Shell runner | Ships with core. Systemd activates it under the configured login UID through a socket accessible to the broker. Accepts only `system.run`. Uses an explicit environment and defaults the working directory to the account’s home. Returns stdout, stderr, exit status, timeout, and truncation information. |
| `amused` CLI | Ships with the daemon package. Provides pairing, status, a JSON-RPC client for testing, and named terminal commands for the public Gadget SDK operations. Pairing requires administrative access to the target. |
| Rust SDK | A `Client` calls brokered Muse operations. A program that implements `Provider` can also describe and handle commands over the same connection. Each provider chooses its own process lifetime and supervisor. |

The separate shell runner preserves the chosen login account’s authority and keeps ordinary shell children outside the credential-owning process. The stock executor changes UID only when its process runs as root. A login account with an existing route to root retains that access. [SDK shell executor][executor]

Host configuration maps Unix principals to allowed command namespaces and outbound Muse operations. The broker checks socket peer credentials on connect and checks grants on dispatch. A command name identifies a route. Processes under the same UID share that UID’s grants. Separate service accounts can hold independent grants. Core reserves `system.run` and explicitly checks command membership before calling any executor. [Linux Unix socket credentials][unix] · [SDK executor dispatch][executor]

`/etc/amused/operator` names the single trusted login account. Core resolves it to a UID on startup, grants it an ACL on the control socket, and advertises the operator operations to that peer. This grant includes main chat, side chats, permitted VM endpoints, media and local provider testing. Ordinary status access continues through the socket's existing owner and group. Changing or removing the operator setting takes effect on daemon restart and closes existing client connections. `AMUSED_OPERATOR_USER` provides the same setting for a development host.

Core reads provider namespace grants from `/etc/amused/providers.json`. Each account may publish commands under its configured first-segment names. A provider account can call `status.get`. Additional operator rights still come from the operator configuration. SIGHUP reloads namespace grants and withdraws routes that lost authorization. [Provider configuration](README.md#publish-provider-commands)

Grant reads are serialized. If another SIGHUP arrives during a read, core applies any removals from that read and waits for the latest read to finish before granting additional access. Account lookups run in a separate process with a ten-second deadline. On timeout, core disables the affected grants. On shutdown, core stops and reaps the resolver before releasing the service lock.

The upstream invocation handler receives a command name, arguments, and timeout. The SDK retains the upstream invocation ID and supplies no authenticated originating chat. Every Muse context permitted to invoke this gadget gets the same shell authority at the host. A side-chat ID selects a conversation for sends and subscriptions. [SDK invocation handler][invoke] · [Chat operations][chat]

## Local protocol and Rust SDK

### Provider connection

AMuseD uses **JSON-RPC 2.0 over a private Unix stream socket**. Every provider operation goes through `amused`. One accepted connection gives core the provider’s kernel-reported UID via `SO_PEERCRED`, a route for callbacks, and a disconnect boundary. Both peers can issue requests on that connection. JSON carries the command descriptions that Muse already expects. [JSON-RPC 2.0][jsonrpc] · [Unix sockets][unix] · [SDK command descriptions][hooks]

### Wire contract

The local protocol uses bounded, length-prefixed control frames on one persistent connection per client or provider. A successful transfer-open reply also carries one pipe FD as Unix socket ancillary data.

| Direction | Operation | Contract |
| --- | --- | --- |
| Client → core | `hello` | Send integer `version: 1` and `role` set to `client` or `provider`. The reply gives the accepted version, role and `grants.operations`. For providers, `grants.namespaces` lists their command namespaces at handshake. An absent or empty namespace list grants no publication rights at handshake. Core checks the current grants on dispatch. An unsupported version returns JSON-RPC error `-32002`. |
| Core → provider | `provider.describe` | Return a `commands` object keyed by command name. Each entry has a description and may include `required` and `optional` parameter maps and `timeout_ms`. An empty `commands` object is valid. |
| Provider → core | `provider.commands_changed` | Send a notification to withdraw the previous description. Core requests a fresh one from the same connection. |
| Core → provider | `provider.invoke` | The request params contain three required fields. `command` names the command, `args` is its JSON object of arguments, and `timeout_ms` is the remaining positive local time budget in milliseconds at dispatch. Return a bounded result or error. |
| Client or provider → core | `chat.*`, `transfer.*`, `vm.*` and `call.*` | Use the host pairing for granted chat, media and VM operations. A send returns the upstream acknowledgement with its correlation fields. A subscription signals readiness, yields SDK events, and reports interruption. Clients correlate turns from those events. [Chat turns](#chat-turns) |
| Client or provider ↔ core | File transfer | Open an authorized upload or download. Correlate the pipe FD, completion, and cancellation with a transfer ID scoped to the control connection. |

Each peer issues requests with strictly increasing string IDs on its connection. Clients and providers use `pN` and core uses `cN`, where `N` is a positive decimal u64 without leading zeroes. Replies echo the request ID. Notifications omit it. The CLI and Rust SDK send `hello` as `p1`. This exchange shows a status-only client.

```jsonl
{"jsonrpc":"2.0","id":"p1","method":"hello","params":{"version":1,"role":"client"}}
{"jsonrpc":"2.0","id":"p1","result":{"version":1,"role":"client","grants":{"operations":["status.get"]}}}
```

`amused rpc call status.get --params '{}'` negotiates `hello` and prints the response to the status request. `amused rpc stream` exchanges one JSON-RPC object per line on stdin and stdout. Supply increasing peer request IDs starting at `p2`. With `--role provider`, an authorized caller can answer `cN` callbacks and make nested `pN` requests. Map transfer requests to files by ID with `--input pN=FILE` or `--output pN=FILE`. Diagnostics go to stderr. Each new broker operation ships with a terminal binding. `amused sdk list --json` lists named operations, grants, backend requirements and acceptance checks. [Operator CLI](README.md#operator-cli)

Each peer keeps reading while handlers run. Core can route a nested file or chat request while a provider is handling an invocation. Only the incoming Muse command occupies an SDK invocation slot. The Rust SDK handles framing, correlation, disconnects, and subscription termination. Deadlines and bounded queues limit resource use. A slow subscriber gets an explicit interruption so its consumer can decide how to recover.

Core starts its invocation clock when the SDK calls its handler and subtracts time spent in local dispatch. The SDK can wait for a free slot before passing core the original timeout, so core cannot calculate the VM's remaining time. Core also reserves space for JSON escaping, the SDK result envelope, and the length prefix within the 256 KiB control-message limit. [SDK invocation handler][invoke] · [SDK control-message budget][control-budget]

A provider may call Muse during an invocation. It must return before waiting for a Muse turn that could require another host command. The SDK allows four concurrent invocations across reconnects. Four handlers waiting for a fifth call can exhaust them even with working duplex IPC. A provider needing a long-running operation can return its own operation ID and expose a status command. [SDK concurrency and disconnect behavior][concurrency]

### Chat turns

Core forwards SDK chat events unchanged. Each client correlates its own turn. The CLI uses the SDK's `MuseTurn` and the Rust SDK uses its own follower. Every operation names its destination: `session_id` for a side chat or `main: true` for the main chat. Use a UUID for a new side chat. In a live check Muse rejected another ID with HTTP 400.

A turn starts with one send. The acknowledgement carries the user message ID and the acknowledged `session_id`. Its `is_thread` is true for a side chat and false for the main chat. A client reports the acknowledgement before any reply update and keeps it if the turn later fails. It never sends the prompt again.

**Subscription order.** For the main chat and an existing side chat, the client waits for subscription readiness before it sends. Events that arrive before the acknowledgement wait in the subscription buffer. A new side chat does not exist until the first send creates it, and Muse answers 404 to an earlier subscription. The client therefore subscribes after the acknowledgement, and events in that gap are lost. When a subscription opens, Muse replays state snapshots, such as the chat's latest agent and task status, but no text and no message rows.

**Attribution.** Live text fragments name no user message. Their `reply_to_message_id` is empty and their `parent_message_id` names the assistant message itself. On a side chat the turn created, every reply belongs to the turn. On a shared chat, a reply belongs to the turn when its parent chain reaches the acknowledged user message. It also belongs when its first event follows the turn's own `message.user` row and precedes another user's row. That second rule is an inference, so updates mark it `bound: false`. A message first seen before that row stays out, unless a later done event or saved row links it to the turn. If a later message or status names another parent for an attributed message, the client retracts that message and every message attributed through it. The turn then ends with an attribution conflict.

**Updates.** Each update is a snapshot of one assistant message.

| Field | Meaning |
| --- | --- |
| `message_id` | Muse's assistant message ID. |
| `rev` | Starts at 1 and increases by one with each change to the message. |
| `text` | Full current text, without control characters other than tab and newline. |
| `state` | `streaming`; `done` when the live stream ended and a saved row can still replace the text; `final` when a display-ready saved row replaced it; `withheld` when the message began in the first-send gap, so its text stays empty until a done event or a display-ready row carries its full text; `retracted` when its attribution was contradicted and the consumer must remove it. |
| `bound` | True on a side chat the turn created, or when a parent link proves the attribution. |

`delta.message_done` and a display-ready `message.assistant` row carry full text. Either one replaces the streamed text under the same message ID.

**Terminal results.** Exactly one result ends each turn.

| Result | Condition |
| --- | --- |
| Completed | At least one attributed message has text, every attributed message is done, and Muse is not busy. Muse also reported the task finished, or three seconds passed without activity and no event is pending. The Rust follower accepts a finished task early only after saved rows. After an ordered close, only a finished task completes the turn. |
| Interrupted | The subscription ended first through overflow, a catalog reconnect, an upstream error or a closed connection. Partial text stays available. |
| Timeout | The caller's deadline expired. On a side chat the turn created, the result says the reply may have finished in the first-send gap. |
| Incomplete | The turn ended while a message was still `withheld`, with or without text. |
| Failed | An attribution conflict, or a turn limit. The Rust follower allows 32 messages, 64 KiB of text per message, 512-byte identifiers and, on a new side chat, 256 running tasks. The CLI applies MuseTurn's limits, which count identifier characters and allow 256 distinct identifiers on a new side chat, and reports a limit as `invalid_ack`. |

`amused sdk chat send --stream` implies `--wait`. It prints the acknowledgement, the updates and the result as NDJSON. The first line for a message carries `text`. A later line carries `append` when the new text extends the last one, including an empty `append` for a state change, and `text` when it is replaced. A failure before the acknowledgement prints no acknowledgement line. `--wait` reports the same results without the updates. The Rust SDK publishes the updates through `ChatTurn::updates`. A CLI whose stdout reader stalls ends the turn as `terminated` with reason `slow_consumer`, or as `unavailable` once the broker closes the stalled connection after ten seconds. [Broker and CLI chat operations](src/amused/chat.py) · [Rust turn follower](https://github.com/olafgrette/amused-sdk-rs/blob/main/src/turn.rs)

### File transfer over pipes

Every provider command that consumes a VM file declares the same `source` argument in its command description. For example, the agent can pass `{"source": {"vm_path": "artwork/cover.png"}}` to display the image, save it to a project, or attach it to a message. The path is relative to the VM file root. The provider asks core to open an authorized download and reads the bytes from its pipe. Each provider defines any destination arguments its action needs, such as a project path or a channel ID. A display command can use its current display without a destination argument.

An authorized local client, including a provider, can move a file of any content type. It opens its own local source or destination under its Unix credentials. Core checks the grant for the requested operation before creating the pipe. VM file access depends on server support. Generated files must be exported under the device-readable VM root. [Host limits](#appendix-b-host-limits) · [SDK streaming and VM files][files]

| Direction | FD passed to client | FD retained by core |
| --- | --- | --- |
| Upload to Muse | Write end. The client copies source bytes into the pipe. | Read end. Core drains the pipe and feeds the authorized upload. |
| Download from Muse | Read end. The client drains the pipe into its destination. | Write end. Core copies downloaded bytes into the pipe. |

Core sends the client end with `SCM_RIGHTS` and closes its local copy of that end after handoff. Both peers keep their descriptors close-on-exec so a child process cannot accidentally hold a transfer open. The control transport associates each received FD with the correct open reply, including when two requests complete concurrently. It closes unclaimed descriptors on malformed replies or disconnect. The Rust SDK exposes an async writer for uploads and an async reader for downloads. Both sides move raw bytes in bounded blocks. When a pipe fills, only its transfer task waits. The control reader continues to process commands and cancellation. [Transfer wire format](#appendix-d-v1-transfer-wire-format) · [Unix FD passing][unix] · [Pipe capacity and EOF][pipe]

**Completion.** For an upload, the client closes its writer and confirms successful source completion on the control connection. Core drains the pipe concurrently. It reports success only after EOF, source confirmation, any declared byte-count check, and acceptance by the destination. For a download, core closes its writer when the upstream read ends and reports whether it succeeded. The client completes the operation after draining to EOF, checking that result and any declared length, and successfully finishing its local write. A producer crash can close a pipe exactly like a successful writer.

**Interruption.** Cancellation, deadline expiry, or loss of the owning control connection closes the local transfer ends and releases their resources. Each side bounds active transfers and enforces the operation’s byte limit as it streams. If the destination may already have committed an upload and its acknowledgement is lost, report `outcome_unknown` and leave any retry to the caller.

## Command discovery and invocation

Core starts with `system.run` and can register before any optional provider starts. It tracks what is locally callable and what Muse acknowledged for the current session. These can differ during a restart.

1. On an authorized provider connection, request the full description. Validate namespace ownership, schema, duplicate names, and the complete encoded registration against the SDK’s 256 KiB limit. An invalid description leaves that provider unavailable until it supplies a valid one. Report the reason and keep unrelated routes available. Discard replies from superseded connections. [SDK registration limit][registration]
2. On disconnect, withdrawal, or grant removal, stop accepting affected commands immediately. Batch catalog changes over a bounded interval. Compare the actual command descriptions before reconnecting to Muse. An identical restart within that interval can resume service without interrupting chat subscriptions. Frequent short upstream sessions incur SDK reconnect backoff. [SDK reconnect loop][reconnect]
3. Admit an invocation only when the command is in the acknowledged catalog, its live provider implements a compatible contract, and its grant still applies. At admission, bind the call to one connection. A late result belongs only to that connection and request.
4. A command name has stable meaning. Give incompatible behavior a new name. The SDK callback omits the originating chat and invocation ID. AMuseD checks the active session's acknowledged definition when it admits a call and again before writing to the provider. A callback still queued in the SDK can first arrive after a compatible replacement connects. [Session construction][session] · [SDK invocation handler][invoke]

If core knows dispatch never started, it can report `unavailable`. Once a request may have reached its provider, a disconnect or timeout can mean `outcome_unknown`. The provider may already have changed the host. Core never automatically replays that invocation onto another connection. Closing a socket does not establish cancellation.

The first valid claimant owns a command until withdrawal, disconnect, or revocation. Core sends `provider.description_rejected` with a reason when it rejects a description. That peer can keep using its other grants and signal `provider.commands_changed` to try again. The broker rechecks route ownership, the registered schema, and the deadline under the socket writer lock before sending an invocation.

`amused status` lists local command names and names acknowledged by the current session. Its `catalog.synchronized` flag compares the full definitions, including changed arguments under an existing name. Publication batches changes for one second and waits until the session has been registered for the SDK's 30-second healthy-session interval before reconnecting. An equivalent final description keeps the session open. Discovery and withdrawal continue during this wait. [SDK reconnect loop][reconnect]

An explicit rejection of `link.register` applies to the entire catalog. Core retries with `system.run` and the unchanged provider definitions from the last accepted catalog. If Muse also rejects that set, core falls back to the shell alone. Status lists the withheld definitions under `catalog.rejected.commands`. Changing a withheld definition makes it eligible for publication again. Authentication and transport failures keep their SDK recovery behavior.

## Pairing and recovery

`amused pair` runs once with access to the local BLE adapter and the target’s state. A single commissioning attempt owns the state transition. Ordinary service startup uses the saved pairing and reconnects over the internet.

New pairings use a `gadget-` node ID. Existing credentials keep their stored node ID, including a `homelink-` ID. Credentials that predate stored node IDs require pairing again. The SDK assigns a separate `pairing_id` to each new pairing. Token rotation preserves it, including when the SDK derives the first owner ID from an older record. AMuseD compares the saved record under the SDK owner lock on each write retry and on revocation. It retains rotated credentials until the file and its directory entry are durable or another pairing supersedes them. [SDK token rotation][rotation]

For a headless target, use `amused pair --remote <ssh-host>`. SSH authenticates the target for this operation. The phone is near the laptop.

1. If the target lacks an SDK token, the laptop prompts with input hidden and sends the token over SSH with the reservation request. The target provisions it only if still absent. The target reserves a fresh attempt and supplies its gadget identity, expected node ID, and SDK token. Refuse to replace an existing pairing during ordinary commissioning.
2. The CLI invokes stock SDK pairing in a private temporary state directory on the laptop. It uses the target’s settings even if the laptop is itself a gadget. Only the pairing operation runs against that temporary state.
3. The CLI returns the issued pairing record over SSH. The target verifies the pending attempt and node ID, commits the record atomically, and records enough state to answer a repeated status query after a crash. Only the target serves or refreshes this pairing.
4. The CLI clears temporary credentials after confirmed import. It reports **pairing committed** separately from **registered with Muse**. A cloud outage can delay registration after a successful import.

The target writes the attempt ID into the SDK pairing record under the same directory lock used for local pairing and token rotation. It syncs that publication before recording the commit in `commissioning.json`. If the importer exits between those writes, the daemon finishes the receipt before using the credentials. Attempt-status queries can read a closed receipt while the daemon holds the pairing lock. The receipt records the attempt and node identity and contains no device tokens.

The upstream headless procedure establishes that pairing can move between hosts. The attempt ID and recoverable import are AMuseD protocol requirements. [Upstream headless pairing][headless] · [SDK pairing implementation][pair]

| Failure | Required behavior |
| --- | --- |
| SSH drops before the CLI sees the commit acknowledgement | Query the target by attempt ID. If committed, return its status. If still pending and the staging record is available, resume that import. Never overwrite a committed record from the laptop. It may already contain rotated tokens. [Token rotation][rotation] |
| Phone pairing succeeds, then the laptop loses the record before import | Confirm target status first. If it never committed and the record is gone, report an orphaned cloud pairing. The operator can remove the gadget in Muse before commissioning again. Deleting laptop state only deletes a local copy. [Upstream cleanup semantics][cleanup] |

## Acceptance evidence

Build identifiers in the table are SHA-256 prefixes.

| Check | Observed result |
| --- | --- |
| Paired shell host | After a daemon restart, the same gadget identity registered. A phone chat ran `id -u` through `system.run` and returned the configured login UID with exit status zero. |
| Operator CLI and VM export, 2026-11-27 (wheel `27d5552f41c9`) | Muse read a random value from a local file and the CLI received it in the correlated reply. Separate VM checks round-tripped a 123-byte PNG byte for byte and downloaded a generated 1,574,949-byte PNG whose digest matched the one Muse reported. [Shell check](tests/acceptance/p3_turn.py) |
| Live provider and chat, 2026-11-27 | With wheel `40da3547ea01`, Muse called a Rust provider exactly once and returned its challenge and receipt. After withdrawal and grant removal, the same gadget registered with only `system.run`. In a separate check, two runs of Rust binary `18a8c296ade9` created and then reused a side chat. Each received its own acknowledgement and expected reply. [Provider check](tests/acceptance/p4_provider.py) |
| Live files and media, 2026-11-28 (Rust binary `6eb428c06d96`) | A Rust client uploaded and downloaded an empty file and a 2 MiB binary. Both downloads matched the input. Muse acknowledged a PNG and question in one side-chat message and identified the requested color. |
| Live chat event shapes, 2026-11-30 | The installed daemon's broker chat code matched commit `cac22de`. A new side chat, a reused side chat and the main chat each produced `delta.message_start`, `delta.text_append` fragments and `delta.message_done` with the full transcript. A per-message `seq` numbered them from 1 at the start. Fragments carried an empty `reply_to_message_id`. No saved `message.assistant` row arrived in captures that ended 28 to 65 seconds after `delta.message_done`. Each new subscription replayed state snapshots, including the chat's latest agent and task status, but no text. The main-chat acknowledgement carried `is_thread: false` and the main chat's session ID. On the new side chat the subscription opened 0.35 seconds after the acknowledgement, and the first fragment arrived 11 seconds later. |
| Live streamed turns, 2026-11-30 (Rust binaries `f36eb1a7ec00` on the main chat and `5fad00444cae` on the side chat; they differ only in debug line data) | The installed daemon served this change's CLI and Rust example; both changed only client code. `amused sdk chat send --stream` and `p5_chat stream` each ran once on a new side chat and once on the main chat. Every run printed the acknowledgement, growing `update` lines for one assistant message, a `done` update, and the reply. Main-chat updates stayed `bound: false`, because live fragments and `delta.message_done` name no user message. The CLI finished when Muse reported the task complete. The Rust follower finished three seconds later, because no saved row arrived. |
| Isolated SSH commissioning, 2026-11-28 | With a private OpenSSH server, simulated phone and token service, and the upstream pairing-record writer, recovery found the original commit after a lost acknowledgement and preserved the rotated token file byte for byte. A missing laptop record before import produced an orphan warning and allowed explicit release. Both cases passed on Python 3.12 and 3.14. [Commissioning acceptance test](tests/acceptance/p7_remote.py) |

The offline Python/Rust suite covers provider publication, invocation with nested RPC, reversed FD replies, malformed handoffs and descriptor cleanup. Chat tests interleave replies before acknowledgement, exercise all four invocation slots with nested sends, and cover first-turn loss, overflow and interruption on catalog reconnect. Streamed-turn tests run each case through both the CLI and the Rust example: a fragment shown while the producer waits, a differing saved row, other senders on the main chat, a contradicted reply, interruption and overflow around the acknowledgement, and the first-send gap. File tests cover cancellation under backpressure, partial transfers, lost upload and message acknowledgements, and downloading a VM file inside a provider invocation. [Publication tests](tests/interop/test_p4_provider.py) · [Wire tests](tests/interop/test_provider.py) · [Chat tests](tests/interop/test_p5_chat.py) · [File and media tests](tests/interop/test_p6_files.py)

## Appendix A. Transport rationale

The private Unix socket binds callbacks, kernel-reported credentials and disconnect to one connection. A provider can make a nested request while an invocation is pending without exposing its own listening endpoint. Both peers can return replies in completion order. [Unix sockets][unix]

Bounded chunks in JSON-RPC would require a binary encoding and scheduling file data around control messages. A dedicated pipe gives each transfer its own kernel buffer and lets cancellation and command traffic continue when a reader stalls. [Pipe capacity and EOF][pipe]

## Appendix B. Host limits

| Resource | Broker limit |
| --- | --- |
| Local control frame | 1 MiB of UTF-8 JSON. A partial frame has a ten-second deadline. |
| Active transfers | Four per connection, sixteen across the daemon. |
| Transfer time | Five minutes. After upload EOF, core waits up to ten seconds for `transfer.source_done`. |
| Process-wide budget for buffered uploads | 8 MiB, charged at the operation's limit on admission. |
| VM file | 256 MiB per upload or download. |
| Inline image or voice note | 2 MiB per upload. |
| TTS output | 64 MiB per download. |
| VM HTTP, stream and realtime call pipes | Up to 1 MiB per upload and 256 MiB per download. Individual operations can impose lower limits. |

The CLI stages a download beside its destination and publishes without replacing an existing file. The directory must support hard links. [Broker transfer limits](src/amused/transfers.py)

## Appendix C. Using the Rust SDK

`Connection::connect_provider` negotiates the provider role. Core calls `Provider::describe` for the complete catalog and `Provider::invoke` with the command, arguments, remaining timeout and a client for nested requests. Return a JSON object. Core wraps it in the upstream success payload. Inspect `client.status_get()` for locally available and acknowledged commands. Two sessions under one UID share grants. The first valid claimant owns a name, so a callback to that name selects its owner even when a different desktop session is active.

**Chat turns.** `client.start_chat_turn` takes a `MediaDestination`, and `client.send_chat_turn` remains the side-chat form. For a side chat it looks up the thread. For the main chat and an existing thread, it waits for subscription readiness before sending and buffers early events until the acknowledgement identifies the user message. For a new thread, the first send creates the thread before the client can subscribe. Muse can complete the first reply in that gap. The returned `ChatTurn` exposes the send acknowledgement at once and never resends on a missing reply. `ChatTurn::updates` returns a latest-value view of the attributed messages and, at the end, the terminal result. The follower never waits for that reader. A slow reader sees fewer intermediate views, and the last view always holds the result. `ChatTurn::wait` returns only the final text. A catalog reconnect or an overflow can interrupt a subscribed turn. `client.send_chat_text_to` and `client.subscribe_chat_to` are the destination-explicit forms of the single operations. On the wire, `chat.subscribe` returns a connection-scoped subscription ID. `chat.ready`, `chat.event` and `chat.terminated` carry that ID. Only the subscribed connection receives those events. Dropping the Rust subscription starts cleanup. [Broker chat operations](src/amused/chat.py)

**Message and job IDs.** A socket request ID matches a local reply. Muse message IDs correlate a chat turn. A provider doing work that must survive reconnects can accept a caller-chosen job key and expose a lookup command. It can then release the invocation slot while the job runs. An unsolicited completion message needs an explicitly selected, granted chat destination. A callback carries no authenticated originating chat or user. [SDK invocation handler][invoke]

**VM files.** Describe `source` as an `object` and show the expected `vm_path` in its parameter description. The handler validates the nested field. Use `client.download_to_path` to stage and publish a new file after a confirmed download, or `client.upload_from` to write a VM file. Publishing to a further destination requires its own receipt. [SDK parameter format][param-types] · [SDK VM file operations][files]

**Images.** With image parameters, `client.upload_from` sends up to 2 MiB inline with the prompt. For larger images through 256 MiB the Rust SDK needs the additional `vm.upload` and `chat.send_text` grants. It uploads to `amused/<session-id or main>/<uuid>.<ext>`. After a matching upload receipt it sends the VM path and original prompt in one text message to the same chat. The caller receives the chat acknowledgement and the confirmed VM path.

## Appendix D. v1 transfer wire format

### Frame and descriptor association

A control frame is a four-byte unsigned **big-endian** length followed by exactly that many bytes of UTF-8 JSON. The payload is one JSON-RPC 2.0 object, from 1 through 1,048,576 bytes. This limit applies to local control traffic. File bytes travel through pipes. Each direction has one frame writer and one socket reader. Handlers can run concurrently and responses can finish in any order. [JSON-RPC 2.0][jsonrpc]

1. On a successful `transfer.open` reply, send **only byte 0 of the length prefix** with one `SOL_SOCKET/SCM_RIGHTS` descriptor in `sendmsg`. When it returns 1, close the sender's copy of the passed pipe end. Send the remaining three prefix bytes and the JSON without ancillary data. On a retryable error before any byte was accepted, retain the FD. After byte 0 succeeds, retry only unsent ordinary bytes. Hold the writer for the entire frame. If a partially written frame cannot be finished within its deadline, close the connection.
2. Receive byte 0 with `recvmsg(1, …, MSG_CMSG_CLOEXEC)`. Then read exactly the remaining three prefix bytes, validate the length, and read exactly the declared payload. Use `recvmsg` with ancillary space on **every** read and cap each read at the bytes left in its phase. Reading ahead into the next frame can collect *its* descriptor with the current frame's bytes. Ordinary buffered stream readers cannot own this socket. [Unix ancillary data][unix] · [Linux recvmsg][recvmsg]
3. Hold any FD privately until the JSON response ID resolves to a pending `transfer.open`. A success requires exactly one pipe FD on byte 0, with access mode matching the requested direction. All other frames, including open errors, require zero FDs. Count the actual descriptors even if there is a single control message. Truncated ancillary data (`MSG_CTRUNC`), unexpected or misplaced ancillary data, an FD on an unmatched response, or a malformed frame invalidates the connection. Close every FD already received, including one held across partial reads or EOF.

### IDs and messages

Transfer requests use the IDs defined in the wire contract. **The open request ID is also the transfer handle** for the life of this connection. Later notifications carry it in `params.transfer`. Peers can reject reuse with a high-water mark and keep detailed records only for in-flight work. Ignore late or unknown cancel notifications without allocating state. A reconnect starts a new ID space.

A provider at callback capacity returns `-32000` with `error.data.kind` set to `busy` before dispatch. A handler panic or a reply too large for one local frame returns `-32603` with kind `panic` or `too_large`. Either failure can follow a host-side effect. Core maps `busy` to an upstream `unavailable` error and maps `panic` or `too_large` after dispatch to `outcome_unknown`. Other provider error data stays local. If even the bounded error reply cannot be queued, the connection closes.

Ordinary Rust RPC calls default to a 30-second deadline that covers enqueue and reply. An expired call that was already queued keeps its ID reserved until its reply arrives or the connection closes. A negotiated peer can idle between frames. A stalled partial frame has a separate deadline. When a slow receiver exhausts the optional raw Rust notification buffer, the SDK drops its sender. The receiver can drain its buffered events. The client reports the interruption and dropped count while other RPCs continue.

| Message | Required behavior |
| --- | --- |
| `transfer.open` request, peer → core | `op` selects the grant and direction. `vm.download` takes `source: {"vm_path":"…"}`. `vm.upload` takes `vm_path`. `chat.image` takes `text`, `mime` and either `session_id` or `main: true`. It uses an upload pipe. The same handoff carries voice uploads (`chat.voice`), TTS downloads (`chat.tts`), and granted VM stream and realtime call data. A caller may declare `expected_bytes`. Byte counts are nonnegative integers up to 2⁵³−1, subject to the operation limit. Core checks grants, capacity, and limits before allocating the pipe. It reserves an admitted ID before processing further requests on the connection. |
| Open response, core → peer | Success returns `{"transfer":"p7","fd":"read"}` or `"write"` with the corresponding pipe end. The receiver checks both fields against the pending request. Transfer admission errors use code `-32010`, a bounded `message` and `data.kind` such as `denied`, `limit`, `invalid_target` or `cancelled`. An invalid RPC params type or a full peer task queue can produce `-32602` or `-32000`, respectively. Every open error ends the request and carries zero FDs. |
| `transfer.source_done` notification, peer → core | Uploads only. After successfully copying its entire source and closing its writer, the producer sends `{"transfer":"p7","bytes":N}`. Core independently observes pipe EOF. Either can arrive first. An identical repeat has no effect. Conflicting counts or a length mismatch fail validation. |
| `transfer.cancel` notification, peer → core | Carries `{"transfer":"p7"}`. The peer asks core to stop work. For an upload, close the writer. For a download, keep the reader open until the terminal decision so an early broken pipe cannot race cancellation. The request can be sent while open is pending. The SDK keeps processing replies and waits for the authoritative open error or terminal outcome. Repeated cancellation has no additional effect. |
| `transfer.ended` notification, core → peer | For each accepted open, queue the open reply before one terminal notification on the same connection. Include `transfer` and `status`. On `completed`, include the raw byte count and the operation's `result` object. On `failed`, `cancelled`, or `outcome_unknown`, include a bounded `reason`. The first terminal decision is final. A transport loss can prevent delivery. |

**Example.** A provider opens a VM image for download. The lines below are separate local control frames in wire order. The second frame alone carries the read FD. The JSON contains no process-local FD number.

```jsonl
{"jsonrpc":"2.0","id":"p7","method":"transfer.open","params":{"op":"vm.download","source":{"vm_path":"artwork/cover.png"}}}
{"jsonrpc":"2.0","id":"p7","result":{"transfer":"p7","fd":"read"}}
{"jsonrpc":"2.0","method":"transfer.ended","params":{"transfer":"p7","status":"completed","bytes":81234,"result":{}}}
```

The SDK installs the transfer record before waking the waiting handler. The terminal notification can arrive while the file still has unread bytes in the pipe. If `p8` finishes opening before `p7`, the FD on the `p8` frame goes to the `p8` waiter.

For an upload of the three bytes `abc`, the producer writes those bytes to its FD and closes it between frames two and three. The last frame comes from core after VM acceptance.

```jsonl
{"jsonrpc":"2.0","id":"p8","method":"transfer.open","params":{"op":"vm.upload","vm_path":"runs/test.txt","expected_bytes":3}}
{"jsonrpc":"2.0","id":"p8","result":{"transfer":"p8","fd":"write"}}
{"jsonrpc":"2.0","method":"transfer.source_done","params":{"transfer":"p8","bytes":3}}
{"jsonrpc":"2.0","method":"transfer.ended","params":{"transfer":"p8","status":"completed","bytes":3,"result":{"vm_path":"runs/test.txt"}}}
```

### What completion means

| Direction | Conditions for success |
| --- | --- |
| VM download | Core reads the upstream response successfully, writes all bytes, checks any declared length, closes its writer, and sends `completed` with the byte count. The client drains concurrently. It can publish a staged file after EOF, a successful terminal result, matching counts, and successful local finalization. A disk-full error is a client failure even if core finished successfully. Delivery to a later destination has its own receipt. |
| VM upload | Core drains concurrently. It checks actual bytes against `source_done.bytes` and any declared length, and requires EOF. Core withholds the closing multipart delimiter and request-body completion until those checks pass. Only a confirmed upstream acceptance can yield `completed`, with the VM path in `result`. The endpoint documents whole-file uploads but gives no rollback guarantee for an interrupted streamed request. Once remote effects are possible, lack of confirmation can yield `outcome_unknown`. [SDK file endpoint][files] |
| Image message | Core buffers within the SDK image limit. After EOF, source confirmation, and validation, it calls `send_image` once. The terminal `result` contains Muse's send acknowledgement. A refusal with a known lack of effect is a failure. Losing the acknowledgement after dispatch can leave the message posted with an unknown outcome. [SDK image input][image-input] |

An empty VM file follows the same exchange with `bytes:0`. Source failure must close the writer and cancel the transfer. EOF on its own never approves a truncated upload. Every open and accepted transfer has a finite core deadline. A pipe, an unconfirmed EOF, or a stalled control writer cannot hold a slot indefinitely.

### Cancellation and loss

| Race | Observable outcome |
| --- | --- |
| Caller cancels before open is queued | The SDK can discard it locally. Once queued, serialize open before its cancel. Core records an incoming open before processing a later cancel for that ID. |
| Cancel crosses the open reply | A cancellation observed before core commits the successful open produces an open error with `cancelled`, zero FDs and no `ended`. Core commits after pipe setup, before waiting for the socket writer. If cancellation arrives while core waits for that writer, the peer receives the successful open with its FD, followed by a cancelled terminal if the connection stays up. An abandoned caller's SDK drains the late reply, closes its FD and consumes the terminal. Upstream work starts only after the open reply has been sent. |
| Cancel crosses EOF or upstream acceptance | Cancellation requests cleanup. Report `cancelled` only when the operation was stopped and any remote write or send is known to have had no effect. Report `completed` if core has confirmed a valid successful operation. When commitment is possible and the outcome cannot be established by deadline, report `outcome_unknown`. A late cancel or source confirmation cannot change a terminal decision. |
| Deadline, error, or control EOF | Stop the transfer task and upstream stream, wake blocked local I/O, close owned FDs, and release accounting. A known read or local validation error yields `failed` when remote effects are excluded. On connection loss the client discards an unconfirmed staged download. For an upload or message that might have reached its destination without a terminal receipt, the client reports `outcome_unknown`. Transfer IDs cannot be resumed and core never automatically replays a side effect. |

A client that cancels a staged download discards its staging file even if a successful upstream terminal was already in flight. A pipe error can arrive before its explanatory control message. The SDK keeps reading until it receives a terminal decision or loses the connection. An abandoned open retains its slot so the reader can dispose of a late FD. If a required reply or terminal misses the broker's write deadline, the broker closes the connection. The Rust client gives the broker one configured request timeout after cancellation, handle drop, or transfer deadline expiry. If a decision is still missing, it closes the shared connection, interrupting other callers on that connection.

Wire tests check close-on-exec and descriptor cleanup when EOF follows the first header byte. Transfer tests cover both orderings of upload EOF and source confirmation, mismatched byte counts and local disk failure after a successful download terminal. [Wire tests](tests/test_wire.py) · [Transfer tests](tests/test_transfers.py) · [Rust SDK tests](https://github.com/olafgrette/amused-sdk-rs/tree/main/tests)

[recvmsg]: https://man7.org/linux/man-pages/man2/recvmsg.2.html
[image-input]: https://github.com/facebookincubator/muse-gadget-sdk/blob/6a1630e38ee1444b648beea70b02a2ef10bc9ac1/linux/src/musegadget/link_client.py#L462-L487
[param-types]: https://github.com/facebookincubator/muse-gadget-sdk/blob/6a1630e38ee1444b648beea70b02a2ef10bc9ac1/linux/src/musegadget/commands.py#L150-L161
[control-budget]: https://github.com/facebookincubator/muse-gadget-sdk/blob/6a1630e38ee1444b648beea70b02a2ef10bc9ac1/linux/src/musegadget/link_client.py#L69-L76
[executor]: https://github.com/facebookincubator/muse-gadget-sdk/blob/6a1630e38ee1444b648beea70b02a2ef10bc9ac1/linux/src/musegadget/executor.py#L176-L229
[unix]: https://man7.org/linux/man-pages/man7/unix.7.html
[pipe]: https://man7.org/linux/man-pages/man7/pipe.7.html
[invoke]: https://github.com/facebookincubator/muse-gadget-sdk/blob/6a1630e38ee1444b648beea70b02a2ef10bc9ac1/linux/src/musegadget/link_client.py#L897-L958
[chat]: https://github.com/facebookincubator/muse-gadget-sdk/blob/6a1630e38ee1444b648beea70b02a2ef10bc9ac1/linux/AGENTS.md#L508-L539
[jsonrpc]: https://www.jsonrpc.org/specification
[hooks]: https://github.com/facebookincubator/muse-gadget-sdk/blob/6a1630e38ee1444b648beea70b02a2ef10bc9ac1/linux/AGENTS.md#L423-L459
[concurrency]: https://github.com/facebookincubator/muse-gadget-sdk/blob/6a1630e38ee1444b648beea70b02a2ef10bc9ac1/linux/README.md#L127-L134
[files]: https://github.com/facebookincubator/muse-gadget-sdk/blob/6a1630e38ee1444b648beea70b02a2ef10bc9ac1/linux/README.md#L364-L405
[registration]: https://github.com/facebookincubator/muse-gadget-sdk/blob/6a1630e38ee1444b648beea70b02a2ef10bc9ac1/linux/README.md#L545-L550
[reconnect]: https://github.com/facebookincubator/muse-gadget-sdk/blob/6a1630e38ee1444b648beea70b02a2ef10bc9ac1/linux/src/musegadget/service.py#L198-L215
[session]: https://github.com/facebookincubator/muse-gadget-sdk/blob/6a1630e38ee1444b648beea70b02a2ef10bc9ac1/linux/src/musegadget/service.py#L245-L260
[headless]: https://github.com/facebookincubator/muse-gadget-sdk/blob/6a1630e38ee1444b648beea70b02a2ef10bc9ac1/linux/docs/raspberry-pi-2-headless.md#L87-L167
[pair]: https://github.com/facebookincubator/muse-gadget-sdk/blob/6a1630e38ee1444b648beea70b02a2ef10bc9ac1/linux/src/musegadget/pair.py#L63-L158
[rotation]: https://github.com/facebookincubator/muse-gadget-sdk/blob/6a1630e38ee1444b648beea70b02a2ef10bc9ac1/linux/src/musegadget/service.py#L341-L381
[cleanup]: https://github.com/facebookincubator/muse-gadget-sdk/blob/6a1630e38ee1444b648beea70b02a2ef10bc9ac1/linux/docs/raspberry-pi-2-headless.md#L169-L186
