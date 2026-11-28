# AMuseD core design

**Design draft.** AMuseD makes one Linux host available to Muse as one paired gadget. A Python daemon owns the connection. Local programs can use it to call Muse and can optionally expose typed commands for Muse to call on the host.

## Decisions made

- **One pairing per host.** Core owns the gadget identity, device credentials, token rotation, and registered Muse control session. Providers can start and stop independently.
- **Python core, Rust providers.** The local interface must work across processes and languages. A program that only calls Muse also has a place in the API.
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

Host configuration maps Unix principals to allowed command namespaces and outbound Muse operations. The broker checks socket peer credentials on connect and checks grants on dispatch. A provider name identifies a route. Processes under the same UID share that UID’s grants. Separate service accounts can hold independent grants. Core reserves `system.run` and explicitly checks command membership before calling any executor. [Linux Unix socket credentials][unix] · [SDK executor dispatch][executor]

For P3, `/etc/amused/operator` names the single trusted login account. Core resolves it to a UID on startup, grants it an ACL on the control socket, and advertises the operator operations to that peer. This grant includes main chat, side chats, permitted VM endpoints, media and local provider testing. Ordinary status access continues through the socket's existing owner and group. Changing or removing the operator setting takes effect on daemon restart and closes existing client connections. `AMUSED_OPERATOR_USER` provides the same setting for a development host.

P4 takes provider namespace grants from `/etc/amused/providers.json`. Each account may publish commands under its configured first-segment names. A provider account can call `status.get`. Additional operator rights still come from the operator configuration. SIGHUP reloads namespace grants and withdraws routes that lost authorization. [Provider configuration](README.md#publish-provider-commands)

Grant reads are serialized. If another SIGHUP arrives during a read, core applies any removals from that read and waits for the latest read to finish before granting additional access. Account lookups run in a separate process with a ten-second deadline. On timeout, core disables the affected grants. On shutdown, core stops and reaps the resolver before releasing the service lock.

The upstream invocation handler receives a command name, arguments, and timeout. The SDK retains the upstream invocation ID and supplies no authenticated originating chat. Every Muse context permitted to invoke this gadget gets the same shell authority at the host. A side-chat ID selects a conversation for sends and subscriptions. [SDK invocation handler][invoke] · [Chat operations][chat]

## Local protocol and Rust SDK

### Provider connection

AMuseD uses **JSON-RPC 2.0 over a private Unix stream socket**. Every provider operation goes through `amused`. One accepted connection gives core the provider’s kernel-reported UID via `SO_PEERCRED`, a route for callbacks, and a disconnect boundary. Both peers can issue requests on that connection. JSON carries the command descriptions that Muse already expects. AMuseD must specify framing, queue limits, and behavior on disconnect. [JSON-RPC 2.0][jsonrpc] · [Unix sockets][unix] · [SDK command descriptions][hooks]

### Wire contract

The private JSON-RPC design uses bounded, length-prefixed control frames on one persistent connection per client or provider. A successful transfer-open reply also carries one pipe FD as Unix socket ancillary data.

| Direction | Operation | Contract |
| --- | --- | --- |
| Client → core | `hello` | Request integer `version` and a `client` or `provider` role. The reply gives the accepted version, role and `grants.operations`. For providers, `grants.namespaces` lists their command namespaces at handshake. An absent or empty namespace list grants no publication rights at handshake. Core checks the current grants on dispatch. |
| Core → provider | `provider.describe` | Return the complete current command set with descriptions, required and optional parameters, and optional deadlines. An empty set is valid. |
| Provider → core | `provider.commands_changed` | Invalidate the previous description. Core requests a fresh one from the same connection. |
| Core → provider | `provider.invoke` | The request params contain three required fields. `command` names the command, `args` is its JSON object of arguments, and `timeout_ms` is the remaining positive local time budget in milliseconds at dispatch. Return a bounded result or error. |
| Client or provider → core | `muse.*` | Use the host pairing for granted chat, media and VM operations. A send returns the upstream acknowledgement with its correlation fields. A subscription signals readiness, yields SDK events, and reports interruption. |
| Client or provider ↔ core | File transfer | Open an authorized upload or download. Correlate the pipe FD, completion, and cancellation with a transfer ID scoped to the control connection. |

Each peer keeps reading while handlers run. Requests use connection-scoped IDs. Core can route a nested file or chat request while a provider is handling an invocation. Only the incoming Muse command occupies an SDK invocation slot. The Rust SDK handles framing, correlation, disconnects, and subscription termination. Deadlines and bounded queues limit resource use. A slow subscriber gets an explicit interruption so its consumer can decide how to recover.

Core starts its invocation clock when the SDK calls its handler and subtracts time spent in local dispatch. The SDK can wait for a free slot before passing core the original timeout, so core cannot calculate the VM's remaining time. Core also reserves space for JSON escaping, the SDK result envelope, and the length prefix within the 256 KiB control-message limit. [SDK invocation handler][invoke] · [SDK control-message budget][control-budget]

A provider may call Muse during an invocation. It must return before waiting for a Muse turn that could require another host command. The SDK allows four concurrent invocations across reconnects. Four handlers waiting for a fifth call can exhaust them even with working duplex IPC. A provider needing a long-running operation can return its own operation ID and expose a status command. [SDK concurrency and disconnect behavior][concurrency]

### File transfer over pipes

Every provider command that consumes a VM file declares the same `source` argument in its command description. For example, the agent can pass `{"source": {"vm_path": "artwork/cover.png"}}` to display the image, save it to a project, or attach it to a message. The path is relative to the VM file root. The provider asks core to open an authorized download and reads the bytes from its pipe. Each provider defines any destination arguments its action needs, such as a project path or a channel ID. A display command can use its current display without a destination argument.

An authorized local client, including a provider, can move a file of any content type. It opens its own local source or destination under its Unix credentials. Core checks the grant for the requested operation before creating the pipe. VM file access depends on server support. Each upstream operation retains its own size limits. The P3 live check downloaded an image that Muse explicitly exported to this root. [SDK streaming and VM files][files]

| Direction | FD passed to client | FD retained by core |
| --- | --- | --- |
| Upload to Muse | Write end. The client copies source bytes into the pipe. | Read end. Core drains the pipe and feeds the authorized upload. |
| Download from Muse | Read end. The client drains the pipe into its destination. | Write end. Core copies downloaded bytes into the pipe. |

Core sends the client end with `SCM_RIGHTS` and closes its local copy of that end after handoff. Both peers keep their descriptors close-on-exec so a child process cannot accidentally hold a transfer open. The control transport associates each received FD with the correct open reply, including when two requests complete concurrently. It closes unclaimed descriptors on malformed replies or disconnect. The Rust SDK exposes an async writer for uploads and an async reader for downloads. Both sides move raw bytes in bounded blocks. When a pipe fills, only its transfer task waits. The control reader continues to process commands and cancellation. [Proposed transfer wire format](#appendix-d-proposed-v1-transfer-wire-format) · [Unix FD passing][unix] · [Pipe capacity and EOF][pipe]

**Completion.** For an upload, the client closes its writer and confirms successful source completion on the control connection. Core drains the pipe concurrently. It reports success only after EOF, source confirmation, any declared byte-count check, and acceptance by the destination. For a download, core closes its writer when the upstream read ends and reports whether it succeeded. The client completes the operation after draining to EOF, checking that result and any declared length, and successfully finishing its local write. A producer crash can close a pipe exactly like a successful writer.

**Interruption.** Cancellation, deadline expiry, or loss of the owning control connection closes the local transfer ends and releases their resources. Each side bounds active transfers and enforces the operation’s byte limit as it streams. If the destination may already have committed an upload and its acknowledgement is lost, report `outcome_unknown` and leave any retry to the caller.

## Command discovery and invocation

Core starts with `system.run` and can register before any optional provider starts. It tracks what is locally callable and what Muse acknowledged for the current session. These can differ during a restart.

1. On an authorized connection, assign a fresh connection ID and request the full description. Validate namespace ownership, schema, duplicate names, and the complete encoded registration against the SDK’s 256 KiB limit. An invalid description leaves that provider unavailable until it supplies a valid one. Report the reason and keep unrelated routes available. Discard replies from superseded connections. [SDK registration limit][registration]
2. On disconnect, withdrawal, or grant removal, stop accepting affected commands immediately. Batch catalog changes over a bounded interval. Compare the actual command descriptions before reconnecting to Muse. An identical restart within that interval can resume service without interrupting chat subscriptions. Frequent short upstream sessions incur SDK reconnect backoff. [SDK reconnect loop][reconnect]
3. Admit an invocation only when the command is in the acknowledged catalog, its live provider implements a compatible contract, and its grant still applies. At admission, bind the call to one connection. A late result belongs only to that connection and request.
4. A command name has stable meaning. Give incompatible behavior a new name. The SDK callback omits the originating chat and invocation ID. AMuseD checks the active session's acknowledged definition when it admits a call and again before writing to the provider. A callback still queued in the SDK can first arrive after a compatible replacement connects. [Session construction][session] · [SDK invocation handler][invoke]

If core knows dispatch never started, it can report `unavailable`. Once a request may have reached its provider, a disconnect or timeout can mean `outcome_unknown`. The provider may already have changed the host. Core never automatically replays that invocation onto another connection. Closing a socket does not establish cancellation.

The first valid claimant owns a command until withdrawal, disconnect, or revocation. Core sends `provider.description_rejected` with a reason when it rejects a description. That peer can keep using its other grants and signal `provider.commands_changed` to try again. The broker rechecks route ownership, the registered schema, and the deadline under the socket writer lock before sending an invocation.

`amused status` lists local command names and names acknowledged by the current session. Its `catalog.synchronized` flag compares the full definitions, including changed arguments under an existing name. Publication batches changes for one second and waits until the session has been registered for the SDK's 30-second healthy-session interval before reconnecting. An equivalent final description keeps the session open. Discovery and withdrawal continue during this wait. [SDK reconnect loop][reconnect]

An explicit rejection of `link.register` applies to the entire catalog. Core retries with `system.run` and the unchanged provider definitions from the last accepted catalog. If Muse also rejects that set, core falls back to the shell alone. Status lists the withheld definitions under `catalog.rejected.commands`. Changing a withheld definition makes it eligible for publication again. Authentication and transport failures keep their SDK recovery behavior.

## Pairing and recovery

`amused pair` runs once with access to the local BLE adapter and the target’s state. A single commissioning attempt owns the state transition. Ordinary service startup uses the saved pairing and reconnects over the internet.

For a headless target, use `amused pair --remote <ssh-host>`. SSH authenticates the target for this operation. The phone is near the laptop.

1. The target reserves a fresh attempt and supplies its gadget identity, expected node ID, and SDK token. Refuse to replace an existing pairing during ordinary commissioning.
2. The CLI invokes stock SDK pairing in a private temporary state directory on the laptop. It uses the target’s settings even if the laptop is itself a gadget. Only the pairing operation runs against that temporary state.
3. The CLI returns the issued pairing record over SSH. The target verifies the pending attempt and node ID, commits the record atomically, and records enough state to answer a repeated status query after a crash. Only the target serves or refreshes this pairing.
4. The CLI clears temporary credentials after confirmed import. It reports **pairing committed** separately from **registered with Muse**. A cloud outage can delay registration after a successful import.

The target writes the attempt ID into the SDK pairing record under the same directory lock used for local pairing and token rotation. It syncs that publication before recording the commit in `commissioning.json`. If the importer exits between those writes, the daemon finishes the receipt before using the credentials. Attempt-status queries can read a closed receipt while the daemon holds the pairing lock. The receipt records the attempt and node identity and contains no device tokens.

The upstream headless procedure establishes that pairing can move between hosts. The attempt ID and recoverable import are AMuseD protocol requirements. [Upstream headless pairing][headless] · [SDK pairing implementation][pair]

| Failure | Required behavior |
| --- | --- |
| SSH drops before the CLI sees the commit acknowledgement | Query the target by attempt ID. If committed, return its status. If still pending and the staging record is available, resume that import. Never overwrite a committed record from the laptop. It may already contain rotated tokens. [Token rotation][rotation] |
| Phone pairing succeeds, then the laptop loses the record before import | Confirm target status first. If it never committed and the record is gone, report an orphaned cloud pairing. The operator can remove the gadget in Muse before commissioning again. Deleting laptop state only deletes a local copy. [Upstream cleanup semantics][cleanup] |

## Acceptance cases

These cases specify expected behavior for a future implementation.

- Replace a provider after it receives an invocation but before it replies. The caller sees an unknown outcome. The replacement receives zero retries.
- Occupy all four SDK invocation slots with handlers that submit a chat and return after acknowledgement. Outbound sends and acknowledgements must still flow. Each handler frees its slot before a follow-up command needs it.
- Connect a separate, ungranted UID while a provider receives an invocation and a private chat event. Only core can deliver the invocation, and only the subscribed peer receives the event.
- Open two transfers concurrently and complete the open replies in reverse order. Verify each file goes to its requested destination byte for byte. Include an empty file and a binary file larger than the pipe capacity.
- Stall a pipe reader until the pipe fills. Control calls and the other transfer continue. Cancel the stalled transfer and verify that both peers release its FDs.
- Interrupt an upload after a partial write and before source confirmation. EOF alone must never produce a success result.
- Drop the SSH acknowledgement after the target commits, then let the target rotate its tokens. A status query confirms the original attempt. Repeating the import leaves the rotated record intact.

## Appendix A. Alternatives considered

### Provider IPC

**System D-Bus** provides standard inspection through `busctl` and negotiated Unix file-descriptor (FD) passing. One well-known name for core and one package-owned bus policy can serve dynamically registered providers. Each provider registers an object path. Core reads the message’s unique sender name, obtains that sender’s credentials, and pins callbacks to that name and path. The provider verifies that `Invoke` came from core. If core loses its bus connection, providers register again. With Python’s `dbus-fast`, core can use a message handler to access the sender header during registration. [D-Bus specification][dbus] · [System bus policy][dbus-policy] · [Python message handler][dbus-python] · [busctl][busctl]

Choose system D-Bus if ordinary Linux clients need to discover and call the provider interface through standard bus tools. If only operator status needs that integration, a small D-Bus status interface can coexist with private provider IPC.

| Other IPC option | Tradeoff for AMuseD |
| --- | --- |
| Peer-to-peer D-Bus | Supports callbacks and FD passing on a private connection. Core owns the listener and authentication and needs a Python peer-server binding integrated with its event loop. [Gio peer server][gio-peer] · [Rust peer connection][zbus-peer] |
| Varlink | Has a typed interface and ordered replies per connection. Independent reverse calls during an invocation need another connection. [Varlink wire protocol][varlink] |
| gRPC over Unix sockets | Provides typed streaming and flow control. For core to invoke a provider, the provider must expose a server endpoint or open a bidirectional stream with an application-defined callback envelope. [gRPC call types][grpc] |
| Cap’n Proto RPC | A provider can pass core a callable capability. The schema and runtime integration add cost while command descriptions are still discovered at runtime. [Cap’n Proto RPC][capnp] |

### Bulk transfer

Bounded chunks in JSON-RPC would keep control and file data on one socket and avoid FD passing. Binary chunks would need an encoding, and the sender would have to schedule chunks around control messages. A dedicated pipe gives each transfer its own kernel buffer and lets cancellation and command traffic continue when a reader stalls.

## Appendix B. Open design details

| Decision | Proposed default |
| --- | --- |
| Local wire compatibility | The initial local exchange uses `hello` with integer `version: 1` and a `client` or `provider` role. Core returns the accepted version, role, and grants. An unsupported version gets JSON-RPC error `-32002`. Appendix D defines the frame and pipe association. Operation-specific errors and transfer completion are part of the phases that introduce those operations. |
| Host grants | A later provider that needs outbound chat or file operations may need finer-grained grants than the P3 operator setting. Specify the operations and destinations at that phase. |
| SDK coverage | Define the first named operations and which low-level VM requests a host can grant. Chat clients need structured side-chat lookup, subscription readiness and interruption, upstream registration status, and the message and thread identifiers supplied by the SDK. |
| Transfer limits | Set host defaults for concurrent opens, byte limits, control write deadlines, and transfer deadlines. Appendix D specifies what happens when a limit is reached. |

## Appendix C. Provider integration reviews

### What a Rust provider can call

The following walkthroughs use proposed Rust API names. The Python methods and `link.*` messages are from the pinned Gadget SDK. The tables specify observable behavior for the Rust API. Exact frame fields and error numbers remain open in Appendix B.

| Operation available to the Rust program | What crosses the boundary |
| --- | --- |
| Connect and serve | `Client::connect` negotiates the version and returns grants. Core calls `Provider::describe`. `client.watch_status()` supplies an initial snapshot followed by changes, including whether this connection's description was rejected, accepted locally, or acknowledged by Muse. The Rust client can wait for its own revision to become callable. A new registration invalidates the previous readiness. |
| Handle an agent command | After Muse sends `link.invoke`, core calls `Provider::invoke(command, args, local_budget, client)`. The handler can use the same client for outbound calls. The Rust SDK keeps reading and matching replies. Core wraps a returned object in the SDK's success payload. A provider rejection becomes a bounded error string. If delivery to the provider is uncertain, core reports `outcome_unknown` while the upstream link can still carry a result. [SDK callback contract][hooks] |
| Send text and follow a chat | `chat.lookup(session)` returns whether a thread exists. `chat.subscribe(session)` returns a connection-scoped stream once upstream accepts the subscription. Core associates each forwarded event with the subscription ID and preserves the upstream event body. The Rust client buffers early events within limits. Dropping the stream unsubscribes. A disconnect or overflow ends it with a reason. `chat.send_text(session, text)` returns the upstream acknowledgement separately, including the message IDs, session, and thread fields when supplied. [SDK chat calls][chat] |
| Send an image as chat input | `chat.send_image(session, text, mime, reader)` accepts local bytes. The SDK opens an image transfer with the text and MIME type, copies the reader into the write FD, closes it, confirms successful production, and awaits the send acknowledgement. Core drains concurrently, checks the 2 MiB bound, then calls Python `send_image`. One upstream message contains the text and image together. A filename on that message does not establish a VM file path. [SDK image input][image-input] |
| Read or write a VM file | `files.download(source)` yields a pipe reader and completion result. `files.upload(vm_path, reader)` writes through a pipe and returns the confirmed VM path after upstream acceptance. On download, the consumer must drain the reader before waiting for completion. Failure can follow a partial read. The provider decides when bytes become visible at its destination. [SDK VM file operations][files] |

There are three independent identifiers even in a single user interaction. A local JSON-RPC ID matches a socket request to its reply. Muse message IDs match chat events to a turn. A Discord reply ticket or coding job key identifies application work and can survive a reconnect. The provider and agent must exchange that identifier in a message, tool argument, or tool result.

For example, a provider describes a required `source` as an `object` with a description showing `{"vm_path":"artwork/example.png"}`. The documented command format carries a type and description per parameter. The Rust handler validates the nested `vm_path` field and the operation's path policy before opening a transfer. [SDK parameter format][param-types]

### `amused-discord`

**User interaction.** A Discord user attaches a photo and asks Muse to turn it into a sticker. The user should receive one Discord reply with the generated PNG. [Reference bridge protocol][discord-protocol]

| Step | Request and observable result |
| --- | --- |
| 1. Discord → provider | The gateway reports message `M1` in channel `C1`. The provider checks its intake policy, fetches the attachment, and creates an opaque reply ticket `T1` bound to `M1`, `C1`, an expiry, and the allowed output location. It maps `C1` to side chat `S1`. The provider serializes active requests within that chat so a second mention has its own ticket and turn. |
| 2. Provider → Rust SDK → core → Muse | The provider calls `chat.send_image(S1, text, "image/png", photo_reader)`. The text gives Muse the user's request, ticket `T1`, allowed VM output location, and instruction to deliver via `discord.reply`. Image bytes cross the local pipe. Core calls Python `send_image`; the worker receives one message containing both inputs. The acknowledgement identifies the submitted message. The provider tracks the turn using the chat sequence illustrated under DMS. |
| 3. Agent → core → provider | Muse generates the sticker, learns its VM path, and calls `discord.reply({"ticket":"T1","text":"Your sticker","source":{"vm_path":"artwork/T1/sticker.png"}})`. The live description tells the agent the required fields. Core dispatches this as `provider.invoke`. The provider resolves the Discord channel and parent message from its ticket. Assistant prose alone produces no Discord post. |
| 4. Provider → core → VM → provider | Inside the active invoke, the Rust handler calls `files.download(source)` on the same connection. Core reads `GET /fs/raw/artwork/T1/sticker.png`. The provider drains the read FD into staging and checks the terminal transfer result, content, and destination size limit. A missing or inaccessible file returns a tool error before any Discord post. |
| 5. Provider → Discord → agent | The provider rechecks the ticket and send policy, then posts the text and file as a reply to `M1` in `C1`. Discord returns message ID `M2`. The provider records the receipt and returns `{"ticket":"T1","discord_message_id":"M2"}`; core delivers it to Muse as the command result. A repeated ticket resolves against this record. An uncertain Discord acknowledgement requires reconciliation before another post. |

The normal flow needs an agent-visible ticket and a handler that can download while an invocation is pending. Neither a Discord channel ID nor a VM path occurs implicitly in a gadget callback. The generator must also produce a path readable through the device's VM file root. P3 verified this handoff for an explicitly exported PNG. [SDK invocation handler][invoke] · [SDK VM file operations][files]

A side chat separates conversation history. If that chat can invoke the host gadget, content from Discord can still influence a call to the login user's shell or coding tools. Core receives no authenticated chat or Discord author on the invocation. Revoking a Discord user's access can stop a pending post at the provider, but cannot recall a host command already admitted. Any deployment requiring shell isolation for public Discord workers must establish which gadgets and tools those workers can reach. [SDK invocation handler][invoke]

**Review case.** While core is awaiting local invoke `c17`, the handler issues download request `p9`. The reply to `p9` carries a transfer ID and a read FD. The provider drains it, observes its successful terminal result, posts once, then completes `c17` with the Discord receipt. Verify that the posted bytes match the VM image. Revoking permission before the post must suppress it. Losing Discord's acknowledgement after the post must not produce a second reply.

### `amused-dms`

**User interaction.** In the desktop panel, the user asks Muse to set the volume to 30%. The DMS process is both a chat client and a command provider. It can keep the existing QML socket and run with the graphical session while core owns the pairing. [Desktop commands][dms-actions] · [Graphical session unit][dms-unit]

| Step | Request and observable result |
| --- | --- |
| 1. Advertise the action | Core asks the connected provider to describe its commands. The `desktop.volume` entry describes a required integer `percent` in the range 0–100. Core includes it in `commands_v2` on registration, then signals when Muse acknowledges that catalog. The panel can now offer a chat that relies on the action. |
| 2. QML → Rust client | The panel writes `{"op":"send","id":"ui1","text":"Set the volume to 30%"}` to its local socket. The provider tracks `ui1` as the pending UI row and chooses its dedicated side chat `S1`. It allows one pending user turn there. |
| 3. Rust client → core → Muse | For an existing thread, await `chat.subscribe(S1)` readiness before `chat.send_text(S1, text)`. For a new thread, send once, validate its acknowledgement, then subscribe. An illustrative acknowledgement is `{"message_id":"U1","session_id":"S1","is_thread":true}`. Bind the local row to `U1`. On an existing subscription, buffer early events until their parent can be matched to the acknowledgement. |
| 4. Muse → core → Rust provider → audio service | Muse calls `desktop.volume({"percent":30})`. Core routes the callback on the same socket while the chat stream stays open. The provider validates the range and runs `wpctl set-volume @DEFAULT_AUDIO_SINK@ 30%`. On exit 0 the existing action returns `{"action":"desktop.volume"}` as its payload. On failure it returns an error to Muse. |
| 5. Provider → core → Muse → QML | Core returns the tool result to the invoking agent. Muse writes a reply in `S1`. The Rust chat client receives the reply events, binds assistant message `A1` to `U1`, and updates the same assistant row as text arrives and settles. From a **phone** chat, only step 4 and the tool result traverse DMS. Muse answers on the phone. No message is injected into the panel chat. [DMS chat correlation and fixtures][dms-tests] |

There is a delivery gap on the very first turn. A new thread can produce a reply between the creating send and subscription readiness. The SDK does not guarantee replay for that interval. The panel can show that submission succeeded and reply delivery is uncertain, then time out without resending a command that may have already run. [DMS delivery limits][dms-limits]

Two graphical sessions can claim the same command name. Muse supplies no seat on an invocation, and a UID cannot distinguish two sessions of the same user. The proposed ownership rule in Appendix B keeps the first authorized claimant until it releases the commands. This gives callers a stable destination but does not identify the foreground desktop.

Logging out withdraws the desktop commands. Publishing a changed catalog can end subscriptions on the shared Muse session. Subscribers need a terminal interruption event even when another provider caused the reconnect. [DMS chat client][dms-chat] · [SDK stream teardown][stream-end]

**Review case.** With a fake volume action, submit 30% from the panel and issue a 25% phone command while the panel turn is still open. Both command results must reach Muse. Only the panel reply should appear in QML. Also connect a second provider claiming the same commands. Under the proposed ownership rule the original owner keeps the route. Logging it out and publishing the withdrawal must interrupt the subscriber without resending the prompt.

### `amused-cli`

**User interaction.** From a phone chat, the user asks Muse to fix a typo in the demo project, run the tests, and inspect the report. The Rust program implements ordinary gadget commands. Each `code.*` call below goes from Muse through `link.invoke` and core to the provider. Each return object goes back to Muse through `link.result`. No host-side chat subscription is needed to answer the phone user. [SDK callback contract][hooks]

| Step | Request and observable result |
| --- | --- |
| 1. Select a workspace | Muse calls `code.workspaces({})` and receives `{"workspaces":[{"id":"demo","label":"Demo app"}]}`. The provider owns the mapping from that ID to a local root. Processes run with the provider's Unix access. |
| 2. Find and edit | `code.search` with workspace `demo` and query `teh` returns a match in `banner.py`. `code.read` returns the text and revision `r1`. Muse calls `code.edit` with the workspace, relative path, expected revision, and replacement. The provider returns revision `r2` on success or reports a conflict if the precondition fails. |
| 3. Start a test | Muse chooses key `K1` **before** calling `code.test.start` with the workspace, key, and test arguments. The provider records the association with job `J1` and replies promptly with `{"job":"J1","state":"running"}`. The test keeps running after the invocation slot is released. If this reply is lost, `code.job.lookup` with `demo` and `K1` can recover the job. Reusing a key with different arguments is a conflict. |
| 4. Collect results | `code.job.status` returns the terminal state, exit status, and local artifact name `report.xml`. `code.job.output` returns a bounded text page and a cursor or EOF. The provider owns the process, log retention, and explicit stop. Muse can report the test result to the phone in the original turn. |
| 5. Publish and inspect the report | Muse calls `code.publish` with job `J1`, artifact `report.xml`, and target VM path `runs/K1/report.xml`. The provider opens its local artifact, uses `files.upload`, and returns the confirmed path. A file consumer such as `code.inspect_junit({"source":{"vm_path":"runs/K1/report.xml"}})` can download and parse it and return `{"tests":12,"failures":0}`. Muse can present those numbers to the user. Upload alone supplies neither an attachment in the phone chat nor a guarantee that a VM-side tool can open that path. |

Polling status or looking up a job fits the existing invocation contract. An unsolicited completion notice requires a separately selected and granted chat destination. A gadget callback does not identify the originating phone chat. If a local terminal starts the conversation, it can use the same Rust SDK as a client and explicitly select its own side chat. [SDK invocation handler][invoke] · [SDK chat calls][chat]

**Review case.** Start four long tests. Disconnect after the fourth process starts and before its caller receives the job ID. On reconnect, look up that job by its original key, read its output, and confirm termination after a stop request. Exactly four processes should have started, and no running job should hold an SDK invocation slot between calls.

### Contract sufficiency

| Question | Finding |
| --- | --- |
| Can a provider implement these interactions from the proposed Rust surface? | Yes for desktop actions, chat submission and observable replies, ticket-bound Discord posting, and coding operations with recoverable jobs. The examples require registration status, subscription readiness, independent nested calls, and transfer completion after EOF. A generic `muse.*` entry alone leaves those behaviors unspecified. |
| Can two teams independently implement the transfer exchange? | Appendix D supplies a common framing rule, message sequence, and race outcomes. The proposed contract still needs a cross-language interoperability check. |
| Which user-visible promises depend on Muse? | Reading generated output by VM path requires a server-enabled file endpoint and a generator that places the file under its root. First-turn events can precede the first subscription. A later unsolicited job notice needs an explicit chat destination because invocations carry no originating chat. |

## Appendix D. Proposed v1 transfer wire format

### Frame and descriptor association

A control frame is a four-byte unsigned **big-endian** length followed by exactly that many bytes of UTF-8 JSON. The payload is one JSON-RPC 2.0 object, from 1 through 1,048,576 bytes. This limit applies to local control traffic. File bytes travel through pipes. Each direction has one frame writer and one socket reader. Handlers can run concurrently and responses can finish in any order. [JSON-RPC 2.0][jsonrpc]

1. On a successful `transfer.open` reply, send **only byte 0 of the length prefix** with one `SOL_SOCKET/SCM_RIGHTS` descriptor in `sendmsg`. When it returns 1, close the sender's copy of the passed pipe end. Send the remaining three prefix bytes and the JSON without ancillary data. On a retryable error before any byte was accepted, retain the FD. After byte 0 succeeds, retry only unsent ordinary bytes. Hold the writer for the entire frame. If a partially written frame cannot be finished within its deadline, close the connection.
2. Receive byte 0 with `recvmsg(1, …, MSG_CMSG_CLOEXEC)`. Then read exactly the remaining three prefix bytes, validate the length, and read exactly the declared payload. Use `recvmsg` with ancillary space on **every** read and cap each read at the bytes left in its phase. Reading ahead into the next frame can collect *its* descriptor with the current frame's bytes. Ordinary buffered stream readers cannot own this socket. [Unix ancillary data][unix] · [Linux recvmsg][recvmsg]
3. Hold any FD privately until the JSON response ID resolves to a pending `transfer.open`. A success requires exactly one pipe FD on byte 0, with access mode matching the requested direction. All other frames, including open errors, require zero FDs. Count the actual descriptors even if there is a single control message. Truncated ancillary data (`MSG_CTRUNC`), unexpected or misplaced ancillary data, an FD on an unmatched response, or a malformed frame invalidates the connection. Close every FD already received, including one held across partial reads or EOF.

### IDs and messages

Each peer numbers outgoing requests in increasing order at enqueue time. IDs are strings containing `p` (client/provider) or `c` (core) followed by a positive decimal u64, without leading zeroes. Responses echo the request ID. **The open request ID is also the transfer handle** for the life of this connection. Later notifications carry it in `params.transfer`. Peers can reject reuse with a high-water mark and keep detailed records only for in-flight work. Ignore late or unknown cancel notifications without allocating state. A reconnect starts a new ID space.

A provider at callback capacity returns `-32000` with `error.data.kind` set to `busy` before dispatch. A handler panic or a reply too large for one local frame returns `-32603` with kind `panic` or `too_large`. Either failure can follow a host-side effect. The broker preserves the error data for the caller. If even the bounded error reply cannot be queued, the connection closes.

Ordinary Rust RPC calls default to a 30-second deadline that covers enqueue and reply. An expired call that was already queued keeps its ID reserved until its reply arrives or the connection closes. A negotiated peer can idle between frames. A stalled partial frame has a separate deadline. When an optional Rust notification receiver falls behind, it drains buffered events and closes. The client reports the interruption and dropped count while other RPCs continue.

| Message | Required behavior |
| --- | --- |
| `transfer.open` request, peer → core | `op` selects the grant and direction. `vm.download` takes `source: {"vm_path":"…"}`. `vm.upload` takes `vm_path`. `chat.image` takes `session_id`, `text`, and `mime` and uses an upload pipe. A caller may declare `expected_bytes`. Byte counts are nonnegative integers up to 2⁵³−1, subject to the operation limit. Core records the pending ID before asynchronous admission and checks grants, capacity, and limits before allocating the pipe. |
| Open response, core → peer | Success returns `{"transfer":"p7","fd":"read"}` or `"write"` with the corresponding pipe end. The receiver checks both fields against the pending request. An open rejection uses a JSON-RPC error with `code:-32010`, a bounded `message`, and `data.kind` such as `denied`, `limit`, `invalid_target`, or `cancelled`. It has no FD and ends the request. |
| `transfer.source_done` notification, peer → core | Uploads only. After successfully copying its entire source and closing its writer, the producer sends `{"transfer":"p7","bytes":N}`. Core independently observes pipe EOF. Either can arrive first. An identical repeat has no effect. Conflicting counts or a length mismatch fail validation. |
| `transfer.cancel` notification, peer → core | Carries `{"transfer":"p7"}`. The peer closes its pipe end and asks core to stop work. The request can be sent while open is pending. The SDK keeps processing replies and waits for the authoritative open error or terminal outcome. Repeated cancellation has no additional effect. |
| `transfer.ended` notification, core → peer | For each accepted open, queue the open reply before one terminal notification on the same connection. Include `transfer` and `status`. On `completed`, include the raw byte count and the operation's `result` object. On `failed`, `cancelled`, or `outcome_unknown`, include a bounded `reason`. The first terminal decision is final. A transport loss can prevent delivery. |

**Example.** A Discord handler is waiting for a VM image. The lines below are separate local control frames in wire order. The second frame alone carries the read FD. The JSON contains no process-local FD number.

```jsonl
{"jsonrpc":"2.0","id":"p7","method":"transfer.open","params":{"op":"vm.download","source":{"vm_path":"artwork/T1/sticker.png"}}}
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
| VM download | Core reads the upstream response successfully, writes all bytes, checks any declared length, closes its writer, and sends `completed` with the byte count. The client drains concurrently. It can publish a staged file after EOF, a successful terminal result, matching counts, and successful local finalization. A disk-full error is a client failure even if core finished successfully. Delivery to a later destination, such as a Discord post, has its own receipt. |
| VM upload | Core drains concurrently. It checks actual bytes against `source_done.bytes` and any declared length, and requires EOF. Core withholds the closing multipart delimiter and request-body completion until those checks pass. Only a confirmed upstream acceptance can yield `completed`, with the VM path in `result`. The endpoint documents whole-file uploads but gives no rollback guarantee for an interrupted streamed request. Once remote effects are possible, lack of confirmation can yield `outcome_unknown`. [SDK file endpoint][files] |
| Image message | Core buffers within the SDK image limit. After EOF, source confirmation, and validation, it calls `send_image` once. The terminal `result` contains Muse's send acknowledgement. A refusal with a known lack of effect is a failure. Losing the acknowledgement after dispatch can leave the message posted with an unknown outcome. [SDK image input][image-input] |

An empty VM file follows the same exchange with `bytes:0`. Source failure must close the writer and cancel the transfer. EOF on its own never approves a truncated upload. Every open and accepted transfer has a finite core deadline. A pipe, an unconfirmed EOF, or a stalled control writer cannot hold a slot indefinitely.

P3 admits four concurrent transfers per peer and sixteen across the daemon. A transfer has a five-minute deadline. The daemon reserves from a shared 8 MiB budget for uploads it must stage before sending. The file limit is 256 MiB per transfer, each image or voice note has the SDK's 2 MiB limit, and TTS output is limited to 64 MiB. The CLI stages downloads beside their destination and publishes without replacing an existing file. That directory must support hard links.

### Cancellation and loss

| Race | Observable outcome |
| --- | --- |
| Caller cancels before open is queued | The SDK can discard it locally. Once queued, serialize open before its cancel. Core records an incoming open before processing a later cancel for that ID. |
| Cancel crosses the open reply | Before core commits a success reply to its writer queue, it can reject open with `cancelled`, zero FDs, and no `ended`. After that point, it must preserve success-reply order, including the FD, followed by `ended`. An abandoned caller's SDK drains the late reply, closes its FD, and consumes the terminal notification. No mutating upstream request starts before core commits the successful open. |
| Cancel crosses EOF or upstream acceptance | Cancellation requests cleanup. Report `cancelled` only when the operation was stopped and any remote write or send is known to have had no effect. Report `completed` if core has confirmed a valid successful operation. When commitment is possible and the outcome cannot be established by deadline, report `outcome_unknown`. A late cancel or source confirmation cannot change a terminal decision. |
| Deadline, error, or control EOF | Stop the transfer task and upstream stream, wake blocked local I/O, close owned FDs, and release accounting. A known read or local validation error yields `failed` when remote effects are excluded. On connection loss the client discards an unconfirmed staged download. For an upload or message that might have reached its destination without a terminal receipt, the client reports `outcome_unknown`. Transfer IDs cannot be resumed and core never automatically replays a side effect. |

A client that cancels a staged download discards its staging file even if a successful upstream terminal was already in flight. A pipe error can arrive before its explanatory control message. The SDK keeps reading until it receives a terminal decision or loses the connection. An abandoned open retains its slot so the reader can dispose of a late FD. If a required reply or terminal misses the broker's write deadline, the broker closes the connection. The Rust client gives the broker one configured request timeout after cancellation, handle drop, or transfer deadline expiry. If a decision is still missing, it closes the shared connection, interrupting other callers on that connection.

**Conformance cases.** Exchange a plain frame, two successful opens in reverse request order, and a terminal event while fragmenting headers and payloads. Verify byte-for-byte pipe ownership and close-on-exec. Repeat with a missing, extra, truncated, or misplaced FD and with EOF after byte 0. Exercise both orders of upload EOF and `source_done`, including empty and mismatched input. Cancel on each side of the open decision, cancel after remote acceptance with its acknowledgement delivered or lost, and inject local disk failure after a successful download terminal. Check descriptor and transfer-slot counts after every case.

## Appendix E. Implementation phases

The first operator milestone is a phone chat running `id -u` on a paired host after a daemon restart. The first provider milestone is Muse calling a typed command implemented by a separate Rust process. The operator CLI can initiate that turn from a terminal. Reuse one small Rust test provider for routing, chat, and file verification. DMS, Discord, and the coding harness have their own release cycles.

**First implementation batch.** P1 passed live acceptance on a commissioned host. After a daemon restart the gadget registered with the same identity, and a phone chat ran `id -u` with the expected login UID and exit code zero. P2 passed Python/Rust checks for nested callbacks, reversed pipe replies, malformed handoffs, and descriptor cleanup. The installed daemon currently advertises only `system.run`. [Run the checks](README.md)

| Phase | Depends on | Deliverable and exit check |
| --- | --- | --- |
| P1. Paired shell host | Linux and the pinned Python SDK | Run the daemon under the dedicated `amused` UID, expose status while unpaired, and pair once with `amused pair`. Systemd activates the login-UID shell runner on its broker-only socket. Restart the daemon, wait for registration, and invoke `id -u` from Muse. Verify the login UID in stdout, the exit status, and reuse of the same gadget identity. Check credential ownership, runner peer credentials, groups, home directory, timeout, and output bounds without a graphical login. |
| P2. Python/Rust wire interoperability | Linux, independent of pairing | Connect a Rust test provider to the Python broker over a real Unix socket. Exercise `hello`, `describe`, and one invocation that makes a nested status call on the same connection. Run the Appendix D FD handoff with two opens answered in reverse order, fragmented frames, and a malformed FD. Both processes must return to their starting FD counts. This is the first check before freezing the shared wire format. |
| P3. Operator CLI and autonomous Muse testing | P1 and P2 | Ship `amused rpc` and `amused sdk` in the daemon package. First prove an unattended terminal → Muse → `system.run` → terminal round trip. Deliver and test terminal coverage for the pinned public Gadget SDK in this phase. |
| P4. Live provider commands | P3 | Publish the test provider's command to Muse. Use the P3 CLI to initiate the turn and verify the typed result. Add namespace grants, catalog acknowledgement, coalesced registration, and immediate withdrawal. Test a conflicting claimant, an ungranted UID, and grant removal. Disconnect after dispatch and confirm an unknown outcome with zero retries. An unchanged description on a quick restart should avoid an upstream reconnect. |
| P5. Chat from Rust | P4 | A plain Rust client uses the P3 chat operations to send text to its own side chat and follow the reply. The test provider can also send during an invocation. Verify first and existing chat ordering, acknowledgement correlation, scoped subscriptions, slow consumers, and explicit interruption across a catalog reconnect. Exercise all four invocation slots with nested sends. A missed first reply must never cause automatic resubmission. |
| P6. VM files and media from Rust | P4 for VM files, P5 for chat media | Expose the P3 file and media operations through the Rust SDK and exercise Appendix D end to end with a provider. Transfer an empty file and a binary larger than pipe capacity in both directions. Keep control traffic flowing during a stalled transfer. Inject a partial source, cancellation, and a lost remote acknowledgement. Finish with a Rust provider sending a text-plus-image message and handling a nested `source.vm_path` download. |
| P7. Headless commissioning | P1 host identity and single-writer state ownership | Add the target's reserve, import, and attempt-status operations, then layer the SSH commissioning CLI over them. Pair a headless target using isolated laptop BLE state. Drop the SSH response after import and rotate the target token before recovery. The CLI must identify the original commit, preserve the rotated token, and leave the target as the sole serving host. Also exercise loss of the laptop record before import. |

### P3 delivery and acceptance

1. **Start with raw RPC.** `amused rpc call status.get --params '{}'` negotiates `hello`, sends one call, prints the JSON-RPC response, and exits nonzero on failure. `amused rpc stream` keeps one connection open and exchanges one JSON-RPC object per line on stdin/stdout. It reserves `p1` for `hello` and preserves subsequent request IDs, replies, notifications, and structured errors. A test harness can select the provider role and answer callbacks if its UID has the grant. The CLI handles wire framing and maps transfer FDs to explicit local input or output files by open request ID. Protocol output stays on stdout and diagnostics go to stderr.
2. **Bring Muse into the test early.** Deliver text send, side-chat lookup, subscribe, and turn tracking as the first named commands. For example, `amused sdk chat send --session "$session" --text "$prompt" --wait --timeout 60` works without a TTY. The caller selects a fresh test side chat. The CLI follows the first-send and existing-chat ordering in Appendix C, reports the send acknowledgement and the correlated reply separately, and exits nonzero on interruption or timeout. An unconfirmed send is never automatically repeated. P3 implements the broker operations for this flow. The Rust chat client reuses them in P5.
3. **Complete SDK coverage.** Maintain a mapping from each documented public SDK operation to its terminal command, required grant or administrative role, and acceptance test. Expose the mapping through `amused sdk list --json`. Cover identity and lifecycle, provider callbacks, chat and turn events, voice and image input, TTS, VM file transfer, authorized buffered and streaming VM requests, and supported realtime call operations. Map SDK helpers to the command behavior that uses them. List optional backend requirements and report unavailable features explicitly. P3 implements the broker adapters and Appendix D pipe transfers needed by these commands. Each later addition to the broker ships with its terminal binding. The daemon owns upstream credentials. Both CLI modes use the caller's Unix grants, and binary data uses the same pipe and completion contract as the Rust SDK. [Pinned SDK public interface][sdk-public]

**Autonomous acceptance.** Run the installed CLI as a granted login UID. Against a fixture, compare raw and named results, check denial from an ungranted UID, and interrupt a subscribed turn. On a paired host, the harness writes a random value to a temporary file readable by the shell runner. It sends Muse only the path and a request to read it with `system.run`. Pass when the harness receives the expected value in the correlated reply before its deadline. In P4, reuse this harness with the fixture provider returning a fresh value and verify that the provider recorded exactly one invocation. Keep live Muse sends explicit so the offline suite can run independently.

### Sequencing

**P3 acceptance, 2026-11-27.** The installed wheel had SHA-256 prefix `27d5552f41c9`. The upgraded service registered with the existing gadget identity. The installed CLI opened a fresh UUID side chat. Muse returned the value of a private temporary file whose path was supplied in the prompt, passing the built-in shell challenge. Muse also acknowledged a 123-byte PNG with text. A separate VM upload and download returned the original 123 bytes with a matching SHA-256. Muse identified the blue and orange checkerboard and exported a newly generated image to a relative VM path. The installed CLI downloaded the 1,574,949-byte PNG from that path. Its SHA-256 matched the digest Muse reported.

**P4 acceptance, 2026-11-27.** The installed wheel had SHA-256 prefix `40da3547ea01`. Muse acknowledged the Rust provider’s `p4.probe` command. One fresh side-chat request invoked it exactly once. The correlated reply matched both the challenge and the provider’s independently generated 128-bit receipt. A later read of that same chat confirmed the stored reply was valid JSON with exactly those two unique fields. After the provider exited and the temporary namespace grant was removed, the daemon registered again under the same gadget identity. A fresh provider handshake returned no namespaces, and the synchronized catalog contained only `system.run`.

**P5 offline acceptance.** A Rust client talks to the Python broker over a private Unix socket. The fixture runs the pinned Muse SDK through its Noise handshake and registration against a simulated Muse endpoint. On an existing chat, it interleaves two users' replies and delivers them before the send acknowledgement. Only the current user's reply may complete the turn. A separate case streams a complete reply and closes the subscription before the acknowledgement reaches the caller. On a new chat, the fixture drops the first reply in the gap before subscription and checks that the acknowledgement survives and the client sends exactly once. Other cases exceed the client's pre-acknowledgement buffer and interrupt an acknowledged turn by publishing a catalog change.

The provider test holds all four incoming invocations open. Each handler sends text through the same provider connection. The fixture waits for all four sends before returning their acknowledgements in reverse order and checks every invocation's message ID. [P5 interoperability tests](tests/interop/test_p5_chat.py)

**P5 live chat acceptance, 2026-11-27.** The Rust example passed on three builds, most recently binary `18a8c296ade9` (SHA-256 prefix) after the reply attribution and raw notification fixes. Each run used the installed daemon and existing operator grant. The first send created a side chat. A second client process reused that chat. Each process printed its send acknowledgement and one assistant reply containing the exact text requested for that turn. All four message IDs in each run were distinct.

**P6 file and media acceptance, 2026-11-28.** Rust example build `6eb428c06d96` uploaded and downloaded an empty file and a 2 MiB binary through the paired gadget. Both downloads matched the source byte for byte. It also sent a two-color PNG and a question in one side-chat message. The message ID appeared in that chat's history, where the assistant correctly identified the blue half. The private-broker test runs the provider under the configured operator UID with a namespace grant. Its callback downloads a VM file and sends an image over that same connection. It also tests cancellation under backpressure, a partial source, and loss of the image acknowledgement. [P6 interoperability tests](tests/interop/test_p6_files.py)

**P7 isolated SSH acceptance, 2026-11-28.** The laptop CLI and target helper exchanged commissioning requests through a private OpenSSH server using a verified fixture host key. The test substituted the phone and Muse token endpoint and used the real SDK pairing-record writer. The target committed the import and rotated the token. The fixture closed the SSH session before the acknowledgement reached the laptop. Recovery found the original commit and preserved the rotated file byte for byte. A second test removed the laptop's staged record before import. Recovery identified the possible orphan, and explicit release cleared the pending reservation. Both cases passed on Python 3.12 and 3.14. [Headless commissioning acceptance test](tests/acceptance/p7_remote.py)

**Order.** P4 uses the installed operator CLI to test live provider publication. After P4, the provider file work in P6 can run alongside P5. Headless commissioning in P7 depends only on P1.

**Decisions at phase boundaries.** In P3, define the caller UID's allowed operations and chat destinations, then set transfer quotas and deadlines before exposing file and media commands. In P4, extend those grants to provider namespaces and settle reload behavior and overlapping command claims. Set publication timing from observed SDK reconnect behavior. In P7, prove atomic import and token-rotation fencing on the target before wiring up the laptop.

**Live checks.** On a new VM backend, send a small image with text, then have Muse generate a second image and attempt to read that exact path through the device endpoint. Record chat acceptance, VM endpoint access, and generated-file visibility separately. A missing generated file changes the provider's attachment promise. Ordinary pipe transfers and the rest of the core can still be verified with known VM files. Use an isolated target for the remote-pairing recovery check.

**Repository layout.** The workspace contains two sibling Git repositories. `amused/` owns this design, the wire contract, the Python daemon and CLI in `src/amused/`, the systemd units, and the cross-language suite in `tests/interop/`. `amused-sdk-rs/` owns the `amused-sdk` Rust crate for clients and providers, its conformance tests, and the executable test peer. Each repository has its own dependency lockfile.

[recvmsg]: https://man7.org/linux/man-pages/man2/recvmsg.2.html
[sdk-public]: https://github.com/facebookincubator/muse-gadget-sdk/blob/a5f809f621c4cbdbd37336fe17e7cdb74cebf3fe/linux/AGENTS.md#building-a-gadget
[discord-protocol]: https://github.com/olafgrette/muse-discord/blob/5e7fcde/PROTOCOL.md
[image-input]: https://github.com/facebookincubator/muse-gadget-sdk/blob/a5f809f621c4cbdbd37336fe17e7cdb74cebf3fe/linux/src/musegadget/link_client.py#L445-L470
[param-types]: https://github.com/facebookincubator/muse-gadget-sdk/blob/a5f809f621c4cbdbd37336fe17e7cdb74cebf3fe/linux/src/musegadget/commands.py#L150-L161
[dms-actions]: ../../dms-muse-plugin/src/dms_muse/actions.py
[dms-unit]: ../../dms-muse-plugin/systemd/dms-muse.service
[dms-chat]: ../../dms-muse-plugin/src/dms_muse/chat.py
[dms-tests]: ../../dms-muse-plugin/tests/test_chat.py
[dms-limits]: ../../dms-muse-plugin/README.md#behavior-and-limits
[stream-end]: https://github.com/facebookincubator/muse-gadget-sdk/blob/a5f809f621c4cbdbd37336fe17e7cdb74cebf3fe/linux/src/musegadget/link_client.py#L289-L300
[control-budget]: https://github.com/facebookincubator/muse-gadget-sdk/blob/a5f809f621c4cbdbd37336fe17e7cdb74cebf3fe/linux/src/musegadget/link_client.py#L68-L75
[executor]: https://github.com/facebookincubator/muse-gadget-sdk/blob/a5f809f621c4cbdbd37336fe17e7cdb74cebf3fe/linux/src/musegadget/executor.py#L176-L229
[unix]: https://man7.org/linux/man-pages/man7/unix.7.html
[pipe]: https://man7.org/linux/man-pages/man7/pipe.7.html
[invoke]: https://github.com/facebookincubator/muse-gadget-sdk/blob/a5f809f621c4cbdbd37336fe17e7cdb74cebf3fe/linux/src/musegadget/link_client.py#L874-L927
[chat]: https://github.com/facebookincubator/muse-gadget-sdk/blob/a5f809f621c4cbdbd37336fe17e7cdb74cebf3fe/linux/AGENTS.md#L445-L476
[jsonrpc]: https://www.jsonrpc.org/specification
[dbus]: https://dbus.freedesktop.org/doc/dbus-specification.html
[dbus-policy]: https://dbus.freedesktop.org/doc/dbus-daemon.1.html
[dbus-python]: https://dbus-fast.readthedocs.io/en/latest/message-bus/aio-message-bus.html
[busctl]: https://www.freedesktop.org/software/systemd/man/latest/busctl.html
[gio-peer]: https://docs.gtk.org/gio/class.DBusServer.html
[zbus-peer]: https://docs.rs/zbus/latest/zbus/connection/struct.Builder.html
[varlink]: https://uapi-group.org/specifications/specs/varlink/#wire-protocol
[grpc]: https://grpc.io/docs/what-is-grpc/core-concepts/
[capnp]: https://capnproto.org/rpc.html
[hooks]: https://github.com/facebookincubator/muse-gadget-sdk/blob/a5f809f621c4cbdbd37336fe17e7cdb74cebf3fe/linux/AGENTS.md#L370-L405
[concurrency]: https://github.com/facebookincubator/muse-gadget-sdk/blob/a5f809f621c4cbdbd37336fe17e7cdb74cebf3fe/linux/README.md#L124-L131
[files]: https://github.com/facebookincubator/muse-gadget-sdk/blob/a5f809f621c4cbdbd37336fe17e7cdb74cebf3fe/linux/README.md#L361-L402
[registration]: https://github.com/facebookincubator/muse-gadget-sdk/blob/a5f809f621c4cbdbd37336fe17e7cdb74cebf3fe/linux/README.md#L542-L547
[reconnect]: https://github.com/facebookincubator/muse-gadget-sdk/blob/a5f809f621c4cbdbd37336fe17e7cdb74cebf3fe/linux/src/musegadget/service.py#L166-L181
[session]: https://github.com/facebookincubator/muse-gadget-sdk/blob/a5f809f621c4cbdbd37336fe17e7cdb74cebf3fe/linux/src/musegadget/service.py#L208-L216
[headless]: https://github.com/facebookincubator/muse-gadget-sdk/blob/a5f809f621c4cbdbd37336fe17e7cdb74cebf3fe/linux/docs/raspberry-pi-2-headless.md#L87-L166
[pair]: https://github.com/facebookincubator/muse-gadget-sdk/blob/a5f809f621c4cbdbd37336fe17e7cdb74cebf3fe/linux/src/musegadget/pair.py#L63-L150
[rotation]: https://github.com/facebookincubator/muse-gadget-sdk/blob/a5f809f621c4cbdbd37336fe17e7cdb74cebf3fe/linux/src/musegadget/service.py#L262-L295
[cleanup]: https://github.com/facebookincubator/muse-gadget-sdk/blob/a5f809f621c4cbdbd37336fe17e7cdb74cebf3fe/linux/docs/raspberry-pi-2-headless.md#L168-L185
