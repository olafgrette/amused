# Questions to answer when designing an AMuseD provider

Start with one real interaction. What should Muse ask the host to do, what should the host return, and how could someone verify the result? For a small read-only command, a sample call and reply, the account and process that serve it, and one test can be the whole design.

## Who starts the interaction?

If Muse needs to call local code, publish a provider command. If a host event should prompt Muse, an operator client can send the message directly. One program can do both if its account has operator access and a namespace grant. For example, a wildlife camera could send a photo when it detects motion and publish `camera.latest` so Muse can ask when the last photo was taken.

For a host-triggered turn, choose the destination chat and decide what counts as a new event. If labeling a photo writes a file that the program also watches, exclude that write from the trigger. A provider invocation carries no authenticated user or originating chat. Configure or explicitly select the destination for any follow-up message. [Side chats and job IDs](DESIGN.md#appendix-c-using-the-rust-sdk)

## Who starts the process, and when should it stop?

The provider connects to AMuseD. Muse can call its commands while the provider is connected and its definitions are acknowledged. Choose a launch method based on when the command should be available.

| Launch method | When it fits | What to settle |
| --- | --- | --- |
| Manually, in the foreground | Development, a temporary tool, or a user who chooses when Muse can use it | Give the exact start command and socket path. Explain that exiting withdraws the command. |
| A systemd user service | A personal integration that should come back after failure, or a tool that uses the desktop | Decide whether it follows the user manager or a particular graphical session. A running user manager alone does not guarantee access to a display. Test login, logout, and any required desktop resources. |
| A systemd system service | An unattended device or host tool that should work after boot, before anyone logs in | Set `User=` to the intended non-root account. Give it access to the required devices and state directory. Test from a cold start with the broker initially unavailable. |

**Who reconnects after a broker restart?** The Rust quickstart serves one connection and exits with status 0 on clean broker EOF. For a unit that should stay available, one option is `Restart=always` with a delay such as `RestartSec=5s`. `Restart=on-failure` alone leaves the provider stopped after that clean exit. An application that handles its own reconnects can retry with backoff. Document how to stop the provider intentionally, where its logs go, and what happens to in-flight work on shutdown. [Rust quickstart](https://github.com/olafgrette/amused-sdk-rs#build-a-provider)

**How do you switch from a manual run to a service?** Stop the manual copy before starting the service. The first valid claimant owns the command. A duplicate name causes the broker to reject the second process's whole description, even if systemd shows that process as active. Once the original has withdrawn, restart the second process or have it call `commands_changed()` to request discovery again. [Command routing](DESIGN.md#command-discovery-and-invocation)

## Which account and resources does it need?

List the command namespace, host files, devices, and external services the provider uses. AMuseD checks the process's Unix UID. A namespace grant lets that account publish commands and query status. Chat, media, and VM file operations require the separately configured operator UID. All processes under that UID share its grants. Keep gadget pairing credentials with the daemon. [Grant configuration](README.md#publish-provider-commands)

## What does each command promise?

Write one example with the command name, arguments, and JSON object result. For example, `camera.latest` could take `{"camera":"yard"}` and return `{"capture_id":"yard-1042","captured_at":"2026-01-10T06:14:00Z"}`. Define what happens for an unknown camera or one that has never taken a photo. Validate arguments in the handler, including nested fields such as `source.vm_path`. Give incompatible behavior a new command name. For a command with a side effect, say exactly what has happened when it returns success. [Invocation contract](DESIGN.md#wire-contract)

## What if the work outlasts the call or the reply is lost?

Use the remaining `timeout_ms` for the whole invocation, including nested calls. The gadget shares four invocation slots across its host commands. If four handlers wait for Muse replies that require another host command, the next command waits for a slot. For long jobs, return a job ID promptly and expose a status command.

If repeating an action would cause harm or duplicate work, accept a caller-chosen operation key that survives retries. Keep the key and job state across restarts when the effect can outlive the process. Define what a lookup returns after a lost reply and how the handler rejects reuse of the key with different arguments. If a downstream system may already have acted, use its receipt or lookup mechanism before repeating the action. A disconnect after dispatch can leave the caller unsure whether the action completed. [Invocation and recovery](DESIGN.md#command-discovery-and-invocation)

## How will you prove it works?

Exercise one real invocation through a private broker. Check the observable effect as well as the returned JSON. For a mutating command, drop the reply after the effect, repeat the operation with the same key, and verify that it happened once. For a supervised provider, restart the broker and check that the command becomes callable again. On a paired host, use `amused status` to check that the name appears in `catalog.acknowledged` and that `catalog.synchronized` is true. The existing provider harness demonstrates how to match a reply to a receipt generated inside the handler. [Provider acceptance harness](https://github.com/olafgrette/amused/blob/main/tests/acceptance/p4_provider.py) · [Private-broker tests](https://github.com/olafgrette/amused/blob/main/tests/interop/test_p4_provider.py)
