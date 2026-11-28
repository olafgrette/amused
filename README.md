# AMuseD

AMuseD exposes a Linux host to Muse through one Gadget SDK pairing. The Python service owns the pairing state and routes commands to connected providers. A socket-activated process runs `system.run` as the configured login account. The operator uses `amused rpc` for raw JSON-RPC and `amused sdk` for named terminal commands. [Design and milestones](DESIGN.md#appendix-e-implementation-phases)

## Develop and test

Use Linux, Python 3.11 or newer, and uv. For the full suite, install a Rust toolchain and check out `amused-sdk-rs/` alongside this repository. From the daemon repository, run the Python tests, including the Python/Rust socket exchanges.

```sh
uv sync --locked
uv run --locked python -m unittest discover -s tests -v
```

The interoperability tests build the Rust example from the sibling checkout. Set `AMUSED_SDK_RS_DIR` to use a checkout elsewhere. The SDK's own suite runs with `cargo test --locked` from its repository root.

To try local status as an ordinary user, pick an empty, private directory. The same environment must be set in the terminal running `status`.

```sh
export AMUSED_STATE_DIR="$(mktemp -d)"
export AMUSED_SOCKET="$AMUSED_STATE_DIR/control.sock"
uv run amused serve
```

Run `uv run amused status` from the second terminal. An unpaired daemon reports `"state":"unpaired"`. Stop the foreground service with Ctrl-C.

## Operator CLI

`amused sdk list --json` lists the public SDK operations, their terminal commands, and their grants. It works offline. Both CLI modes connect to `AMUSED_SOCKET`, which defaults to `/run/amused/control.sock`. For a development instance, set `AMUSED_OPERATOR_USER="$(id -un)"` before starting the daemon.

```sh
amused rpc call status.get --params '{}'
amused sdk identity
amused sdk describe
amused sdk chat send --session "$(cat /proc/sys/kernel/random/uuid)" \
    --text 'Reply with hello.' --wait --timeout 60
```

The last command sends one user message into a fresh Muse side chat. It prints the send acknowledgement and the correlated answer as separate JSON lines. A timeout or disconnect can leave a submitted message in the chat. Inspect the acknowledgement before deciding whether to send again.

For a device-readable file on the Muse VM, the following calls are equivalent. Each downloads to a new local file. The client checks the terminal result and byte count before publishing the file.

```sh
amused sdk file download --vm-path reports/summary.txt --output summary.txt
amused rpc call transfer.open --params '{"op":"vm.download","source":{"vm_path":"reports/summary.txt"}}' --output another-copy.txt
```

For duplex tests, use `amused rpc stream --help` for request IDs, callback replies, and file mappings. Run `amused sdk list --json` to inspect each operation's grant and backend requirements.

The offline acceptance harness runs the same CLI against a local broker and a simulated Muse session. Add `--session 7821eaaa-457d-43ae-a60c-7603d15eb22d` to exercise its existing-chat fixture. Use UUIDs for live side-chat IDs. The deployed VM returned HTTP 400 during lookup for the harness's earlier prefixed ID.

```sh
uv run --locked python tests/acceptance/p3_turn.py --fake-model --node-id fixture
```

The system administrator grants one login account operator access by placing its exact account name in `/etc/amused/operator` and restarting the daemon. The broker grants that UID access to the Unix socket with `setfacl` and checks the UID reported by the kernel. The grant covers main chat, side chats, and enabled media and VM operations for the gadget. Processes under that login share it. Other accounts admitted by the socket's existing group permissions can query status.

The daemon resolves the operator account at startup. If the journal reports `operator access disabled: account lookup timed out`, restore account lookup and run `sudo systemctl restart amused.service` to grant operator access. SIGHUP reloads provider namespaces only.

## Publish provider commands

Configure command namespaces in `/etc/amused/providers.json`. The following example allows processes running as the Unix account `example` to publish commands under `p4.`, including `p4.probe`. The SDK reserves the `system`, `file`, `device`, and `link` namespaces. The account must exist and the daemon must be able to read the file. Keep it owned by root and writable only by root.

```json
{"providers":{"example":["p4"]}}
```

Replace the file atomically, then reload provider grants. On an existing P3 installation, install the P4 service unit once with `sudo install -m 0644 systemd/amused.service /etc/systemd/system/` and run `sudo systemctl daemon-reload` to enable the reload command. For a foreground development daemon, set `AMUSED_PROVIDER_CONFIG` to the file's absolute path and send SIGHUP to its running PID. The provider grant gives the account access to the socket and `status.get`. The separate operator grant controls access to Muse chat, files and media.

```sh
sudo systemctl reload amused.service
amused status
```

Start the provider under the configured account. Core requests its complete description. `catalog.local` in the status response lists the local commands. Wait for the command in `catalog.acknowledged` and for `catalog.synchronized` to be true before asking Muse to use the current definition. A provider signals a change with `Client::commands_changed()`. When a provider exits or loses its grant, core withdraws its routes immediately. Publishing a changed command set reconnects the gadget and can interrupt active chat subscriptions.

If Muse rejects a registration, inspect `catalog.rejected.commands`. Muse reports rejection for the whole catalog. The broker registers a reduced catalog so the shell can recover. A withheld definition becomes eligible again when the provider changes it or the daemon restarts. A daemon using a separate state directory starts with no provider grants unless you set `AMUSED_PROVIDER_CONFIG`.

To run the P4 live acceptance check, grant the test account the `p4` namespace. Use the P3 operator login to run the harness. It starts the Rust witness, waits for publication, sends one fresh side-chat turn, and compares Muse's answer with the provider's recorded request and random receipt. It stops the witness and waits for withdrawal.

```sh
cargo build --locked --manifest-path ../amused-sdk-rs/Cargo.toml --example p4_provider
node_id="$(/opt/amused/bin/amused sdk identity | python -c 'import json, sys; print(json.load(sys.stdin)["node_id"])')"
python tests/acceptance/p4_provider.py --live --node-id "$node_id" \
    --cli /opt/amused/bin/amused --provider ../amused-sdk-rs/target/debug/examples/p4_provider
```

### Upgrade a paired host and verify the installed package

Run these commands from this repository as the login account already selected for the shell runner. The upgrade uses the existing `/opt/amused` environment, keeps a rollback copy, and restarts the broker. It requires administrator access, `uv`, and Linux `setfacl`.

```sh
release_dir="$(mktemp -d)"
uv build --wheel --out-dir "$release_dir"
sudo bash systemd/upgrade-paired-host "$release_dir"/amused-*.whl "$(id -un)"
export PATH="/opt/amused/bin:$PATH"
amused sdk status
```

Once status shows `registered`, run the live acceptance check with the returned node ID. The harness creates a private file with a fresh random value and sends only its path and the target node ID to Muse. It verifies the value in the correlated reply, then deletes the file. This test needs no phone interaction.

```sh
node_id="$(amused sdk status | python -c 'import json, sys; print(json.load(sys.stdin)["node_id"])')"
python tests/acceptance/p3_turn.py --live --node-id "$node_id" \
    --cli /opt/amused/bin/amused --timeout 120
```

If the installer reports an error, read its rollback status first. To restore a retained package manually during a maintenance window, verify that `/opt/amused-previous/.amused-upgrade-backup` exists and record the registered node ID. Stop `amused.service`. Move `/opt/amused` aside under a fresh name on the same filesystem, move `/opt/amused-previous` to `/opt/amused`, then start the service. If the second move fails, restore the directory you moved aside before starting the service. Check registration and node identity using the restored CLI. Keep the pairing state in `/var/lib/amused` throughout. The installer header describes how to drain and refresh a shell runner that still has older code loaded.

## Install on a pairing host

The commands below target a first installation on a systemd host. The login account selected for the shell retains its normal host permissions. Every Muse context able to invoke this gadget can use that account's shell. Install BlueZ, the distribution's Python D-Bus and GObject bindings, and uv. Use the system Python for the production environment so BLE pairing can load those bindings. [Service accounts and permissions](systemd/README.md) · [Linux Gadget SDK](https://github.com/facebookincubator/muse-gadget-sdk/blob/a5f809f621c4cbdbd37336fe17e7cdb74cebf3fe/linux/README.md)

From a checkout, as the intended login user:

```sh
login_account="$(id -un)"
sudo useradd --system --user-group --home-dir /var/lib/amused --no-create-home --shell /usr/sbin/nologin amused
sudo uv venv --python /usr/bin/python --system-site-packages /opt/amused
sudo env UV_PROJECT_ENVIRONMENT=/opt/amused uv sync --locked --no-dev --no-editable
sudo install -m 0644 systemd/amused.service systemd/amused-shell@.socket systemd/amused-shell@.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now "amused-shell@$(systemd-escape "$login_account").socket" amused.service
sudo -u amused /opt/amused/bin/amused pair
```

Pair from the Muse phone app when the CLI displays the BLE name. The CLI prompts for the SDK token with input hidden on first use. The daemon picks up the saved pairing. Run the status command until it reports `registered`, record the node ID, then restart the daemon.

```sh
sudo -u amused /opt/amused/bin/amused status
sudo systemctl restart amused.service
sudo -u amused /opt/amused/bin/amused status
```

After registration, verify that the node ID matches. From a phone chat, ask Muse to run `id -u` on this gadget. Its stdout must match `id -u "$login_account"` and its exit code must be zero.

## Pair a headless host from a laptop

Install AMuseD on the unpaired target and start its units. Place the target's SDK token in `/var/lib/amused/sdk_token`, owned by the service account with mode `0600`. On the laptop, install the same AMuseD version with the Linux Bluetooth dependencies. The laptop can already have its own paired gadget.

Use an SSH login with a verified target host key and permission to run `sudo -n -u amused -- /opt/amused/bin/amused pair-target` on the target. This helper can return the SDK token during commissioning. Grant access only to a commissioning administrator.

```sh
amused pair --remote USER@TARGET
```

Keep the attempt ID printed by the CLI. Select the displayed Bluetooth device in the Muse app near the laptop. The laptop keeps the target's temporary credentials under `${XDG_STATE_HOME:-~/.local/state}/amused/commissioning/ATTEMPT_ID` until it confirms the import. The target's daemon handles token rotation and registration. Registration may still be pending when the CLI confirms the commit.

If the laptop reports an unsafe commissioning directory, use an absolute `XDG_STATE_HOME` on a private path with real directories and owner-controlled permissions. Use that same path for recovery.

If the SSH connection drops, resume the same attempt from the laptop. The target can confirm a previous import even after its daemon has rotated the tokens.

```sh
amused pair --remote USER@TARGET --resume ATTEMPT_ID
```

If the laptop lost the issued record and the target still reports a pending attempt, the device may exist only in Muse. Remove that orphan in the app before commissioning again. Use `amused pair --remote USER@TARGET --release ATTEMPT_ID` to release the target's pending reservation. A status of `unknown` can precede a delayed reserve request. Keep the attempt ID and check the same target again before treating the reservation as released.

If the target reports that another process owns its pairing state, resume with the same attempt ID after that process finishes. If Muse rejects the target's SDK token, replace it on the target, release the old attempt, and start a new one.

Back up the target's private state directory as a unit. Its commissioning history belongs to the identity that issued its receipts. When restoring, use `identity.json`, `pairing.json` (if present) and `commissioning.json` from the same backup. A target with a different identity needs its own state directory.

## Failure recovery

If Muse rejects the SDK token during pairing, run `amused pair` with a replacement. The command preserves an existing pairing. If `amused status` reports a credential write error after rotation, restore write access or free disk space while the daemon is running. It holds the new credentials in memory and retries the save under the pairing lock. A forced kill or power loss during that interval can require pairing again.

The runner admits up to four commands. A `busy` response means the command did not start. An admitted command continues under its own deadline if the broker restarts. A caller that loses the reply gets `outcome_unknown` when the upstream session is still available. Check the effect before repeating a command with side effects.
