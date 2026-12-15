# AMuseD - A Muse Daemon

AMuseD is a harness-native alternative to giving Muse access to your Linux machine through an SSH tunnel. Pair the machine once in the Muse phone app. The daemon uses the [Gadget SDK](https://github.com/facebookincubator/muse-gadget-sdk) to register the host's tools so Muse can call them directly.

A local program with operator access can start a Muse turn on any event it can observe, without waiting for Muse to poll the host over SSH. A desktop shortcut could send a screenshot and ask, “What does this error mean?” A wildlife camera's capture script could send a frame to a Muse side chat when it detects motion and ask which animal is in the picture. By subscribing to that chat, the script could use Muse's reply to label the photo.

The daemon holds the pairing credentials. Its built-in shell runs commands as the Linux login account you select. Local programs with operator access can download files from the Muse VM. To give Muse a new command, run a *provider*, a local program that describes the command and handles it when Muse calls.

- **Set up a host.** [Install and pair on Linux](#install-on-a-pairing-host) or [pair a headless host over SSH](#pair-a-headless-host-from-a-laptop).
- **Use Muse from a terminal.** [Send a message and wait for the reply](#operator-cli).
- **Connect your own tools.** [Design a provider](PROVIDER_DEV.md), [grant a command namespace](#publish-provider-commands), and [build a Rust provider](https://github.com/olafgrette/amused-sdk-rs#build-a-provider). For other languages, see the [local wire protocol](DESIGN.md#wire-contract).

## Develop and test

Use Linux, Python 3.11 or newer, Git and uv. For the full suite, install a Rust toolchain and check out `amused-sdk-rs/` alongside this repository. From the daemon repository, fetch the pinned dependencies before running the tests. The interoperability fixtures build their Rust peers offline.

```sh
uv sync --locked
cargo fetch --locked --manifest-path "${AMUSED_SDK_RS_DIR:-../amused-sdk-rs}/Cargo.toml"
uv run --locked python -m unittest discover -s tests -v
```

Set `AMUSED_SDK_RS_DIR` to use an SDK checkout elsewhere. The SDK's own suite runs with `cargo test --locked` from its repository root.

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

The last command sends one user message into a fresh Muse side chat. It prints the send acknowledgement and the correlated answer as separate JSON lines. A timeout or disconnect can leave a submitted message in the chat. Inspect the acknowledgement before deciding whether to send again. Use `--main` instead of `--session` for the main chat. Replace `--wait` with `--stream` to also print each reply update while Muse writes. An update names the assistant message and carries its full `text` first, then `append` while the text grows. [Chat turns](DESIGN.md#chat-turns)

For a device-readable file on the Muse VM, the following calls are equivalent. Each downloads to a new local file. The client checks the terminal result and byte count before publishing the file.

```sh
amused sdk file download --vm-path reports/summary.txt --output summary.txt
amused rpc call transfer.open --params '{"op":"vm.download","source":{"vm_path":"reports/summary.txt"}}' --output another-copy.txt
```

For duplex tests, use `amused rpc stream --help` for request IDs, callback replies, and file mappings. Run `amused sdk list --json` to inspect each operation's grant and backend requirements.

The offline acceptance harness runs the CLI against a local broker and a simulated Muse session. Add `--session "$(cat /proc/sys/kernel/random/uuid)"` to exercise its existing-chat fixture.

```sh
uv run --locked python tests/acceptance/p3_turn.py --fake-model --node-id fixture
```

The system administrator grants one login account operator access by placing its exact account name in `/etc/amused/operator` and restarting the daemon. The broker grants that UID access to the Unix socket with `setfacl` and checks the UID reported by the kernel. The grant covers main chat, side chats, and enabled media and VM operations for the gadget. Processes under that login share it. Other accounts admitted by the socket's existing group permissions can query status.

The daemon resolves the operator account at startup. If the journal reports `operator access disabled: account lookup timed out`, restore account lookup and run `sudo systemctl restart amused.service` to grant operator access. SIGHUP reloads provider namespaces only.

## Publish provider commands

Configure command namespaces in `/etc/amused/providers.json`. This example grants the Unix account `example` the `demo` namespace used by the Rust SDK quickstart's `demo.ping` command. The SDK reserves the `system`, `file`, `device`, and `link` namespaces. The account must exist and the daemon must be able to read the file. Keep it owned by root and writable only by root.

```json
{"providers":{"example":["demo"]}}
```

Replace the file atomically, then reload provider grants. On installations that predate `ExecReload`, install the current `amused.service` unit and run `sudo systemctl daemon-reload` first. For a foreground development daemon, set `AMUSED_PROVIDER_CONFIG` to the file's absolute path and send SIGHUP to its running PID. The provider grant gives the account access to the socket and `status.get`. The separate operator grant controls access to Muse chat, files and media.

```sh
sudo systemctl reload amused.service
amused status
```

Start the provider under the configured account. Core requests its complete description. `catalog.local` in the status response lists the local commands. Wait for the command in `catalog.acknowledged` and for `catalog.synchronized` to be true before asking Muse to use the current definition. A provider signals a change with `Client::commands_changed()`. When a provider exits or loses its grant, core withdraws its routes immediately. Publishing a changed command set reconnects the gadget and can interrupt active chat subscriptions.

If Muse rejects a registration, inspect `catalog.rejected.commands`. Muse reports rejection for the whole catalog. The broker registers a reduced catalog so the shell can recover. A withheld definition becomes eligible again when the provider changes it or the daemon restarts. A daemon using a separate state directory starts with no provider grants unless you set `AMUSED_PROVIDER_CONFIG`.

To run the live provider acceptance check from source, grant the operator login the `p4` namespace. Run the harness as that login. It starts the Rust example, waits for publication, sends one fresh side-chat turn, and compares Muse's answer with the provider's recorded request and random receipt. It stops the provider and waits for withdrawal.

```sh
cargo build --locked --manifest-path ../amused-sdk-rs/Cargo.toml --example p4_provider
node_id="$(/opt/amused/bin/amused sdk identity | python -c 'import json, sys; print(json.load(sys.stdin)["node_id"])')"
python tests/acceptance/p4_provider.py --live --node-id "$node_id" \
    --cli /opt/amused/bin/amused --provider ../amused-sdk-rs/target/debug/examples/p4_provider
```

## Upgrade a paired host and verify the installed package

Run the upgrade as the login account already selected for the shell runner. It requires administrator access, Git, `uv`, Linux `setfacl`, and access to the wheel’s pinned dependencies. The helper prepares the packages while the broker is running. It then stops the broker, installs from the prepared cache, and checks that the same node registers again. The rollback copy includes the daemon and its SDK.

The upgrade helper verifies that the same stored node ID registers before and after installation. This includes `homelink-*` IDs. A pairing that predates stored node IDs needs a new pairing **before** the upgrade. If the helper already attempted the upgrade, confirm that it restored the previous release. On that release, stop the daemon, back up its private state directory and move `pairing.json` to private storage outside the directory. Pair again locally or over SSH with the previous release, restart the daemon, and confirm it reports `registered`. Then run the upgrade helper. It preserves the ID issued during that pairing.

Use `systemd/upgrade-paired-host` from the release you are installing. Older copies install the AMuseD wheel alone and leave the previous Gadget SDK in place. For a downloaded wheel, use `unzip` to extract its matching script.

```sh
wheel=./amused-0.3.0-py3-none-any.whl
upgrade_dir="$(mktemp -d)"
unzip -p "$wheel" '*/share/amused/systemd/upgrade-paired-host' > "$upgrade_dir/upgrade-paired-host" &&
  sudo bash "$upgrade_dir/upgrade-paired-host" "$wheel" "$(id -un)" &&
  rm -- "$upgrade_dir/upgrade-paired-host" && rmdir -- "$upgrade_dir"
```

To build the wheel locally, run the following from the daemon checkout or extracted source root.

```sh
release_dir="$(mktemp -d)"
uv build --wheel --out-dir "$release_dir"
sudo bash systemd/upgrade-paired-host "$release_dir"/amused-*.whl "$(id -un)"
```

After either upgrade, run `/opt/amused/bin/amused sdk status` and check for `registered`. For the optional live acceptance check, open the matching daemon checkout or unpack the release source archive and change into its root. The harness in `tests/acceptance/` creates a private file with a random value, sends its path and the target node ID to Muse, verifies the correlated reply, then deletes the file.

```sh
node_id="$(/opt/amused/bin/amused sdk status | /opt/amused/bin/python -c 'import json, sys; print(json.load(sys.stdin)["node_id"])')"
/opt/amused/bin/python tests/acceptance/p3_turn.py --live --node-id "$node_id" \
    --cli /opt/amused/bin/amused --timeout 120
```

If the installer reports an error, read its rollback status first. To restore a retained package manually during a maintenance window, verify that `/opt/amused-previous/.amused-upgrade-backup` exists and record the registered node ID. Stop `amused.service`. Move `/opt/amused` aside under a fresh name on the same filesystem, move `/opt/amused-previous` to `/opt/amused`, then start the service. If the second move fails, restore the directory you moved aside before starting the service. Check registration and node identity using the restored CLI. Keep the pairing state in `/var/lib/amused` throughout. The installer header describes how to drain and refresh a shell runner that still has older code loaded.

## Install on a pairing host

For a first installation, use a Linux systemd host with Python 3.11 or newer, Git, uv and `setfacl`. For local pairing, install BlueZ and the distribution's Python D-Bus and GObject bindings. Use the system Python so pairing can load those bindings. Every Muse context able to invoke this gadget can use the selected login account's shell. [Service accounts and permissions](systemd/README.md) · [Linux Gadget SDK](https://github.com/facebookincubator/muse-gadget-sdk/blob/6a1630e38ee1444b648beea70b02a2ef10bc9ac1/linux/README.md)

Download the AMuseD wheel from [GitHub Releases](https://github.com/olafgrette/amused/releases). The `amused` distribution on PyPI belongs to a separate project. Run these commands from the directory containing the downloaded wheel, as the login user selected for the shell.

```sh
login_account="$(id -un)"
sudo useradd --system --user-group --home-dir /var/lib/amused --no-create-home --shell /usr/sbin/nologin amused
sudo sh -c 'umask 022; exec uv venv --python /usr/bin/python3 --system-site-packages /opt/amused'
sudo sh -c 'umask 022; exec uv pip install --no-cache --link-mode copy --python /opt/amused/bin/python "$1"' sh ./amused-0.3.0-py3-none-any.whl
sudo -u amused /opt/amused/bin/amused sdk list --json
unit_dir=/opt/amused/share/amused/systemd
sudo install -m 0644 "$unit_dir/amused.service" "$unit_dir/amused-shell@.socket" "$unit_dir/amused-shell@.service" /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now "amused-shell@$(systemd-escape "$login_account").socket" amused.service
sudo -u amused /opt/amused/bin/amused pair
```

For a source installation, unpack the source archive or use the daemon checkout. In its root, use `sudo sh -c 'umask 022; export UV_PROJECT_ENVIRONMENT=/opt/amused; exec uv sync --no-cache --link-mode copy --locked --no-dev --no-editable'` for the package installation step. Both routes install the Muse Gadget SDK from the Git revision declared in `pyproject.toml`.

Pair from the Muse phone app when the CLI displays the BLE name. The CLI prompts for the SDK token with input hidden on first use. If the account has multiple VMs, select the desired VM in the app before pairing. The daemon uses that VM while it is available, then falls back to the account default or the first listed VM. Run the status command until it reports `registered`, record the node ID, then restart the daemon.

```sh
sudo -u amused /opt/amused/bin/amused status
sudo systemctl restart amused.service
sudo -u amused /opt/amused/bin/amused status
```

After registration, verify that the node ID matches. From a phone chat, ask Muse to run `id -u` on this gadget. Its stdout must match `id -u "$login_account"` and its exit code must be zero.

## Pair a headless host from a laptop

Install AMuseD on the unpaired target and start its units. On the laptop, install the same AMuseD version with the Linux Bluetooth dependencies. The laptop can already have its own paired gadget.

Use an SSH login with a verified target host key and permission to run `sudo -n -u amused -- /opt/amused/bin/amused pair-target` on the target. This helper can provision a missing SDK token and read the saved token during commissioning. Grant access only to a commissioning administrator.

```sh
amused pair --remote USER@TARGET
```

If the target needs an SDK token, enter it at the hidden laptop prompt. The CLI sends it over SSH. The target checks the token format and saves it in `/var/lib/amused/sdk_token`, owned by `amused` with mode `0600`. Muse checks the credential during pairing. For unattended setup, provision that file before running the command.

Keep the attempt ID printed by the CLI. Select the displayed Bluetooth device in the Muse app near the laptop. The laptop keeps the target's temporary credentials under `${XDG_STATE_HOME:-~/.local/state}/amused/commissioning/ATTEMPT_ID` until it confirms the import. The target's daemon handles token rotation and registration. Registration may still be pending when the CLI confirms the commit.

If the laptop reports an unsafe commissioning directory, use an absolute `XDG_STATE_HOME` on a private path with real directories and owner-controlled permissions. Use that same path for recovery.

If the SSH connection drops, resume the same attempt from the laptop. The target can confirm a previous import even after its daemon has rotated the tokens.

```sh
amused pair --remote USER@TARGET --resume ATTEMPT_ID
```

After upgrading both ends, resume an existing attempt with its original ID. A saved pairing for a `homelink-*` reservation can still be imported. If Bluetooth setup has yet to start for that reservation, release it and start a fresh attempt to obtain a `gadget-*` ID.

If the laptop lost the issued record and the target still reports a pending attempt, the device may exist only in Muse. Remove that orphan in the app before commissioning again. Use `amused pair --remote USER@TARGET --release ATTEMPT_ID` to release the target's pending reservation. A status of `unknown` can precede a delayed reserve request. Keep the attempt ID and check the same target again before treating the reservation as released.

If the target reports that another process owns its pairing state, resume with the same attempt ID after that process finishes. If Muse rejects the target's SDK token, release that attempt with `--release ATTEMPT_ID`. To enter a replacement at the laptop prompt, remove the rejected `/var/lib/amused/sdk_token` on the unpaired target and run `amused pair --remote USER@TARGET` again. For a provisioned token, correct the credential at its source before retrying.

Back up the target's private state directory as a unit. Its commissioning history belongs to the identity that issued its receipts. When restoring, use `identity.json`, `pairing.json` (if present) and `commissioning.json` from the same backup. A target with a different identity needs its own state directory.

## Failure recovery

If pairing reports interrupted SDK state, stop the daemon and any active pairing process. Back up the private state directory before moving any files. For SSH commissioning, first resume the original attempt on the laptop. For local pairing, keep the interrupted files with the backup, move them out of the state directory, then start a new pairing. Check the Muse app for an earlier gadget registration from the interrupted setup.

If Muse rejects the SDK token during pairing, run `amused pair` with a replacement. The command preserves an existing pairing. If `amused status` reports a credential write error after rotation, restore write access or free disk space while the daemon is running. It holds the new credentials in memory and retries the save under the pairing lock. A forced kill or power loss during that interval can require pairing again.

The runner admits up to four commands. A `busy` response means the command did not start. An admitted command continues under its own deadline if the broker restarts. A caller that loses the reply gets `outcome_unknown` when the upstream session is still available. Check the effect before repeating a command with side effects.

## AI disclosure

I built this project with [Orca](https://github.com/stablyai/orca) and used GPT, Claude, Mistral, Muse, and Gemini to help write, test, and review the code.
