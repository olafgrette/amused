# AMuseD

AMuseD exposes a Linux host to Muse through one Gadget SDK pairing. The Python service owns the pairing state. A socket-activated process runs `system.run` as the configured login account. The Rust SDK and test provider exercise duplex calls and pipe handoffs against a local broker fixture. Phase 3 adds the operator CLI and autonomous Muse testing. Phase 4 uses that CLI to test live provider commands. [Design and milestones](DESIGN.md#appendix-e-implementation-phases)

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

## Failure recovery

If Muse rejects the SDK token during pairing, run `amused pair` with a replacement. The command preserves an existing pairing. If `amused status` reports a credential write error after rotation, restore write access or free disk space while the daemon is running. It holds the new credentials in memory and retries the save under the pairing lock. A forced kill or power loss during that interval can require pairing again.

The runner admits up to four commands. A `busy` response means the command did not start. An admitted command continues under its own deadline if the broker restarts. A caller that loses the reply gets `outcome_unknown` when the upstream session is still available. Check the effect before repeating a command with side effects.
