# AMuseD daemon development

This repository owns the Python daemon, the `amused` CLI, the systemd units, and the local protocol. For a change that crosses the socket, check both implementations. [Wire contract](DESIGN.md#wire-contract) · [Rust SDK](https://github.com/olafgrette/amused-sdk-rs)

## Where to make a change

- In `src/amused/`, follow an existing operator call from `operator_api.py` into `chat.py`, `transfers.py`, or `extras.py`. Check the terminal binding in `cli.py` and document it in `catalog.py` so `amused sdk list --json` shows how to call it.
- For permission changes, follow the Unix peer UID check in `broker.py`. The namespace grants loaded by `grants.py` let accounts publish commands. Chat and VM file access require the separate operator grant resolved by `operator_api.py`.
- On a paired host, the daemon owns the device credentials. The shell runner executes `system.run` as the configured login account. See [service accounts and permissions](systemd/README.md).

## How to test

Use Linux, Python 3.11 or newer, Git, and uv. From this repository root, run the tests that cover the change. This command checks wire framing.

```sh
uv run --locked python -m unittest discover -s tests -p 'test_wire.py' -v
```

For the full suite, follow [Develop and test](README.md#develop-and-test). The cases in `tests/interop/` build real Rust peers. Several pass `--offline` to Cargo, so fetch the locked dependencies first. Use a sibling `amused-sdk-rs` checkout, or set `AMUSED_SDK_RS_DIR` to its absolute path.

For a development daemon, set `AMUSED_STATE_DIR` to the absolute path of a private temporary directory and `AMUSED_SOCKET` to a socket inside it. To test operator calls, set `AMUSED_OPERATOR_USER` to your non-root login. To test provider grants, point `AMUSED_PROVIDER_CONFIG` at the absolute path of your test grant file. The ordinary test suite uses fixtures. Running an acceptance script with `--live` sends real requests through the paired gadget.
