# Service accounts and permissions

Enable exactly one `amused-shell@LOGIN.socket` per host. The socket activates its service on the first connection. Stop the old socket and runner before switching login accounts. [Installation and phone acceptance](../README.md#install-on-a-pairing-host)

The broker owns `/var/lib/amused` (0700) and serves clients on `/run/amused/control.sock`. The system manager creates `/run/amused-shell.sock` (0600, owned by `amused`). The runner verifies the broker UID on every accepted connection. To move the runner socket, replace `ListenStream` on the socket unit and set `AMUSED_RUNNER_SOCKET` on the broker to the same path. Keep the socket in a directory that login accounts cannot rename or write.

Shell commands inherit the login account's primary and supplementary groups and retain its existing host access, including any passwordless administrative commands. The runner uses the account's home as the default working directory. Its children receive the account name, home, a system PATH and a UTF-8 locale. They receive no desktop session environment.

Local commissioning requires a peripheral-capable BLE adapter. On distributions that restrict BlueZ on the system bus, use the distribution's BlueZ policy to grant the commissioning account access to adapter properties, GATT registration, LE advertisements, and setup-device disconnect. Routine service startup uses the saved credentials.
