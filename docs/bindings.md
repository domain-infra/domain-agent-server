# Execution under a domain user

The Domain System grants access. The app consumes an enrolled domain user
with a stable UUID, current login name and independent SSH host pin. Store
two private keys in its credential directory. Use `contact` for the
restricted `domain-contact` login and `identity` for the ordinary login.
Pin the same System in `known_hosts`. Require the controller to own the
directory and each file without group or other access. A grant is specific to one identity. Reserve each key for
that grant and revoke it at the System on retirement. Only the trusted
controller may select these values. The key must remain outside the
remote home, model input and executor environment.

The SSH client disables ambient keys, forwarding, interactive prompts and
host key updates. Obtain the current identity with version 1 of the Domain
CLI over the same connection. Require version 1 before dispatching either
the identity operation or input transfer. Verify the UUID and login before sending
executor traffic. The CLI response is a consistency check. The host pin and
the System's managed key enrollment supply the authentication. Validate
the stock version and enforce the [output guard](execution.md) on the app
side. Never reconnect to replay a command after a lost reply.

Interactive commands require [per-command services](execution.md#stopping-a-command)
on the assigned System. Confirm that its user manager and native Python
support cleanup before admitting work. The controller selects the service
name and rechecks the user before sending the fixed cleanup program.

The app uses stock filesystem requests over separately verified connections.
File access is confined to the assigned home. Send a managed filesystem
policy with each operation. The initial whole-file interface is limited to
1 MiB. An admitted read returns the original bytes. Refuse an invalid
encoding, a protected match, an oversized file or an unavailable guard.
A write with a missing reply has an unknown outcome. Inspect state before
acting on it. Use [temporary inputs](threads.md#turn-attachments) for attachment delivery.

## Joined fixture

Use a disposable System with three new, unprivileged domain users. The
synthetic names and UUIDs are specified in `tools/qualify_stock.py`. Grant
separate SSH access to the test app account. Place the corresponding
`identity` and `known_hosts` files in one directory per stable UUID under the
private fixture root. Match each approved ID, login and numeric UID to
the [thread accounts](../tools/qualify_stock.py) before enrollment. Use
only accounts with a private primary group, no other memberships and
no standing administrative grants. Require permissions 0700 on each directory and 0600
on the files. Use a loopback test listener on TCP 22022 and expose the
verified app distribution read-only at the same absolute path in the
System. No workspace lease is needed.

```sh
mise run test:executor -- --package "$PACKAGE" --disposable --domain-fixture "$BINDINGS"
```

Expect two refused bindings, three verified user identities, an exact
binary round trip and four file refusals. The stock execution checks then
run through SSH with the same expected results as the standalone task.
The fixture uses ordinary authorized SSH commands to set up an outside
file, a symlink and cleanup. Actual file operations use the stock protocol.
See [thread execution](threads.md) for thread creation, fork and resume.
Durable enrollment and native client access require separate checks.
