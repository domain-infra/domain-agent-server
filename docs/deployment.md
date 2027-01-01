# Deploy the Domain Agent Server

Run from a clean, trusted clone at a validated commit. The controller
is the app-owned process for a single client authority. Startup supplies
the [restricted client program](ingress.md) to the host's dedicated OpenSSH listener. The host retains control over accounts,
privileges, listener configuration and network policy.

## Declared placements

The controller owns the thread database, credentials and contact
verification. The Domain System runs a non-login publisher from the
same committed release. Give each installation an independent owner,
generation, target, publisher account and protected controller directory.

### Private installation profile

Keep the following JSON shape in the private deployment. Replace all
example values with the reviewed assignments. Set `INSTALLATION` to its
path. Put that same object under `installation` in version 2 of
`controller.json` and supply a copy to the notification receiver.

```json
{
  "owner": "00000000-0000-4000-8000-000000000001",
  "generation": "00000000-0000-4000-8000-000000000002",
  "target": "development",
  "responsible": {"kind": "group", "id": "00000000-0000-4000-8000-000000000003"},
  "operations": [],
  "publisherUid": 10425,
  "directory": "/run/apps/development",
  "receiver": {"account": "development-notify", "port": 19520}
}
```

Enroll the resource as `app-` followed by the lowercase owner UUID
without hyphens. The publisher accepts exactly one current route for
its assigned account, owner and generation. Give each target a unique
lowercase name. Use `user` or `group` for the responsible principal.
The publisher UID is the sender as observed on the controller host,
including any subordinate ID mapping. Keep it distinct from the
controller, SSH login and notification receiver.

An empty `operations` list offers no delegated actions. To enable the
binding check, explicitly set `operations` to `["check-thread-binding"]`.
Preflight, activation and live checks compare the selected profile digest
with the controller settings. The operation revision and the receiver
socket name also depend on that digest. Recheck the profile and reconcile
outstanding work before changing it. Rotate the generation on replacement.

The only delegated operation, `check-thread-binding`, takes empty terms and
verifies the caller's own active thread against the current System contact.
It returns a binding receipt with no authority to access a thread. After a lost
reply, check status with the original request ID and generation. Each read
rechecks the binding. A withdrawn, replaced or unverified binding cannot return
the receipt. There is no pending approval, cancellation window or reusable grant.
Up to 256 distinct checks per assigned identity are retained in the private
assignment database. Polling and retries consume no additional records.

## Hosted approval notifications

The app checks the recipient, assignment binding and verified challenge
against the active local thread. It queries the signed-in user's current
contact and approval duty through the System CLI. Only the authenticated
reply supplies the resource name. The submitted reference cannot specify
a thread, a command or a prompt.

The assignment database retains the delivery UUID, request digest, local
binding, request key and expiry. A receipt records a durable hint for the
watcher. It grants no approval and says nothing about turn completion.
A duplicate must match the original request exactly and still be authorized.
The watcher prioritizes those hints during authenticated retrieval, checks
the current duty again before starting a turn and uses the existing grantor
and request key across push, missed notifications and restart. Quota holds,
queued user messages, interruption and turn recovery retain their ordinary
semantics. Expired priorities are ignored and collected on fresh admission.

### Install the private receiver in the offline guest

The controller and the receiver use the same reviewed app release.
The host administrator reserves a dedicated locked non-login account
and group. Set the account and port in the host units to the values in
the receiver profile. Use separate unit names and credential directories
per installation. Keep the account distinct from
the controller, client, System publisher and notification sender.

1. Install the verified controller archive as
   `/opt/domain-agent-notifications/controller.pyz` with a `SHA256SUMS` entry
   for that file matching the deployment digest. Use root-owned 0755
   directories and 0444 files. Keep the archive free of credentials.
2. Under the root-only directory `/etc/domain-agent-notifications` install
   the installation profile as `installation.json`, `receiver.pem`,
   `receiver.key`, the pinned notification service
   certificate `sender.pem` and `controller` (the controller login
   without a newline). Keep files on encrypted storage, mode 0600.
   Use a dedicated certificate pair for this channel. Do not share
   the human provider's private key or either sender's private key.
3. Install the [socket](../deploy/domain-agent-notifications.socket) and
   [per-call service](../deploy/domain-agent-notifications@.service) as host
   system units. The controller creates a profile-specific notification socket beside
   `binding.sock` when the receiver account is present. Verify the
   socket owner and protected parent before starting the private
   loopback listener on the configured port. The two endpoints verify kernel
   credentials independently. Only the receiver UID may submit a
   notification. Only the controller UID may return a receipt.
4. Exercise a synthetic POST from the enrolled sender and verify a
   changed binding and an unrelated certificate are rejected. Stop
   the socket and drain accepted instances before upgrading or
   rotating credentials. The controller continues authenticated
   polling while this private receiver is unavailable.

## Private account issuance

Account requests travel separately from delegated user operations. The
System owner may authorize the app's publisher through a hosting grant.
The publisher runs as its enrolled non-login service user. It connects
from the System to the directly mounted controller's `hosting.sock`
under the same protected directory as `binding.sock`. It waits for one
request on a dedicated thread so ordinary binding checks can continue.
The cross-host binding proxy does not provide this channel.

The controller's `hosting.listen(installation)` interface checks the mapped publisher
UID, packet sender and exact route generation before sending a request.
The publisher checks current enrollment before and after the exchange
with the System socket for its own UID. The allowed operations are
`reserve`, `reopen` and `retirement`. The last verifies retirement for
the original request, thread, identity and binding before key removal.
The System determines the account and enforces the grant, key
isolation, capacity and contact requirements. Never give the controller
access to container management or a publisher login.

A reservation carries a creation ID, a stock thread ID, an optional parent
and distinct setup and login public keys. Hold both private keys at the
controller. On a lost result or incomplete publication, reconcile the
original request using the same IDs and keys. A fresh reservation might
allocate another user. A successful reservation does not confirm ordinary
access. Reopen by thread and verify its identity and binding.

Configure [hosting](controller.md#deployment-inputs) to open this
listener under the controller lock. Confirm the protected socket mount,
the publisher grant and the System host key before creating threads.
Use OpenSSH's `/usr/bin/ssh-keygen` on the controller. Keep its private
`hosted` directory in the same encrypted recovery snapshot as the
assignment database. A controller using explicitly assigned accounts
leaves this listener closed.

## Before activation

- Arrange a dedicated app account with persistent systemd user services,
  resource limits, private storage, Python 3.12 or newer at
  `/usr/bin/python3`, OpenSSH and the [protected stock distribution](runtime.md).
- Allocate the client login and a dedicated primary group. Supply an empty
  boot-provisioned socket parent owned by the app user and
  that group, mode 2710. Keep all ancestors traversable for the client
  and writable only by root or the app user.
- Stage the [private inputs](controller.md) in
  `~/.local/share/domain-agent-server` on the target. Acquire credentials separately.
  Verify the grantor and endpoint pins before activation.
- Set `SYSTEM` to the approved deployer's SSH alias. Have the host
  allocate the configured directory to the controller, mode 0711,
  under protected ancestors. Mount just that directory read-only at
  `/opt/domain-owners/<owner-uuid>` inside the System. Use the canonical
  UUID with hyphens for this mount. The controller verifies the enrolled
  publisher UID on both connection and packet.
- Set `TARGET` to the app user's SSH alias. Set `WHEEL` to the local
  pure Python websockets wheel named in `uv.lock`. Preserve this artifact
  with the revision for independent administration.

## Verify the packages

In the clean application clone with the [selected wheels](../README.md#development-checks)
installed, run `mise run test:package -- --wheel "$WHEEL"`. The check builds
both programs twice, checks that maintenance refers to the same release and
loads each entry module with only its archive and the Python standard library.
It also installs the app wheel with only its declared dependencies and
loads the controller, native server and notification receiver without
the development environment. No host connection is required.

## Run

```sh
mise run test:preflight -- --target "$TARGET" --wheel "$WHEEL" --system "$SYSTEM" --installation "$INSTALLATION"
mise run deploy -- --target "$TARGET" --wheel "$WHEEL" --system "$SYSTEM" --installation "$INSTALLATION"
mise run test:live -- --target "$TARGET" --wheel "$WHEEL" --system "$SYSTEM" --installation "$INSTALLATION"
```

Use `--ssh-config PATH` and `--system-config PATH` for the respective connections.
Preflight runs on both targets before any deployment. Read both outcomes on
partial failure. Select `--component administrative` with just the System
arguments to repair the publisher or `--component operational` with controller
arguments to service the runtime. Check both again afterward. For a changed
publisher supply the approved installed digest with `--previous-publisher SHA256`.
The administrative clone verifies the wheel, then builds a reproducible Python
archive from the wheels and committed runtime modules. Preflight checks
the app account, user manager, installed stock package, protected inputs
and socket directory with a temporary copy. It does not change the unit.

Expect `activated` on first deployment and `unchanged` on a healthy
repeat. The private release and its [recovery program](recovery.md) live in `~/.local/lib/domain-agent-server`.
The controller runs as `domain-agent-server.service`. Live verification checks
the selected archive and unit bytes, enabled service, prepared policy,
published login program, socket ownership and kernel peer PID against the systemd main PID.

When the binding operation is enabled and both components succeed,
full deployment and full live verification run
`domain --require-version 1 access show --target "$PROFILE_TARGET" --operation check-thread-binding`
as the deployer using the target from the profile. This checks the route through the System publisher to the
controller against the enrolled owner, generation and binding policy revision.
An ineligible deployer can inspect the offer. No thread or receipt is created.

If the route fails, the command exits unsuccessfully and adds `binding=unverified`
to the two component outcomes. Preserve completed installations. Check the
host socket projection and publisher connection, then repeat full live verification.
Preflight and single-component work remain independent. Separate hosts require
a provisioned authenticated connection. Local socket checks alone cannot
establish readiness across hosts.

Exercise [client ingress](ingress.md), [thread capacity](threads.md#capacity-for-new-threads),
turns and backup recovery separately. A second client authority needs its
own service account, controller state, listener login, socket directory
and disjoint grants.

## Planned controller replacement

Use `deploy --replace` for a reviewed change to the active controller.
The owner marks only the outgoing systemd invocation in its private runtime
directory while stopping the unit. A normal stop still drains admitted work.
An unchanged healthy release stays running. The outgoing release must
support planned replacement. For an older release, first drain it normally.

The outgoing controller closes admission and gives admitted work 15 seconds
to finish. It then asks stock once to interrupt each remaining active turn.
If the drain still has not completed after another 30 seconds, the controller
closes its private stock channel. The deployer requires an inactive unit and
zero main PID before preparing a successor. On refusal inspect service state
and [supervision status](controller.md#checking-continuation-while-serving).
Do not issue another deployment while the prior result remains uncertain.

A maintenance continuation requires both the recorded acknowledgment and
a matching interrupted turn in the latest full stock result. The usual
identity, contact, selection, allowance, queue and effect checks still apply.
An operator Stop takes precedence. A lost acknowledgment requires
reconciliation. The deployment never resubmits commands or the original prompt.

## Controller failure

If the shared stock stream fails, the controller stops admission. The user
service retries a failed process after five seconds. The unit permits four
starts per two minutes including the initial start. A clean exit or service
stop leaves it stopped. Every start revalidates the prepared settings.
With static accounts the controller reconciles incomplete turns before
opening the listener. With hosted accounts it gives recovery up to two
seconds before opening the listener. A healthy endpoint can serve the
catalog while the System publisher is offline.

Each hosted thread stays hidden until the publisher confirms its assignment
and the controller verifies the current contact and login. The controller
checks any unfinished turn against stock before admitting that user. An
uncertain result stays held. Recovery waits for the publisher outside the
creation lock. It rechecks missing readback results after the other users,
with a five-second pause between passes. An explicit refusal or mismatched
binding ends automatic recovery for that user. Correct the assignment
through the System and restart through normal deployment to recheck it.

Reconnect clients and inspect [supervision status](controller.md#checking-continuation-while-serving)
before sending more work.

If the service remains failed, inspect its state and restart count, check
the selected release and prepared inputs, and reconcile any unresolved
work. Never remove an occupied socket or override a refused binding to
force startup. After correcting the fault, the controller owner can use
`systemctl --user reset-failed domain-agent-server.service` and the usual deployment
and live verification procedure.

## Replace or recover

Inspect active work first. Use `--replace` on deploy to drain a running
controller before activating a changed revision or prepared configuration.
Allow shutdown to complete. On an interrupted operation, inspect service
state and the selected release before taking further action. Reapply
the last reviewed commit with its matching wheel and current grants if
necessary. Deployment preserves the private home. Follow the [recovery procedure](recovery.md) for a separate restore.
