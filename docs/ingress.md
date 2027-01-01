# Native SSH ingress

Reserve a dedicated OpenSSH listener, login and group for one client
authority. The host administrator owns the bind, port, server identity,
login, limits and static OpenSSH policy. The app administrator owns
client enrollment, the restricted program, the pinned stock package
selection and the controller socket. No privileged app service is needed.

## Host allocation

Provide a separate unprivileged account with no additional groups, an
empty mode 0700 transient home and a trusted login shell such as
`/bin/sh` for the forced command. Exclude it from other login services. Keep the
controller and domain users separate. Provision a mode 2710 runtime
directory owned by the controller and the login's primary group on
each boot. Only the controller and root may replace components of
the socket path. Never point this directory at a private server,
executor or administrative socket.

For a dedicated listener, set an explicit listen address, port and host
key. The following fragment assumes a login named `client` and a socket
parent of `/run/domain-agent-server/peer`. Substitute the host allocation.
Validate the effective configuration before enabling the listener.

```text
AllowUsers client
AuthenticationMethods publickey
AuthorizedKeysFile none
AuthorizedKeysCommand /usr/bin/python3 -IB /run/domain-agent-server/peer/ingress.pyz keys
AuthorizedKeysCommandUser client
ExposeAuthInfo yes
PasswordAuthentication no
KbdInteractiveAuthentication no
UsePAM no
PermitRootLogin no
PermitUserEnvironment no
PermitUserRC no
PermitTTY no
DisableForwarding yes
ForceCommand /usr/bin/python3 -IB /run/domain-agent-server/peer/ingress.pyz client
```

Do not inherit global authentication sources, client-controlled environment
variables or diagnostic logging. Test a real enrolled and an unenrolled
connection after the [controller](controller.md) passes its live check.

## Client enrollment

On startup the controller publishes `ingress.pyz` in the runtime directory.
It verifies the installed login package against its wheel manifest and
publishes those package files, a launcher, public keys and the required
paths and numeric identities. Installer metadata and other distributions
stay with the controller.
The login has read access. Key lookup returns only restricted public keys.
The forced command independently checks the connection's public key
against the current enrollment, including for a new session on a reused
SSH transport. Both peers check kernel socket credentials. A readiness
check connects then closes without sending application bytes.

To rotate or revoke a key, update `clientKeys` and use an explicit
[drained replacement](deployment.md). Existing sessions drain on
controller shutdown. A live check verifies the program bytes and ownership.
The program is withdrawn on normal exit. After abnormal termination check
for a running controller and an occupied socket before clearing stale
runtime files under host authority. A reboot discards the runtime directory.

Parse the original SSH command as data. Only approved discovery, readiness,
version, connection restart and proxy forms are recognized. Client script
text cannot install software, control processes, forward an SSH agent, or
choose a socket. Restart returns the desktop's no-match result. The native
client replaces its own connection. A proxy session replaces the login
process with the pinned executable, passing a fixed endpoint and minimal
environment. Rejection exits with 126 and no raw diagnostic.

## Native client protocol

The client-facing listener requires the configured login UID before the
WebSocket upgrade. Accept only the root path with no browser origin.
Each authenticated connection initializes independently. Bound the listener
to eight active sessions, four queued frames per session and 2 MiB messages.
Require a valid initialize request within five minutes of connection.
After initialization, a quiet observer can remain connected throughout
a long turn. Check liveness with WebSocket pings every 20 seconds and a
20-second pong timeout. Reject binary protocol messages, duplicate
JSON keys, ambiguous envelopes and malformed numbers. Reply to refused
operations with a fixed error. Keep request text and transport diagnostics
out of service logs.

One client authority has one validated stock identity, catalog and private
draft store. The initialization reply presents a virtual Codex home.
The stock app-server pipe and its private home are never client routes.
The protocol supports initialization, model discovery and scoped draft
directory, upload, metadata and read requests. Bind the [thread controller](threads.md)
to the same catalog and draft store to enable preferences, thread start, settings update,
list, read, resume, fork, single text input turns, steering, queued input and interrupt. Attachment references
in a native text header select previously uploaded files. General filesystem
access, policy changes and private server configuration remain closed.

The virtual home and its `.codex` child support directory and metadata
queries only. Timestamps are zero. The controller never inspects a host
directory to answer these requests. Only the dedicated controller can
query its stock account for the client. Return authentication requirements,
account type and plan without account identifiers or routing information.
Refuse login, refresh and account changes. Validate thread ownership before
reading stock attachment, background terminal and queue lists. These
channels must be empty. Serve [pending client input](threads.md#pending-client-input)
from the controller. Draft uploads use the app's own private store.

Use a separate client authority for each controller. Verify the active
domain user before access. Exclude unrelated, lost and unavailable entries
from each stock list page. Present a virtual client directory, omit
controller paths and private item metadata, and mask enrolled literals
on completed items and replay. On previews and unfinished output, withhold
any trailing bytes that could still complete an enrolled literal. Re-evaluate
the full field on each read. Replace temporary input locations with a
placeholder. A fork gets its own domain user and cannot claim the parent's
files. Keep the executable and sandbox selection under controller authority.

Validate native startup and turn preferences as bounded client input.
Only model, effort and history options affect stock requests. Discard
analytics labels, feature hints, summary preferences and all client
policy echoes. Never resolve a suggested writable root. Support both
legacy and paginated threads. Validate the assignment before each page
read. Apply the same item filter and redaction to the initial resume
page, turn pages and item pages. Limit each page to 32 entries.

Keep contact verification out of native history and transcript exports.
Record each verification turn and challenge reference atomically. Apply the
thread's recorded turn IDs and its ancestors' IDs on replay, including after
a change of account. Suppress stock labels containing the verification
reference. For a suppressed preview, inspect at most the first eight turns
and show up to 160 characters of the first visible, redacted user message.
Leave the preview empty when that page has no public input. Keep cursors
even when all entries on a history page are private.

A turn receipt identifies one stock submission. The requesting connection
receives turn start, completed message and command items, and completion
after the controller confirms the result and releases temporary inputs.
Partial messages, reasoning and raw diagnostics are withheld. A disconnected
client can resume or read its thread after the submission drains. Never
retry on transport loss. The request ID only correlates replies within
one connection. When the client supplies a `clientUserMessageId`, the
controller checks a thread-scoped digest before claiming any draft and
commits it immediately before stock submission. Refuse repeated IDs
even after restart or an uncertain outcome. Reconcile via history.
A new request without a message ID has no durable duplicate protection.

Allow up to eight concurrent requests per session and 64 across the
listener, including unfinished requests from disconnected clients.
Close an overloaded connection with code 1013 before dispatching excess
work. Bound buffered replies to 32 frames and 8 MiB, and disconnect a
stalled client on overflow or write timeout.

A disconnect releases the session slot and drops its buffered replies.
Accepted requests keep their own slots until they finish. During shutdown,
stop admission and close the sockets before draining those requests.
Authorized clients can [reconnect to a running turn](threads.md#reconnecting-during-a-turn)
and follow its visible events. Reconcile uncertain results from thread
history before acting.

## Disposable qualification

In an isolated no-route KVM fixture with the stock package and the synthetic
controller account provisioned, export a reviewed revision. As the fixture
administrator run `bash tools/ingress_fixture.sh --disposable` from that
trusted export. The harness creates a temporary login and fresh keys in
guest memory, binds only guest loopback, and limits the listener to 200
seconds. Require the login, group, endpoint, keys and listener to be gone
afterward. Keep host credentials and production service state outside the
fixture.

The socket test uses a synthetic byte responder. It covers both authentication
outcomes, key revocation on reused and new connections, listener identity, readiness, refusal, exact framing, concurrent
binary streams, disconnect and reconnect.

For a native protocol check, stage the Python-only WebSocket wheel named
in `uv.lock` beside the lockfile in the disposable export. Keep the wheel
outside Git. Run the same command with `--native` appended. The controller
checks its digest against the lock before import. Require rejection of a
direct connection under the controller UID, native initialization over the
stock proxy, field-for-field catalog equality, refusal of private methods
and exact draft readback after reconnect.

The same exercise requires the three [test domain users](threads.md) and
their private test bindings under the fixture controller's home. Use fresh
state and an isolated loopback provider. Save a second model and effort,
refuse stale and mixed invalid edits, and check the outgoing provider
request against the saved pair. Block its first response until the
picker returns during the active turn. Check the actual guarded command
and assistant item. Change model and reasoning effort, then restart
the controller and resume with a recent page. Refuse the first message
ID again. Check that the thread kept its override and
that the separate default survived. Block the next provider response until after
the client disconnects. Send SIGTERM to the [controller](controller.md)
while the response is blocked. Check that it drains the accepted turn
before exiting. Restart and reconnect to verify turn and item pagination,
scoped listing, fork
isolation and the exact number of commands in the audit. Actual iPhone
and MacBook acceptance is separate.

The restricted command grammar and synthetic cases derive from the Codex Output
Guard implementation. Preserve the [MIT notice](../LICENSE.guard).

For the native fixture, include the locked domain-delegation wheel in
`.local/tooling/` in the disposable export. Its digest is checked before import.
