# Controller

Run one controller under a dedicated unprivileged app user per client
authority. The host supplies the account, resources and distinct SSH login
described in [native ingress](ingress.md). The app owns its Python environment,
installed package, private configuration and persistent data. Use the exact
[stock distribution](runtime.md) and the locked WebSocket dependency.

## Deployment inputs

Use a fresh private home for each authority. Protect the home and its
`.codex` child with mode 0700. The app user owns all inputs. Require
regular files, mode 0600, with no hard links or symlinks. Keep the private
configuration, state and credential directories outside Git.

| File | Contents |
| --- | --- |
| `controller.json` | Version 2 controller settings |
| `literals.json` | A nonempty array of base64 strings, one per redaction rule |
| `.codex/config.toml` | Administrator-controlled provider and stock settings |

Controller settings use the integer `version`, absolute `package` and
`socket` paths, the numeric SSH `loginUid`, a `clientKeys` array, the reviewed
`installation` object and exactly one account source. Version 2 requires
explicit enrollment. Reconcile pending requests before replacing an older
release. Keep its settings and release together for independent recovery.
An old binding offer cannot authorize a request on the new installation.

* Use a `hosting` object for on-demand users. Set `host`, `port` and
  `hostKey` to the trusted System destination and its canonical Ed25519
  public host key without a comment. The controller constructs a single
  pinned host entry for that destination. Optional `networkAccess`,
  `leaseResources` and `sshLease` set the same tool policy for new users.
  Each user still needs independent grants. The System supplies login
  names and binding IDs on the [private channel](deployment.md#private-account-issuance).
* Use a nonempty `users` array for individually enrolled assignments.

Use up to 64 distinct canonical Ed25519 public keys with no comments
or key options. An empty array suspends new client access. Keep the
corresponding private keys on the authorized devices.
Use the optional `usageBuckets` object to map stock model names to their
owner-confirmed usage bucket IDs. When only the standard `codex` bucket
is present the controller can determine the mapping automatically.
An ambiguous or absent mapping blocks automatic recovery for that model.
It does not restrict model selection or ordinary user submissions.
See [continuation requirements](threads.md#reserving-a-continuation).

The optional integer `dailyWakeLimit` defaults to 48 deliveries per thread
in a rolling day. Zero blocks new deliveries.

Each entry in `users` specifies `identity`, `name`, `host`, `port`, `contactBinding` and the absolute
`credentials` directory for an existing [binding](bindings.md).
Set `contactBinding` to the unique, preauthorized System reservation for
this user and hosting app. The private controller uses it for a one-time
[verification turn](threads.md#creation-and-recovery) before ordinary access.
The optional boolean `networkAccess` defaults to false. Enable it only
with independently enforced egress restrictions. The optional
`wakeBinding` identifies a granted wake queue. Omit it for an unbound user.
Keep each identity, credential directory, login destination and wake binding
distinct. Retire old grants at their owner before removing them here.

## Resource requests

Every new redactor-backed thread receives `domain_access` for
[initial discovery and requests](threads.md#discover-and-request-access)
and `domain_operation` for reviewed use of an active lease. Neither tool
requires a standing grant. Stock persists tool definitions on fork and
resume. Use fresh threads to qualify changes. The controller rechecks the
current assignment on dispatch. An inherited definition grants no access.

The controller accepts a call only for the active thread and turn, up to
32 per turn. It rejects duplicate protocol identifiers. The assigned user
runs a fixed version 1 Domain CLI operation after confirming identity on
the same pinned SSH connection. The owner decides the grant and queue
outcome. An enrolled service may be the named recipient of a service
request. Only the requester authenticates. The controller checks the
recipient on the reply and accepts no delegated lease. Ordinary managed
commands get no extra files, sockets or networking.

### Using the first lease

From the active `domain_access` status, copy the target, owner,
generation, resource, original request ID, policy revision and lease reference. For
`domain_operation`, supply these as `target`, `owner`, `generation`, `resource`,
`request`, `revision` and `lease`. Use a fresh operation UUID as `id`.
Use `submit` with one named owner operation or `release` without an
operation name. Neither accepts a shell, login, path or command arguments.

End the turn for stock automatic review. On a later turn ask for
`status` with only the operation ID. The controller checks the current
grant after review. The owner must still enforce the approved operations
and deadline on use. A successful release can mean that reclamation has
started. Confirm the final state separately with `domain_access`.

These calls and reviewed SSH share one proposal slot per turn and the
same operation ID space and [receipt rules](#reviewed-ssh-operations).
Never resubmit after an uncertain result. Reconcile with the owner first.

### Standing grants

Set `leaseResources` on an enrolled user to a nonempty list of up to 64
distinct resource names to enable `domain_lease` for standing grants.
Omit it to leave this tool disabled.

Use `list` to see configured adapters, then `binding` to inspect access.
A lease request takes a new canonical UUID, a resource and seconds.
Keep the UUID for status, claim, renewal, cancellation and release.
Request an offer explicitly and use the thread's own wake facility for
polling. The controller projects only validated, redaction-checked
metadata. Treat `LEASE_UNAVAILABLE` as uncertain. Check status and
reconcile with the owner before retrying a change.

## Reviewed SSH operations

An optional `sshLease` entry on a user selects **one** resource in
`leaseResources`. Omit it to keep SSH operations unavailable. Each
binding needs three fields.

| Field | Contract |
| --- | --- |
| `resource` | The owner adapter whose lease identifies the target |
| `client` | Absolute Python client path in an owner-controlled directory under `/opt` on the System |
| `operations` | Map of up to 32 fixed operation names to concise descriptions of their actual effects |

Only enroll a verified, read-only installation. Keep the client, login
socket, credentials and other paths to the same authority inaccessible
to ordinary managed processes. Protect private destinations at the host.
The owner pins the SSH endpoint and account, issues temporary access and
enforces identity, lease and revocation on the actual command. The trusted
client takes a lease UUID and one operation. Require a single version 1
JSON reply with the matching `operation` and a boolean `result`. Its
meaning belongs to the owner. Keep deployment descriptions free of
secrets. Stock receives them with the exact command for review.

The separate `domain_ssh` tool takes `submit`, a fresh operation ID,
resource, lease ID and operation. Keep the lease active. Only one
proposal can be pending per turn. End the turn before checking the
outcome. Stock reviews the command on the original idle thread. The
app checks that the response belongs to this proposal and rechecks
the current lease before dispatch on a newly verified connection.
Denial, a missing reviewer or a stale grant prevents dispatch. Ordinary
shell execution keeps its existing sandbox regardless of the decision.

Ask for `status` with the same operation ID on a subsequent turn or
self-wake. Only `completed` conveys a result. Other outcomes include
`denied`, `review_failed`, `unavailable` and `unconfirmed`. An interrupted
proposal may have executed. A durable reservation forbids reusing its
ID and blocks additional work on an unconfirmed lease. Inspect the
owner's state, revoke the lease and reconcile the result before
requesting new access. Never replay a command to determine its outcome.
The receipt stores the thread, identity, operation and lease UUIDs,
state and optional boolean. It stores no prompt or review text.

## Tool access

The process guard runs on the external executor path. Direct MCP tool
results can reach stock through a separate path. Leave `mcp_servers` empty
in the controller configuration and all profiles, including inactive ones.
The controller checks the effective stock inventory at startup and on each
thread before admitting an interactive turn or claiming a wake. Require
one complete empty page. A declared server, an unexpected entry, further
pages or an unavailable inventory prevent admission.

Keep the host's stock configuration and installed extensions under the
same administrative review. Startup checks of inherited tools occur after
stock initializes. Do not grant the controller additional tool credentials.
Use the controller's typed tools for authorized owner operations.
See [output boundaries](execution.md#other-channels) for scope and limits.

## Startup and shutdown

The [administrative tasks](deployment.md) use the same entry point
from an isolated Python archive. The module commands below describe the
process interface for a directly installed Python environment.

Use the installed environment's Python and a fixed absolute home. Run
`python -IB -m domain_agent_server.controller prepare --home "$HOME"` during
deployment with the controller stopped. It takes the exclusive assignment
lock, validates the selected distribution and derives the execution policy
that disables local execution and a private digest of the three input files. The digest
detects configuration drift. Custody of the directory supplies authority.
Preparation does not create users, enroll credentials or test provider
access. Never point a different client login at existing controller data.

Start the service with
`python -IB -m domain_agent_server.controller serve --home "$HOME"`.
Startup verifies the selected inputs and execution policy, opens the private
stores, starts stock and reads its catalog before opening the socket.
The controller polls only bound wake queues and serializes deliveries with
interactive turns. It runs one private executor listener on an ephemeral
IPv4 loopback port. Only stock receives the single-use bearer for each
assignment. Keep this port private and disable protocol tracing.

The controller registers each executor on first use. It checks the
assignment and contact, verifies stock readiness and the dedicated home,
and rechecks the binding on each incoming frame. A process start also
requires an accepted turn for that identity with no stop request.
A lost connection or uncertain registration holds that assignment.
Drain and reconcile before restarting the controller. Adding the same
environment again can displace an active connection.

For an ordinary shutdown send SIGTERM to the controller process alone. Allow it to close the listener,
finish previously admitted operations, drain stock and release the assignment
lock. Never signal its whole process group during normal shutdown. Verify
clean exit and socket removal before preparing a new revision. On uncertain
exit inspect the app's protected state and reconcile accepted requests
before resuming. Never automatically replay a command.
Use [planned replacement](deployment.md#planned-controller-replacement) to
update the supervisor during a long turn. Its interruption budget applies
only to the outgoing invocation during that deployment.

The disposable [native test](ingress.md) exercises the installed module as
a separate process, refuses preparation while it holds the lock and verifies
recovery after shutdown during a synthetic turn. Deployment, recovery from
a backup and operator device acceptance require separate checks.

## Checking continuation while serving

As the dedicated controller owner, run the installed controller with
`supervision-status --home <controller-home>`. Supply one private JSON line
on standard input with only the canonical UUID fields `thread` and `identity`.
Keep the input and report out of logs. This works under the serving lock.
The prepared settings and active assignment must agree on the contact binding.

Read `turn` and its sanitized `failure` separately from `continuation` and
`action`. The report shows the last committed evidence. It never contacts
stock, refreshes usage, starts a turn or grants permission.

| Result | Operator response |
| --- | --- |
| `pending` | Wait for the result, the next recheck or positive ordinary allowance. An outstanding result alone does not prove the process is running. |
| `blocked` | Follow `action`. Verify the indicated prerequisite or reconcile the effect with its owner. Review a terminal failure against policy before giving fresh instructions. The controller can keep rechecking eligible holds. |
| `stopped` | Respect the interruption. Only proceed on fresh authority. |
| `none` | No continuation of the latest turn is pending. Independent timers can still be due. |

Always check `delivery` and `unconfirmedCommand`. An older unresolved
obligation can require reconciliation even after a newer turn completes.
Do not resubmit work to test its outcome. See [turn receipts](threads.md#turn-receipts-and-restart)
and the offline procedure below.

## Delivery reconciliation

Drain the controller and use the installed release as the dedicated
controller owner. Both actions take the exclusive assignment lock. Pass
the usual `--home` and provide one private JSON line on standard input
with canonical UUID fields `thread`, `identity`, `binding` and `request`.
Keep this record and the reply out of logs.

1. Run `delivery-status` for the affected request. It returns the current
   operation UUID and a fixed status. Resolve `unconfirmed` against stock
   and `effects` against the relevant command or tool authority first.
2. For `terminal`, check the outstanding obligation with its owner. If
   the owner explicitly cancels delivery, add the returned `operation`
   and a unique `decision` UUID for that decision. Use `cancel-delivery`
   with that exact record. Repeat only with the same decision and scope.
3. Verify the disposition. An explicit owner decision returns `owner`.
   Automatic dispositions are `stop`, `expired`, `superseded` and
   `withdrawn`. Restart the controller through its normal service.

Cancellation affects only the app's pending delivery. It never acknowledges
a wake or decides an approval. An unresolved effect, a different operation
or incomplete evidence must remain blocked. A claimed queue entry can stay
at the head of its owner's queue until expiry.
