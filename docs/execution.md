# Guarded process output

The trusted side of one admitted executor connection owns a single
`StockProcess`, `Guard` and audit sink. The connection owner must authenticate
the peer, enforce the thread binding and construct the execution policy. The
transport consumes a trusted start request, sends it once and requires stock
Linux sandbox acknowledgement. Never accept a caller-supplied start policy.
An interrupted start can already have performed work.

## Delivery

Track process notifications in source sequence. Each output channel has
independent byte matching. Withhold undecided bytes and all later events
until that sequence can be delivered in order. The audit sink receives
byte decisions or lifecycle metadata and must confirm persistence before
returning. A failed audit stops delivery. Never send the original chunk to
a client, diagnostic or replay response.

An exit records a process outcome. Output may still follow. A close must
agree with the executor's final empty poll, sequence, exit code and sandbox
status before flushing a trailing unmatched prefix. This confirms the
boundary of the executor's log. The executor may stop collecting descendant
writes when the main process exits. A missing poll, malformed frame, lost
transport or deadline produces incomplete output. Preserve any observed
exit separately. Never resubmit an uncertain command.

The guarded history holds only committed output. Budgeted reads return
whole chunks, admitting the first even for a smaller budget. Requests behind
the retention window fail explicitly. Replaying does not create another
source audit event. Per process the default limits are 1 MiB and 512 records
awaiting a decision, 4 MiB and 4,096 records retained, and 2 MiB per wire
frame. See the [thread rules](threads.md) for concurrent work, replay protection
and exchange deadlines. Healthy commands have no wall-clock limit.

## Stopping a command

A command runs in its own transient systemd user service on the System.
The app generates its unit name independently of client IDs. Require a
working user manager, cgroup v2 and native Python with PID descriptors.
The stock executor remains the main process. The service owns all local
descendants and waits for group cleanup. Keep control-group termination
enabled. Normal execution has no service runtime deadline.

Stock may report exit of the sandbox monitor while its children still
hold the output open. After an interrupt or a standalone terminal Ctrl-C,
allow a quarter second for output to drain after an unsuccessful exit.
If closure is still pending, verify the same SSH identity again. Send
the packaged cleanup helper to native Python under that login. It checks
the precise unit, excludes the main process and checks each child's
current group after opening its PID descriptor. It interrupts remaining
children and checks again after 300 ms before ending survivors.
Ordinary input never requests this cleanup.

Keep the stock reader alive for the final poll. Require clean SSH and
service teardown before committing closure, releasing pending bytes or
allowing a closed replay. A lost confirmation leaves incomplete work.
Confirm effects in external systems separately, including work sent
through a leased development login.

## Source audit

Use a protected app state directory outside executor homes. Keep audit
storage inaccessible to domain users. The app opens a private SQLite
database with full synchronous commits. Each command gets a new operation
number before submission. The ledger stores the domain identity, start
time, source sequence, channel, byte counts, compressed masking flags and
observed process status. Commands, prompts, output bytes, SSH credentials
and executor handles have no fields in the ledger.

Record each source event before publishing it. Polls read only the approved
in-memory replay window. A verified close describes the source boundary.
It does not prove that a downstream client displayed the data. Treat a
failure or a missing close as incomplete even if an exit code was observed.
A sudden loss of the writer may leave an open operation with no cause.

The app limits the main database to 64 MiB by default. Budget separately
for rollback journals and enforce total storage at the host. At 75% usage
(48 MiB by default), the app frees pages for SQLite to reuse. The file can
stay the same size. Rotation runs before each new operation and once a
minute in the controller. Each pass retires up to 32 operations in completion
order, stopping once usage falls below the threshold. This policy provides
no minimum retention time.

Only a verified source close followed by successful transport teardown
makes an operation eligible. Keep the highest operation number to prevent
reuse after restart. Preserve interrupted, open and unconfirmed operations
indefinitely. Rotation leaves active replay windows intact.

The controller reports changes in remaining pressure and storage availability
without identifying users or operations. If pressure persists, preserve the
evidence and resolve capacity. A storage error blocks further publication.
Measure per-event commit costs before live use.

## Qualification

Use a disposable, unprivileged identity on an isolated Linux guest. Install
the verified official package at a read-only path. The host supplies namespace
and sandbox support for the package's Bubblewrap executable. Install the
package at the path covered by the host's enforced sandbox profile. Verify
this binding before testing the executor. Keep credentials
and real user data outside the guest. In a trusted checkout run

```sh
mise run test:redactor
mise run test:executor -- --package "$PACKAGE" --disposable
```

The executor task uses synthetic pipe and PTY processes, echo, interleaved
streams, stdin after a readiness marker, terminal interrupt, termination,
split and overlapping matches, non-text bytes, replay, nonzero exit,
audit rejection, abrupt process group loss and deadline expiry. Its audit
sink is an in-memory test double. The task deliberately ends a disposable
executor group. Treat a signal acknowledgement as a receipt only. Check
the supervised exit and terminal poll separately. Terminal and pipe
execution can report different codes. The local guest checks lock release
after stopping the process while a peer runs independently. Source tests
cover ordered late output, lost confirmation and failed teardown.

## Other channels

| Channel | Publication rule | Check |
| --- | --- | --- |
| Files and drafts | Read whole bytes and refuse a matching body. Preserve accepted bytes exactly. | Exercise the bound executor and [temporary inputs](threads.md#turn-attachments). |
| Submitted attachments | Recheck stored data under the current rules. Make approved inputs read-only for the assigned user and release them after the turn. | Verify isolation, receipt and cleanup. |
| Direct stdio and HTTP MCP | Refuse configured transports and require an empty effective inventory. Omit tool items from the native view. | Check [controller policy](controller.md#tool-access) and the refusal tests. |
| Model and user text | Match complete projected text at delivery and again on reads. Withhold partial messages and reasoning. | Inject a synthetic literal in the [native exercise](ingress.md#disposable-qualification) and check the completed item and paginated replay. |
| Diagnostics | Return fixed categories. Suppress stock stderr and arbitrary tool errors. | Check malformed and refused requests and interrupted turns. |

This guard matches exact byte sequences within a stream or complete field.
It cannot recognize arbitrary encodings, reconstruction across independent
fields, or out-of-band network traffic. Native projection protects client
delivery. The model provider already sees prompts and generates replies.
Keep the stock state and original inputs private. Inventory checks depend
on stable administrative configuration and the pinned stock interface.
Requalify before enabling another tool channel or changing the package.
