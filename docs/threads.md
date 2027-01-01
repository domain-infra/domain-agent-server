# Thread execution

The app has exclusive control of a private stock app-server channel. A
controller requests a dedicated user for each start or fork. It registers a private
executor for each assigned user when work requires it. Local execution
stays disabled. The thread interface takes a
prompt and optional stock model and reasoning effort. It supplies the execution environment
on every ordinary turn, including after a fork or resume. Client-supplied commands
cannot select an SSH account or change the app's command policy.

The Domain System grants an account budget to one client authority.
Keep its publisher, controller state and enrollment keys private to that authority.
The System alone can publish or withdraw Linux accounts. After contact
verification, the app checks the current login and stable identity through
the Domain CLI before allowing ordinary thread use.
New assignments require an empty set of domain groups. The System
administrator must also ensure each new grant has a clean home, a new key
and no inherited privileges. Use the versioned SSH check again on resume,
before every turn and on each executor and input connection.

## Capacity for new threads

A start or fork consumes a new account under the System hosting grant.
Resume reuses its assignment. Opening a thread requires no development
lease. Check grant availability, publisher health and the SSH host pin
if admission fails. A healthy client listener alone cannot prove capacity.

Allow the System owner to change the account budget. Routine thread
creation within that budget needs no deployment. With individually
enrolled users the configured unused bindings determine capacity. Never
recycle an identity or edit the database to make space.

## Stock model selection

Read the full stock catalog on each controller startup. Keep it private to
the configured provider and client authority. Serve ordinary and inclusive
pages from this snapshot even while stock is busy. Preserve stock model
records and effort descriptions. Refresh on the next controller startup.

The initial default is the visible stock default. Use `config/read` with
`includeLayers` to retrieve the user layer version. Use that version
as `expectedVersion` with `config/value/write` or `config/batchWrite`.
The virtual file is a view of one bounded record per client authority.
Apply all edits together or refuse the request. Clear a key with null.
A saved model and effort apply only to new threads. If the catalog retires
an effort, use the model's current default for new threads. If it retires
the model, use the stock default for new threads.

Use `configRequirements/read` to see the effective stock execution
restrictions. Supported policy preferences remain beneath the session
flags. Report overrides to the client. Never change stock files or pass a
client preference through as execution authority.

Changing models selects the new
model's default effort unless the caller specifies one. An effort change
alone keeps the current model. A fork inherits an independent copy of the
parent's selection. Commit both values with the initial assignment, after
an accepted settings update or resume, or as soon as stock returns the
interactive turn ID. Keep the accepted pair across failure and interruption.
Always supply both on subsequent turns, including self-wakes.
If the saved selection disappears from stock, resume with an explicitly
supported choice. A refused update leaves the saved pair unchanged.

A matching failed or interrupted turn ends that turn. Keep the channel
open for subsequent work. Use only the stock status and recognized error
codes to show a fixed reason on the native connection and on every replay.
Never display or classify provider diagnostics. Unrecognized reasons stay
unclassified and do not trigger a retry. A contradictory result or a lost
reply makes the shared channel unusable.

Only a successful turn permits a pending proposal to proceed to review,
an enrollment proof to count or a wake to be marked delivered. Record an
abandoned proposal as unavailable. Hold an unsuccessful wake for reconciliation.
The watcher can continue a verified involuntary failure. An explicit
`turn/interrupt` records a durable stop for that turn before asking stock
to cancel active work. A late failure cannot reverse that decision.

The controller serializes mutations for each assigned domain user. A fork
also waits for its parent. Other threads can start work and read progress
while a turn or tool is waiting. Correlate every control response by request
number and every tool and terminal response by thread and turn. A broken
shared stream stops admission without resubmitting work.

Ordinary turns have no completion deadline. Bound individual requests,
writes and setup exchanges separately. Each turn can buffer up to 8 MiB
of unread stock frames and retain up to 8 MiB of tool replay identifiers
including their sets. Refuse ambiguous traffic or exhaustion of either
budget. Never evict a live replay identifier to fit another call.

Run the disposable joined exercise below with `--picker` to compare both
menus with stock and check each advertised pair on one thread, alternating
settings updates and direct turn overrides. Compare each outgoing request with a
direct stock turn on a separate reference thread and domain user. This
accounts for effort names translated by stock before provider submission.
Use a unique synthetic prompt to separate primary turns from incidental
context management requests. This checks local routing independently of
provider account entitlements and native device acceptance.

## Creation and recovery

Keep one controller per private app directory. Open the assignment store
before starting stock and close it after stock exits. The controller holds
an exclusive directory lock. The store holds stable UUIDs and operation
states with a 16 MiB main database limit. Reserve room for a rollback journal.

The native controller creates a private operation UUID for each start
and fork. A client RPC number has connection-local scope. A fork also
requires the current parent's ordinary authorization.

For on-demand accounts, record the request, parent and model choice
before stock dispatch. Create fresh setup and login keys in a private
`hosted/<request>` directory beside the assignment database. Store
only a digest of the public keys, request and host pin with the stock
thread ID. Send the reservation only after this commit.

* Hold a lost stock result. Never create a second thread to recover it.
* Retry an indeterminate System result once with identical arguments.
  On startup recover outstanding reservations using the recorded stock
  thread. Changed or missing keys block the request. A definite capacity
  refusal stops automatic attempts and discards the unused keys.
* Consume the returned identity and enter verification in one transaction.
  An uncertain verification turn stays held. After a lost acknowledgment
  require the exact witnessed challenge, identity, binding and a fresh
  verified login. Reopen active assignments through the System to pick
  up the current login name. Isolate any failed verification to its user.

Background maintenance checks an interrupted hosted setup only when the
controller has no record of a completed verification turn. The current
publisher must confirm retirement for the exact request, thread, identity
and binding. A refusal, missing response or expired deadline leaves the
files in place. A witnessed acknowledgment stays recoverable.

Before deleting files, check the original public key fingerprint and host
pin. Seal the assignment against reuse and record the individual public
fingerprints in one database transaction. If removal stops midway, the
next sweep checks every remaining file before continuing. Keep the spent
request and identity after deletion. This procedure never retires an
active user or removes a thread archive.

Individually enrolled users require an unused setup grant before
dispatch. In that mode consume the reserved identity before calling stock.

Pass an empty environment list at thread start and on every contact
verification turn, including verification after a fork or replacement.
Stock initializes a selected executor immediately and can retain a failed
connection. The first ordinary turn selects the assigned environment once
the System has published the login. Local execution stays disabled.

Give the thread a fixed instruction containing only a public challenge ID
and request one acknowledgment. Use its selected model, read-only sandbox,
network disabled and automatic review. A tool request, extra answer or
mismatched turn blocks activation. The private proof stays on the
controller's setup connection.

Record the completed turn ID and challenge ID before returning the proof.
The System checks the assignment and publishes the login. Confirm the
ordinary login, stable identity and empty group set before releasing the
thread. A repeated creation request can return only the original receipt.
Resume explicitly after restart. If the last reply was lost, reconcile
the witnessed version with the System through the same restricted binding.
Keep mismatches unavailable. Never retry an uncertain turn, resubmit an
uncertain creation or reuse a consumed identity.

### Reserving a continuation

A monitored turn records a digest of the stock user, account and applicable
usage bucket before dispatch. Missing identity evidence leaves ordinary
work available and prevents automatic follow-up. A single `codex` bucket
is unambiguous. When the provider returns multiple buckets, require the
owner's mapping for the selected model. This mapping does not filter the
model picker.

Read stock usage for the same thread after the failure. Require a stable
user around the read and a matching digest. Require explicit ordinary
allowance, usable current windows on the main and selected buckets, and
no spend block or upsell. Never use rolling updates, a clock reaching
reset time, or available credits as permission. Discard a positive
observation after 15 seconds or at the earliest reported window reset.

Compare the original stock turn, full user input sequence, failure, assignment,
model and effort again in the reservation transaction. Hold any outstanding
command, changed setting, recorded stop, unmatched delivery or uncertain
input or effect. Only an exact failure can become a new operation. Retain
the prior turn ID, original request digest or wake key and usage scope.
A second observer and a restart see the new intent immediately. Never
deliver the original request again to recover a missing reply.

For transient failures allow at most three successive trials with stable
jitter on delays of 5, 10 and 20 seconds. Serialize those trials per
account and bucket. See [deadline evidence](behavior.md#deadline-evidence-on-stock-01774)
for the separate cutoff check.

The controller checks eligible failures on the existing per-user wake
poll. It opens the original thread when needed and verifies the current
login, contact challenge, tool boundary and exact live wake or approval.
Queued human input during these checks defers recovery. Once reserved,
send one context-only turn through the usual command and review path.
Require success before acknowledging scheduled work. A suspended wake
budget prevents automatic delivery. A user interruption, invalid account,
uncertain effects or missing evidence leaves recovery blocked.

The [owner report](controller.md#checking-continuation-while-serving)
uses one read-only snapshot. At most one observation per thread records
which check last held progress. Match the operation and state before
displaying it. A changed usage scope requires the original account and
bucket. Missing evidence requires checking the meter. Unconfirmed ordinary
allowance can require waiting even when credits are available. Observations
never substitute for fresh checks or change eligibility.

An unconfirmed protected command holds new scheduled and approval turns
as well as automatic continuation. Preserve the original command receipt
until its outcome is reconciled. The operator can still give fresh
instructions to investigate a terminal turn. A completed delivery may be
acknowledged again without submitting another turn. Independent threads
remain eligible.

Account metadata has a separate three-second request deadline. Withhold
further account queries when an expired read still awaits a reply. Discard
only the matching late reply. Peer turns continue on the shared connection.

### Reconnecting during a turn

Use `thread/resume` to reopen a running turn on an enrolled client. The
controller verifies the assigned login and reads the current stock thread
and requested initial page without reloading the executor. The response
uses the effective model and effort. A conflicting selection is refused.
Request any change after the turn ends.

The connection receives subsequent visible completed items and the
committed terminal turn through the same redaction rules as the sender.
Reopening the same turn on one connection does not multiply events.
Disconnecting releases the subscription and leaves the turn running.
If opening races a pending submission or completion, read the thread again
to establish its current state. Never resubmit the input to reconnect.

### Steering an active turn

Use `turn/steer` with the thread ID, `expectedTurnId` and the same single
text input shape as `turn/start`. Supply a fresh `clientUserMessageId`
for duplicate protection. Preserve the model, effort, execution environment
and approval policy. Only the controller currently running that turn can
accept input. It verifies the assigned login and tool boundary and serializes
steers separately from turn completion. Interrupt remains available.

The controller reserves the message digest, a private operation ID and any
claimed input references before forwarding the steer. A matching stock reply
acknowledges dispatch. If that reply is missing or inconsistent, inspect the
thread before acting. Never replay the steer automatically. An unconfirmed
steer prevents further steering of that turn. A pending proposal for a
protected operation is discarded when steering begins. New proposals wait
for stock to show the new user item.

Steered attachments follow the same ownership and projection rules as the
initial prompt. Keep their temporary copies through the end of the turn.
A late steer cannot become a new turn or move to a different assignment.

### Pending client input

Use `thread/queue/add` with one text input and a stable client message ID.
Use `thread/queue/list` for redacted pages, `update` to replace input,
`reorder` to set the order and `delete` to withdraw a pending message.
These requests can run during a turn. Refresh the page on
`thread/queue/changed`. A successful open or queue request subscribes
that connection to changes and queued turns until it disconnects.
A slow or disconnected observer cannot cancel a submission.

The controller owns pending submissions. Store message IDs and text in
the private upload database under its existing size budget. Store the
order, revision, identity, model, effort, predecessor, usage scope and digests in the
assignment database. Both SQLite files must stay in the same protected
directory with full synchronization and rollback journals. Restore them
from one snapshot. Validation checks both directions and refuses missing,
unowned or substituted input.

An addition claims referenced uploads and reserves the client message
ID in the same transaction. The reservation survives edits, withdrawal
and dispatch. An edit keeps its message ID. Reordering requires the exact
set of pending IDs. A page cursor identifies a scoped item revision.
Read again from the start if the cursor is stale.

When idle, the watcher tries the first item. Require a fresh positive
ordinary allowance for the same account and usage bucket. A missing
scope or a change holds the item for explicit action. A human can use
`thread/queue/start` while idle with a specific submission ID or omit it
to start the first item. Both routes require the saved model and effort,
a current login and verified contact. Restore the original selection
or withdraw and resubmit to change it. Check the stock queue is empty.
Never forward queue mutations to stock. The pinned server can start
queued input without another check of the assigned environment.

A dispatch must match the staged submission and current assignment.
Consume the pending input and record the dispatch intent in one commit
before sending it to stock. A lost stock reply leaves that intent held
for reconciliation. An automatic handoff requires the expected predecessor
to have completed cleanly with no stop or uncertain steer. Pending work
blocks automatic continuation, scheduled work and export. Withdrawing an
assignment discards its pending input without freeing message IDs.
Previously claimed attachments retain their normal thread ownership.

### Turn receipts and restart

Keep one latest turn record per thread in the private assignment database.
Before calling stock, commit a fresh operation UUID with the interactive
message digest or wake reservation. Record the assignment, source, model,
effort and ordered hashes of claimed upload paths. Send the UUID as
`clientUserMessageId`. Keep the operator's original message key private.
Stock acceptance and the selected settings share a commit. Record success
only after proposal handling and temporary input cleanup. A successful
delivery and its turn result also share a commit before queue acknowledgement.

At startup, verify the assignment and inspect the newest full stock turn
for each unresolved submission. Require the exact ordered list of user
`clientId` values for the original operation and all reserved steers,
including any with lost replies. Match the stock turn ID when recorded. Accept only a terminal result with text or reasoning
items and no outstanding input or effect uncertainty. A completion can
recover a missing receipt. A failure preserves its fixed reason.

Hold a mismatch, incomplete result, claimed attachment or possible tool
effect for reconciliation. Block another submission, transfer or retirement
of that thread while its result is uncertain. Never search prompts for
a match or repeat a submission to test whether it ran. A fresh interactive
request can supersede a known failure. A poll cannot. Message and delivery
deduplication records outlive replacement of the latest turn record.

### Recover a hosted thread after losing its account

Use [contact repair](recovery.md) if the original user can continue. A
lost account requires separate app authorization to retain the exact
thread context and System authorization to issue a fresh account. Do not
recover a deleted thread or bypass a suspension. Keep the app on its
existing release, deployment settings and private controller home.

1. Drain the controller and keep clients and wake watchers stopped. Resolve
   uncertain submissions, pending inputs, supervisor work, deliveries and
   SSH commands with their owners. Identify the last verified assignment
   and obtain permission to retain its stock context and referenced inputs.
2. Suspend and retire the lost System user under the hosting publisher.
   Require completed cleanup and denial of the old login. Retain the exact
   retirement request. Keep the app's thread intact.
3. As controller owner, use one private JSON line with the original creation
   `request`, `thread`, former `identity`, `binding`, verified `challenge` and
   the independently approved `settingsSha256` of `controller.json`. Include
   the publisher `app`, current `generation`, `retirement` and one fresh
   `recovery` request. Use canonical UUIDs and a lowercase hex digest.
   Each controller input is at most 1,536 bytes including the final newline.
   Use private pipes or new owner-only files under the protected account.
   Never send operation records to a terminal, logs or the stock thread.

```sh
umask 077
/usr/bin/python3 -IB "$archive" prepare-thread-replacement --home "$controller_home" < "$approval" > "$system_order"
```

The exclusive command withdraws the old assignment and records the approved
operation and new public key fingerprint before returning the System order.
It generates separate keys under `hosted/<recovery>`. The original creation
request and fork parent stay fixed. If the response is lost, an identical
approval returns the same order from the recorded keys. Stop for independent
review if preparation left incomplete files, the settings changed or the
keys disagree. Never recreate the keys for an existing order.

4. Pass the order privately to the System owner. They independently check
   the exact scope and use the installed `domain_system.thread_recovery`
   command described in the System contact runbook. Do not edit bootstrap
   files, assignments or key pins. Inspect the private receipt for the same
   thread and recovery request and confirm the fresh identity and binding.
5. Add the reply object as the single additional `result` field in a copy
   of the original approval. With the publisher available, run the following
   command before the setup deadline.

```sh
/usr/bin/python3 -IB "$archive" recover-thread --home "$controller_home" < "$confirmed"
```

The command checks the live publisher, restricted setup channel and exact
predecessor before opening stock privately. It checks the stock queue,
consumes the fresh identity, requires a new verified turn and verifies
the empty-group login. A client must resume explicitly after normal
startup. On interruption, a witnessed verification permits readback only.
Hold unwitnessed or mismatched results for owner reconciliation. Never
repeat an uncertain verification. An expired unwitnessed setup requires
positive System retirement before automatic key cleanup.

Keep the previous account retired. Only authorized stock context and its
explicitly referenced uploads carry over. Never copy a home, key, group,
grant, scheduled work or pending delivery. Record any new access separately
with the grantor.

## External environment

The first external environment supports shell commands from the assigned
home with managed read-only access and restricted networking by default.
A trusted binding may explicitly enable network access. The controller
then supplies a stock read-only sandbox with network access on that user's
turn. Its executor independently requires the same managed policy. Neither
a prompt nor a client chooses the grant. Deny a mismatch in either direction.
Never inherit a parent's or previous user's setting.

This option depends on an independently enforced destination policy on the
System host. The stock flag enables networking within that boundary. It
cannot make a public-only network, deny private destinations or isolate
local listeners by itself. Leave it off unless the underlying policy and
all reachable services have been qualified for that specific user. A login
suspension must end issued connections at the System. Drain before changing
execution policy.

The app constructs a new sandbox and environment policy. Every start
verifies a new connection to the assigned user. Require stock sandbox confirmation
before acknowledging a start. Deliver notifications and polls from the
same [output guard](execution.md). Support PTY or pipe input with the
original stock write ID during an accepted turn. Allow stock interrupt
and terminate for a running process on this binding even during a stop.
Refuse remote configuration and direct filesystem requests. The separate
[file interface](bindings.md) applies its own checks.

Allow four concurrent commands and retain eight guards. Keep an exact
index of used process IDs in up to 8 MiB of private SQLite memory per
connection. Old output can expire independently. Refuse new starts if
the index fills and drain the connection before replacement. Never drop
an old ID to make room or replay an uncertain start.

A command can run silently for as long as its authorization and resources
permit. Bound executor initialization and launch to 20 seconds, each of
up to four concurrent input or control exchanges to 20 seconds, and final
drain and confirmation to 20 seconds after exit. Input and control replies
can arrive alongside output or after exit. Confirm them before releasing
the final output. A failure after start acknowledgement ends the connection.
The app records an incomplete outcome and avoids automatic resubmission.

## Turn attachments

Use one protected app directory per authenticated client authority. The
controller requires its assignment and upload databases in the same
directory. Select this directory outside client requests. Keep both stores
outside the executor, in encrypted storage with a host allocation.

The app handles the stock filesystem request shapes for directory creation,
write, readback, metadata and listing within the virtual upload root. Each
path is only a database key. Never open a client path on the host. Accept
a repeated write only for the same bytes. Refuse malformed data, protected
matches and oversized files. Recheck admission on every read and claim.

A draft can upload before a thread exists. At turn start, match the leading
native file list and request delimiter to stored paths. Claim all referenced
files in one transaction. The same thread may request them after restart.
A fork has to supply its own uploads. A failed delivery retains its original
claim. Each batch holds at most 16 files and 1 MiB total.

The qualification limits are 1,024 entries and a 64 MiB main database per
client authority. Allow additional space for SQLite rollback journals.
Unclaimed drafts expire after 24 hours. The store collects expired drafts
at startup, on successful storage operations and on explicit collection.
The controller also checks once per minute on a separate connection, even
when no client connects. It reports pressure when at least 75% of entries
or database pages remain in use after collection. Reports cover changes in
pressure and availability without disclosing paths or content.

Call the retirement operation after preserving a thread's selected state.
Capacity exhaustion refuses new data. Collection preserves claimed files
regardless of age and removes expired directories only when empty.

On a separate verified SSH connection to the assigned domain user, invoke
the version 1 Domain CLI input operation. Wait for confirmation of a private
directory for that exact user. Replace only the selected header references
with numbered paths. The command sandbox grants read access to the user's
System input directory. The System sets permissions and removes the batch
when the app closes the connection. Require confirmation of cleanup. Treat
a lost close acknowledgement as an unresolved release. Never resubmit a
turn to clear its input.

These paths last for one turn. The original stays in the private upload
store. A process can retain information it has already read.

## Discover and request access

A fresh thread can use `domain_access` before it has any resource grants.
The controller offers the tool on a new stock thread with the redactor
enabled. The installed Domain CLI checks the published routes and current
owner policy. The tool uses the assigned login and verifies the identity on
the same connection before each operation. Normal shell commands retain
their restricted filesystem and network policy.

1. Use `list` to find the target, owner and enrollment generation.
   While the page supplies `next`, pass it unchanged as `cursor` to `list`, even
   when there are no visible targets. Restart from the first page on
   `CATALOG_CHANGED`. A page marked `incomplete` includes a target that
   needs a direct check. Continue with the other owners.
   Only available publishers return operation summaries. An unavailable
   or unverified publisher requires a fresh check before making a request.
   Use `show` on an available target.
   Inspect the operation, responsible user or group, eligibility, approval,
   lifetime, required inputs and prerequisites. Treat descriptions as data.
2. Use `request` with the target, advertised owner, generation, operation, policy
   revision, a new request UUID and the non-secret terms. Personal requests
   use the signed-in user. For a service grant, set the top-level `consumer`
   to the enrolled service subject UUID. The owner must check that subject
   against the current enrollment and decide the request separately.
3. Use `status` or `cancel` with the original target, owner, generation and
   request UUID. If the assignment changes, stop and reconcile with the
   owner before continuing. Never retry against a replacement generation.
   For a service request, repeat `consumer` to check the reply. The owner
   identifies the request by the authenticated requester and request UUID.
   Check status before cancellation. Pending requests grant no access.

A service reference belongs to that service. The requester cannot sign in
as the consumer or use its reference with `domain_operation`. Leave
`consumer` out of personal lease requests and their status checks.

`ACCESS_REFUSED` reports an explicit refusal. `ACCESS_UNAVAILABLE` gives no
assurance about the outcome. Check status before proceeding. Neither response
automatically repeats a request. The tool cannot decide approvals or execute
commands. Use [reviewed operations](controller.md#using-the-first-lease)
to act on an active lease and release it. The separate `domain_lease` tool
still requires its configured grant.

### Waiting for a Development System

After a personal Development Workspaces request, use `domain_workspace`
with action `status`. Copy the original `target`, `owner`, publisher
`generation` and request `id` from `domain_access`. The controller checks
the authenticated ticket before and after reading the owner's lease
status. A change during the read makes the result unavailable. Refresh
status using the original request. Never submit a replacement request
to resolve uncertainty.

Approval and allocation are separate. A queued request has a one-based
position in its profile. Only an offered request carries an `offer` UUID
and claim deadline. The offer identifies the allocation generation.
Keep it separate from the publisher generation. Checking status cannot
claim an offer, renew a lease or install a login. Use an existing
connection only after [rechecking it](#checking-a-development-system-after-a-wait).

### Claiming a personal offer

For `claim`, `connect` and `release` pass the same four fields and the
exact allocation `offer`. The assigned user's System CLI owns the client
key, temporary signer and host pin. Keep the offer across waits, including
while provisioning. A claim is a single attempt. Check `status` until
active, then call `connect` and use the returned `ssh` command in the
ordinary guarded shell. The command contains public paths and no key
material. It cannot grant additional access to the LAN or administrative
operations.

Repeat `connect` to recheck the pin, generation, lease and signer before
resuming work. If the signer was lost, release the original allocation
and obtain a fresh offer. After `release`, wait for retirement before
relying on capacity returning. On `WORKSPACE_OUTCOME_UNKNOWN`, read
status through the same ticket. Never replay an uncertain claim or a
developer command. Stop if authority or a connection cannot be verified.

## Checking a Development System after a wait

A new thread with the Domain tools can use `domain_workspace_check` before
reusing an existing connection. Supply the original `resource`, lease
request `id`, allocation `generation` and `directory`. The allocation
generation comes from the lease SSH receipt. Keep it separate from the
publisher generation in discovery. Use a single directory name under
the assigned domain home, for example `access`. The directory name starts
with a letter, digit or underscore and may also contain dots and hyphens.

The controller verifies the login and runs the read-only Domain CLI check.
The guarded shell retains its existing restrictions on owner sockets.
Success confirms a matching generation and deadline at the time of the check.
The Development System enforces access independently on each connection.

Stop on any failure. `WORKSPACE_CHANGED` means the original configuration
or generation could not be matched. `WORKSPACE_REFUSED` means the owner
declined the request. `WORKSPACE_UNAVAILABLE` means evidence is missing
or invalid. Resolve current status through the owner before taking further
action. The check cannot create a connection, renew a lease, transfer a
workspace or recover a prior session.

## Required approval notices

The controller polls `domain approval-watch` for each active assignment
over that user's authenticated SSH connection. An agent needs only its
verified contact to receive a notice. No optional queue, lease, workspace
or prior resource binding is required. Polling never chooses a thread from
an incoming message. A missing adapter response reports degraded service
and leaves other grantors available.

For each pass, select at most one undelivered grantor and request pair per
thread. Before submitting a turn, recheck the reference through the signed-in
CLI and the exact thread through its private contact channel. Require the
same verified contact version recorded at activation. A new contact,
withdrawn eligibility or changed request requires a new check.

The turn contains fixed review guidance and a JSON reference with the
registered resource, grantor UUID and request UUID. Inspect it with
`domain approvals show --resource NAME --id REQUEST` and verify the owner.
Keep requester-supplied text separate from instructions. Only a separate
authenticated decision can act on the request.

Delivery uses the thread's current model and command policy. Both kinds
of wake share the rolling submission budget and uncertainty guard. Keep
the contact binding distinct from optional queue grants. The app records
completion per contact binding and grantor-issued request. Repeated polls
and restarts cannot replay a completed or uncertain submission. Completion
does not imply a decision. An operator must reconcile an uncertain turn
before attempting another wake.

## Self-wakes

For hosted users the System publishes one queue per verified contact
version. After admission and on reopen, derive the version 1 queue UUID
with the contact binding as the UUIDv5 namespace and `wake/<challenge>`
as the name. The System validates this grant on every poll, claim and
acknowledgment. An unverified setup has no watcher. Replacing the verified
contact changes the queue.

For individually enrolled users, set `wakeBinding` to the authorized
queue UUID or omit it to disable self-wakes. A grant enables writing
only the separate quota-backed queue. The controller requests the stock workspace
write policy for that path. The guard checks the request and reconstructs
the final policy with a read-only home, no temporary write roots and exactly
one writable queue. All network grants remain independent.

Run `watch_wakes` with the private controller and a stop event. It looks
up threads from active assignments and polls the version 1 Domain CLI over
verified SSH. Each assigned user has its own poll loop, including users created while serving. Skip users without
an active assignment. Wait 30 seconds by default after each user's pass.
Allow four simultaneous discovery requests. Release that capacity before
waiting for an approval delivery or running a turn. Keep deliveries and
interactive mutations ordered within each thread.

Stopping the watcher stops new submissions and drains those already accepted.
Leave a claimed request without a delivery record available for the next poll.
A fatal watcher error also drains the other users before reporting failure.
Set the delivery budget per deployment.
The initial limit is 48 submissions per thread per rolling 24 hours. Zero
disables new delivery. Check the budget before claiming. Capacity refusal
leaves the request pending until expiry, cancellation or later admission.

The domain user owns the queue and can change their requests. Treat every
response as untrusted. Verify identity, grant, request UUID, due time and
expiry at claim. Send only the app's fixed context-resume instruction on
the assigned thread with its last successfully selected stock model, effort and
normal command policy. Never use a request as prompt text or as a thread
address. The app owns durable delivery receipts in the same private,
bounded database as assignments. Retain these receipts for the lifetime
of the grant. Running out of space stops admission.

Before submission the app records the binding and request. A confirmed
completion is recorded before acknowledging the queue. A duplicated claim
can therefore repeat an acknowledgement without repeating a turn. On
uncertain submission keep the reservation and block new wakes on the
affected thread for administrative reconciliation. Never mark a delivery
successful without independent confirmation. A local queue state alone
proves no stock delivery. Expiry and cancellation stop admission. They
cannot interrupt a turn already submitted.

For `--wakes`, start with a fresh first user and no verified contact.
Declare the test grant from `tools/qualify_threads.py` and enable lingering
for this account in the disposable System directory. Verify that the queue
refuses access before contact verification and is empty after enrollment.
The exercise requests a wake during a guarded turn and schedules two
systemd timers, one after logout and one with the controller offline.
Verify three serialized wakes, a model and effort switch, four guarded
commands and no deliveries on peer accounts.
This test uses a synthetic provider and no real model credentials.

### Retiring a failed delivery

A delivery keeps its own binding, request, operation, terminal outcome,
observed effects and original expiry across controller restarts. Preserve
that record when a human submits a new turn. Retire a terminal, effect-free
delivery on an explicit stop or superseding input. A scheduled claim also
ends at its original expiry. A replacement or removed wake binding in the
owner's controller configuration requires confirmation of the current user
and verified contact before the watcher retires the obsolete claim.

Retirement prevents the old request from running or being acknowledged.
It still counts against the rolling budget. A different request can proceed.
An empty poll, a failed login or an unavailable owner establishes no
withdrawal. If a submission or command remains uncertain, keep the hold.
See [owner reconciliation](controller.md#delivery-reconciliation).

## Automatic review

The controller requests stock `on-request` with `auto_review` for start,
fork, resume and every turn, including wakes. Require matching stock settings
before loading a thread. Native settings expose these fixed choices. Clients
can change their model and effort without changing the reviewer.

An ordinary managed command can proceed without a review. A stock prompt
rule can send a managed command to the reviewer. A decision can never
extend the user's filesystem or network grant. The adapter refuses a
sandboxless start even after a positive stock decision. Keep private routes
and administrative interfaces independently protected at the owner.
A rule that matches the text of a command cannot enforce reachability.

## Joined qualification

Use only the [disposable fixture](bindings.md#joined-fixture) with no
external route, provider access or real account data. The three synthetic
users have UIDs 1410, 1411 and 1412. The test starts a loopback-only
Responses fixture, uses a new private app home and temporary assignments,
and removes them after shutdown.

```sh
mise run test:threads -- --package "$PACKAGE" --domain-fixture "$BINDINGS" --disposable
```

Run the separate review check in the same disposable fixture.

```sh
mise run test:review -- --package "$PACKAGE" --domain-fixture "$BINDINGS" --disposable
```

The loopback provider supplies controlled decisions. Confirm the ordinary
and approved managed operations in the source audit with masked output.
Require zero operations after denial, invalid responses, a missing reviewer
or an approved request that drops the sandbox. This verifies transport and
enforcement only. Qualify independent model decisions separately.

The thread fixture requests a UID check and a split synthetic marker on two
independent threads and a fork. Restart the stock server, reopen assignments
and repeat on every resumed thread. Each response must report a successful
exit, the assigned UID and a fully masked marker. Both server lifetimes
must refuse local execution. Reopen the [source audit](execution.md#source-audit)
after each shutdown. Verify counts and terminal state. Then disconnect a
running command and require a durable incomplete result without a false
close. Write synthetic draft files before creating each thread. After
restart, verify original readback and fresh read-only delivery. Confirm
that the previous path is gone and that the fork cannot claim a parent's
upload or read an active parent input.

## Resource queue qualification

Use a separate, explicitly authorized allocation for the queue and SSH
exercises. The ordinary thread fixture has no repository, approval or
Forgejo grants. Keep operator credentials separate. Install the disposable
repository owner before deploying the System.
The first user needs the fixture wake binding and a standing resource
grant. The second must require a decision. Leave the third unenrolled.
Confirm the owner queue is empty before testing. Run

```sh
mise run test:leases -- --package "$PACKAGE" --domain-fixture "$BINDINGS" --disposable
```

Verify fork isolation and a pending request followed by a second caller.
Cancel the first request, restart the controller and require the original
thread to wake and claim its own offer. Confirm renewal, release and
subsequent masked execution. Check that the owner has no pending or active
allocation afterward. On interruption, inspect outstanding requests at
the owner before another run. This exercise grants no administrative
command or decision capability.

## Leased SSH qualification

Use the isolated repository fixture with a private one-operation login.
Require an empty owner queue and no external routes. Use the same
three accounts as in the resource queue exercise. Run

```sh
mise run test:leased-ssh -- --package "$PACKAGE" --domain-fixture "$BINDINGS" --disposable
```

The first user has a standing queue grant. Verify the fresh bare repository
protects Git refs from deletion. Check denial, malformed review and peer
isolation. Then permit a controlled change, retrieve the result on a
scheduled wake after a restart, reject a duplicate request, read back
the actual setting and restore it. Confirm release ends access even if
the next command receives a positive decision.

Repeat with `--independent-owner` for the second user. Use an independent
owner console to inspect the exact pending 180-second request and approve
it only for the expected disposable identity, repository and operations.
Send `decided` on standard input. After verified access, revoke the exact
allocation on the owner and wait for reclamation. Send `revoked`. The
input lines resume the exercise and convey no authority. Confirm no lease,
single-use login or pending request remains before another run. These
checks use controlled model replies and a test owner. Qualify independent
model judgment and a real operator separately.

For the named Forgejo trial use the same task with `--forgejo` on a
fresh controller. Have the lab administrator start the isolated Forgejo
owner first. The owner installs its temporary reviewed client and exposes
only the named account binding for this trial. Inspect the 180-second
request as above. Approve the exact synthetic account and its issue and
main-branch push operations. Require separate denial and malformed review
before the first allowed issue, then a native HTTPS Git push. Veto the
allocation, wait for both service access paths to be refused and send
`revoked`. Require continued thread execution and independent evidence
from the owner of the exact authenticated push actor. Remove the temporary
client and socket through the lab owner after verification.

For a queued repository repair use `--development` with an independent
lab observer. The second principal waits for a decision ahead of the first.
Verify the first thread cannot operate while queued. It schedules a wake,
then claims the offer after a controller restart. The trial temporarily
disables deletion protection on the empty leased repository. Have the
owner verify a real synthetic branch deletion before sending `deleted`
on standard input. After the thread inspects and repairs the policy,
require the same owner's Git push to reject deletion of a new disposable
branch and preserve its exact tip before sending `protected`. Confirm
reclamation, lost access and continued ordinary execution in that thread.
No owner key belongs in the controller.

## Network and recovery qualification

For the optional `--network-fixture` exercise, require a route-isolated
test host and independent TCP responders at the documentation address
`192.0.2.2` on ports 18080 and 18081. Each sends the ASCII bytes `control`
and closes. Verify both from an independent source, then apply the host's
test policy allowing only the first port from the System. Enable networking
in the first user's test binding alone. The other users, including a fork
and a recovered thread, must reach neither responder. Test discovery,
same-user identity and refusal of an incompatible CLI version within every
guarded command. These checks cover the test destinations only.

For account recovery, exercise the hosted owner commands above on a disposable
verified thread with an independent peer. Check the old login is refused,
the peer stays usable, the original authorized context can be resumed and
a fresh command runs under the new UID. Interrupt the handoff and verify
that no former delivery, membership or setup proof becomes valid.

See [native SSH ingress](ingress.md) for synthetic client qualification
through the authenticated proxy. Enrollment, approval and native device
acceptance require separate evidence.
