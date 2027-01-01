# Controller recovery

Use the same clean trusted commit, target and locked WebSocket wheel as
[deployment](deployment.md). Operational snapshots preserve the complete
durable controller state including its configuration, owner secrets, stock
state and controller databases. [Single-thread archives](thread-archive.md)
have a separate lifecycle. The host owns the account, isolated filesystem,
runtime path, protected stock package, restic binary and listener. The app
owner maintains the bindings, recovery selection and service readiness.

## Prepare independent storage

Keep an independent copy of the deployed commit, wheel and protected
packages, with access to the storage and repository password under
separate custody. Provision an existing dedicated restic repository on
S3 with path-style access at `<endpoint>/<bucket>/<domain>/<subject>`.
Give its writer read and write access there, listing on that dedicated
bucket and deletion only for locks. The separate recovery reader needs
read and list access plus lock creation and removal. Restrict pruning
and rotation separately. Test access before relying on the backups.

Under the app user's `~/.local/share/domain-agent-server-recovery`, create a
private `scratch` directory and supply `grant/access-key`, `grant/secret-key`,
`password` and `storage.toml`. Use real paths, directories mode 0700 and
single-link files mode 0600. Supply a random password of at least 32
printable non-space ASCII characters. Configure the following TOML fields.

| Field | Meaning |
| --- | --- |
| `domain`, `subject` | Verified domain name and 32 lowercase hex digits of the registered participant ID |
| `endpoint`, `bucket` | HTTPS endpoint and dedicated bucket |
| `lab` | False, with true reserved for isolated loopback qualification |
| `timeout` | Positive seconds per restic command, up to 86,400 |
| `restic_sha256` | Approved digest of the protected /usr/local/bin/restic |

Keep all recovery inputs outside the controller home. Allow sufficient
bounded private space for the export, temporary files and a full restore.
The SSH task ends after two hours. Size operations to fit that budget.

## Back up and inspect

Use an absolute fresh catalog path in a private directory. For routine
backup leave an active controller running. The host needs a user manager
with the cgroup v2 freezer and a private local scratch filesystem fast
enough to copy the bounded controller home within ten seconds.

```sh
mise run backup -- --target "$TARGET" --wheel "$WHEEL" --catalog "$CATALOG"
mise run snapshots -- --target "$TARGET" --wheel "$WHEEL"
```

The release builder packages the maintenance group independently of the
controller. The recovery library checks storage settings, runs the program
over SSH and protects catalogs. The controller owns the
administrative lock, checkpoint, private inputs and readiness checks. Only an
exact recognized refusal returns its category. Reconcile the service and
catalog before retrying an unconfirmed operation.

The administrative lock serializes deployment, backup and restore.
For an active controller the user manager freezes the service and its
children, copies the private home locally and thaws the service on exit,
including copy failure or loss of the SSH caller. Start and stop each
have a five-second timeout. The copy has a ten-second runtime limit.
The operation checks the same running invocation before and after the
checkpoint. It validates the staged inputs, file types, ownership and
paired databases after thaw, before any upload. An open controller
rollback journal, an incomplete copy or a changed service fails the
checkpoint. The running stock process creates temporary command links.
Omit only its recognized launch directory with three exact links to the
configured executable and an empty lock file. Refuse any other link. Check service health and the catalog after an uncertain
reply. Never use a checkpoint as proof that an external effect completed.

Reserve `--drain` for a planned stop of a verified idle controller.
Draining can wait for ongoing work even after the caller times out.
A stopped controller stays stopped. Its directory lock excludes
concurrent offline changes. Protect the returned
catalog and its SHA256 digest independently in the participant recovery
publication. A listing reports IDs, UTC times and revisions. A listing
alone does not authorize recovery.

Deployment also installs the same standalone maintenance program at
`~/.local/lib/domain-agent-server/<revision>-maintenance.pyz`. Owner jobs can run
it with `/usr/bin/python3 -ISB` and `backup` or `snapshots`.
Capture stdout privately as the exact catalog, check exit status and
preserve its digest. The program needs no repository or development tools.

## Restore a selected state

Use a fresh account with independent storage credentials. Verify the
approved catalog artifact and its digest. Select the matching deployed
commit and wheel. Omit `--snapshot` for the unique newest entry. All
three administrative tasks accept `--ssh-config PATH`.

```sh
mise run restore -- --target "$TARGET" --wheel "$WHEEL" --catalog "$CATALOG" --sha256 "$DIGEST" --snapshot "$ID"
```

Restore verifies the current selection twice and validates a fresh copy
before publishing the private `restored` directory under the recovery
root. It refuses an existing destination. No service starts and no access
is granted. Preserve the staged result until the responsible administrator
has verified the recovery point, reconciled later retirements, uncertain
operations and wake deliveries with their owners, and confirmed or
replaced all private settings, login keys and binding credentials. Historical
grants cannot establish current authority. Do not replay uncertain work.

Check the full table inventory before opening the recovered controller for
writes. Preserve [turn records](threads.md#turn-receipts-and-restart),
continuation and interruption state, hosted repairs and replacements, pending
approval notices, preferences and audit finalization. A missing table can
otherwise reopen empty. A stored notice only prioritizes a fresh authenticated
review query. Reconcile current duties and prior dispatch with the owners.
A matching stock result can settle an incomplete text turn after startup.
Keep externally visible effects and uncertain input cleanup on hold until
the responsible owners reconcile them. Do not initialize a missing table
to make an incomplete recovery point pass validation.

## Install on a replacement account

Fence the previous writer first. Confirm the snapshot is safe to resume
after reconciling retirements, uncertain work and deliveries. Verify the
restored stock settings, redaction rules, credentials and bindings against
current authority. If changes beyond the controller settings are necessary,
keep the recovery inert until the responsible owners resolve them.

Provision the approved current `controller.json` under the replacement
account's private `~/.local/share/domain-agent-server-recovery` directory as a
single-link file with mode 0600. Obtain its SHA256 from the current
trusted configuration. Select the exact reconciled snapshot explicitly.

```sh
mise run restore -- --target "$TARGET" --wheel "$WHEEL" \
  --catalog "$CATALOG" --sha256 "$DIGEST" --snapshot "$ID" \
  --install-reconciled "$SETTINGS_SHA256"
```

This command reads the verified snapshot afresh. It leaves any inspection
copy untouched. It checks the pinned current settings with the selected
controller, removes historical execution policy and publishes a stopped
home on the same filesystem. It requires a vacant home and no installed
controller unit. It cannot establish remote fencing on your behalf.
Reconcile an interrupted installation before proceeding. Never repeat
an uncertain operation.

Run [preflight, deployment and live verification](deployment.md#run).
Deployment regenerates the execution policy. Confirm the native client and
the expected application state before returning the service to use.
Retire the temporary inspection copy and recovery access under owner
control once verification is complete.

If interrupted, inspect service status and reconcile the catalog and
private staging before proceeding. An upload can complete after the
caller loses its reply. Do not repeat an uncertain operation. If a drain
was interrupted, independently verify shutdown, selected release and
state before resuming service.

### Restore a hosted System assignment

System recovery invalidates contact proofs. A replacement may also have a
new SSH host key. Updating controller settings alone leaves existing hosted
users unavailable. Never edit the per-thread known hosts files, creation
fingerprints or assignment database by hand.

Keep the previous writers fenced. Reconcile changes since both snapshots
with the owners. Confirm that each selected user, creation request, app,
thread, binding and credential pair still belongs together. Restore the
System with the current publisher authorization and restricted setup route.
Independently verify the new System host key. Install the reconciled
controller state with the approved settings as above. Keep client access
closed and the controller service stopped. Verify the release and run
`prepare` under the controller account to bind the settings and generate
the execution policy. The hosting publisher must be available.

For each continuing assignment supply one owner-only JSON line on stdin.
Use the canonical UUIDs `request`, `thread`, `identity`, `binding` and
`challenge` from the reconciled assignment. The last field identifies the
previous verification. Include `settingsSha256`, the independently approved
lowercase SHA256 of the replacement `controller.json`. Keep the record
private. Select the verified controller archive and absolute home path.

```sh
/usr/bin/python3 -IB "$archive" hosted-recovery-status --home "$controller_home" < "$private_request"
/usr/bin/python3 -IB "$archive" recover-hosted --home "$controller_home" < "$private_request"
```

The status command takes the exclusive controller lock without starting
stock or contacting the System. Interpret its result before continuing.

| Status | Owner action |
| --- | --- |
| `eligible` | Confirm the old assignment and the loss of its contact route before starting. |
| `fenced` | Check the destination and publisher. The same approved operation can continue before submitting a proof. |
| `unconfirmed` | Stop. Reconcile the uncertain turn and contact externally. Never submit a second proof. |
| `witnessed` | The same operation can check the existing acknowledgment without another turn. |

A refusal requires reconciliation. It can also indicate a superseded
approval after a successful repair. Do not change the request to force it
through. Resolve pending work, deliveries and uncertain commands separately.
Only a matching live publisher assignment and pending System route permit
a new tool-free verification turn. Recovery checks the exact thread, fresh
contact, login and publisher again before committing the new fingerprint.
The action opens no client listener or wake watcher. Repeat independently
for each fork. After `Hosted contact verified`, deploy normally and verify
that the original thread resumes under its original identity.
