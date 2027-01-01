# Thread archive qualification

The application administrator selects a conversation for an authenticated
owner under the policy of one controller. The assignment database and
private stock home belong to that one authority. A thread ID alone confers
no permission. The administrator supplies the authorized original creation
request, thread and current dedicated identity together. A client, agent
or wake cannot invoke this operation.

## Selection

Drain the controller. Keep its listener, environment policy, current redactor,
identity list and verified stock package under operator control. Supply
`authorized` as the frozen set of identities in the verified controller
settings. Administrative reads use stock with local execution disabled
and no registered executors.
Use the administrative Python environment from the reviewed revision.
The `tools.thread_archive.archive` operation holds the controller's exclusive
lock before opening private stock. Check the expected active assignment
before selection and again after reading. Refuse an outstanding wake
delivery, uncertain SSH command, inherited fork, active turn or incomplete
history. Forks require a separate decision about inherited content.

Supply the authorized deployment inputs and recipient from independent
custody. Use a fresh destination in a private, quota-limited encrypted
directory outside the app home. The administrator exclusively controls
this directory. Allow room for the selection and encrypted output together.
Unfinished temporary state and partial results require review after a crash.

The portable selection contains the following files.

- `conversation.jsonl` has one chronological entry per turn. Only client
  message text, author role, turn number and status are included. The
  current redaction rules apply again, including temporary input paths.
  These rules cover enrolled literals. They cannot classify arbitrary
  information a user has put in a conversation.
- `attachments.json` lists thread-owned uploads by display name, generated
  file path, byte length and SHA-256. `files/` holds original admitted
  bytes. Include all files claimed by this thread, even if their delivery
  was interrupted. A newly protected file or name blocks the entire export.
  Drafts and every other thread's files stay out.
- `README.txt` explains the format. Treat the contents as untrusted data.
  The export provides no command execution, wake, grant or import path.

Use the stock frame limit, 16 turns per page, at most 65,536 turns and
64 MiB of message records. The upload store's count and size limits
also apply. Refuse overflow, inconsistent cursors or changed metadata.
A refusal cannot authorize deletion. Never substitute a partial export.

The output directory contains only `archive.age` and a private `record`.
Move the record into trusted custody independently of ciphertext storage.
Use the shared archive verifier for independent extraction. The owner
chooses the retention deadline. Workspace retention does not apply here.
Creating an archive leaves assignments, uploads, bindings and stock data
in place. Account retirement and grant withdrawal require separate actions.

## Disposable test

Use a fresh offline KVM guest with no swap, the locked dependencies, the
pinned protected stock package, age, zstd and a test-only public recipient.
The output parent must already be a private directory. Run as the disposable
non-root owner.

```sh
mise run test:archive -- --disposable --package "$PACKAGE" --age "$AGE" \
  --recipient "$RECIPIENT" --output "$OUTPUT"
```

The fixture creates two assignments and uses a loopback synthetic provider.
It stops the provider before selection. It checks concurrent controller
refusal, mismatched authorization and newly protected file refusal. It
exports a 17-turn selection and removes the disposable app home. Under
a separate reader, verify the record, extract the archive without stock
or the provider and check every turn, the masked marker and the single
original three-byte attachment. Refuse tampering and a different key.
No operator home or session is an input to this test.

## Retire a preserved thread

The administrator coordinates two separate owners. Authenticate the
request outside the client channel and keep the app drained. The archive
owner must keep a durable copy and a separately trusted record. Require
the reader to retrieve the exact copy, verify its receipt, decrypt and
extract it under separate custody. Use `tools.thread_retirement.recover`
on a private bounded volume. Return the resulting inventory SHA-256 and
record over an authenticated administrative channel. A checksum computed
by a thread or supplied through a client request is insufficient.

Keep the controller and its wake watcher stopped during withdrawal.
Remove the selected identity from the protected `users` list in
`controller.json`. Prepare and verify the new settings and derive `authorized`
again before retirement. The selected identity must be absent. Preserve
the assignment and claimed uploads for the retirement check. Keep the
remaining users and their credentials unchanged.

The System and affected resource owners independently revoke the login,
wake grant, scheduled work and resource access. Confirm closure with each
owner. Test login denial separately from a peer login. Multiple failed
logins from a shared controller address can trigger SSH penalties for
every user behind it. Avoid repeated login probes. Leave the listener's
protections in place and verify peer access after the penalty expires.
Remove the revoked client credential from the app's active enrollment.

Serialize the verified policy and grant state until completion. If an
owner is unavailable or reports uncertain state, leave the app drained
and reconcile first. Before reopening client access, verify that stale
requests fail locally and an unrelated thread still works.

The operator API `tools.thread_retirement.retire` takes trusted
withdrawal and recovery callbacks. Do not expose them to the client.
It verifies the expected original assignment and compares a fresh
selection of all conversation records and eligible files against the
recovered inventory under the exclusive controller lock. Changed content
or redaction requires a fresh export. The independent proof must match
on every attempt. The owner stores a one-way reference to the proof
and the irreversible assignment fence before submitting stock deletion.

| Phase | Operator action |
| --- | --- |
| No retirement | Verify the selected authority, custody and grants before proceeding. |
| `submitted` | Stop. The stock result is uncertain. Keep the assignment fenced and uploads intact. Investigate independently. Do not repeat deletion. |
| `deleted` | Stock acknowledged the deletion. Recheck absence on a fresh stock connection and resume only local cleanup with the same proof. |
| `retired` | Repeating the same operation is a no-op. Retain the consumed identity and request binding. |

The stock archive operation only changes list visibility. Use stock
deletion with no additional saved side chats. Recheck the recorded
thread ID on a fresh connection. An absent-thread error alone cannot
prove a previous deletion. Remove only the selected upload rows, empty
ancestor directories and completed command, message and wake receipts.
The application cannot resume, replace or reuse the retired assignment.
This is logical retirement, with no physical media erasure guarantee.

The disposable VM exercise accepts an independent test reader. It checks
refusal before fixture grant withdrawal and with an incorrect inventory,
then retirement, repeated reconciliation, restart, the unrelated thread
and draft. The test issuer models only app-side handling. Separate System
and resource withdrawal must be qualified with their actual owners.
