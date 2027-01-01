# Stock runtime qualification

Install the complete official Linux x86-64 Codex package in a protected
location. Release 0.177.4 was selected for this qualification. Its published
package SHA-256 in the installation record is
`5723c51c71532ed4b14f842a1378b1662ec893164613f639aa61a6bdb13248e9`.
The [package check](../packages/domain-agent-server-ingress/src/domain_agent_server_ingress/distribution.py) covers the
content and mode of each file in the official binary, resources, search
tools and package metadata. Verify root ownership and write restrictions
through the parent path. The operator's installation record stays outside
the package fingerprint. Files are checked locally before startup.

Use a dedicated unprivileged app user in an isolated test host. Keep all
user homes and credentials out of the fixture. Run these checks with
the actual package directory as `PACKAGE`.

```sh
mise run test:server -- --package "$PACKAGE" --disposable
mise run test:outcomes -- --package "$PACKAGE" --disposable
mise run test:executor -- --package "$PACKAGE" --disposable
```

The outcomes test requires an offline guest. It serves a synthetic quota
refusal over loopback, completes a separate thread on the same connection
and restarts stock to check the failed turn ID and safe reason on replay.
The test deliberately leaves only the pre-dispatch intent for that failure.
Reopen the private assignment store and match the operation in the latest
full stock turn before persisting its result. Check a second reopen.
A separate provider response is withheld until another thread completes on
the same connection. The test releases the withheld response and checks both
turns. The quota and deadline exercises each reopen the original thread.
Supply synthetic observations to the reservation. A depleted observation
must be refused. A fresh positive one permits a single context-only
follow-up through stock with the original model and effort. Confirm success
and refuse a duplicate. No real account or usage is involved. The stock
usage reader is tested separately with controlled protocol replies.

For the deadline exercise, use a dedicated disposable VM and an empty
owner-only controller home on tmpfs. Its system-managed `PostModelRequest`
command must invoke the exact packaged controller with the absolute
Python interpreter, `-ISB`, the release path and
`observe-deadline --home <controller-home>`. Pin the command and home in
the managed configuration. Never derive them from a request. Never enable
this hook on a shared host. Keep other hooks and model integrations absent.
Run the outcomes test with `--deadline-home <controller-home>` in this VM.
Compare a synthetic deadline with an output-token limit, reopen both
threads and require only the former to have [corroborated evidence](behavior.md#deadline-evidence-on-stock-01774).
The observer has no dispatch path. It retains no input, error, prompt or
provider identifier. Discard this guest after the exercise.

The server test starts the official app server over private stdio in an
empty owner-only home. It verifies the selected home, checks the entire
visible and inclusive stock catalog with different page sizes, verifies
that a harmless local command is refused and checks clean exit. It repeats
the procedure with the same home and compares every model field. The test
uses no authenticated account and makes no model turn. A cached catalog
cannot establish account entitlements or live model availability.

The private channel serializes trusted control requests. Reject ambiguous
responses, duplicate model IDs and repeated cursors. Preserve every model
and field that stock returns for the requested visibility. A transport
failure invalidates the channel. Startup requires local execution to be disabled.
The controller registers external executors for assigned threads. See
[thread execution](threads.md) for the authorized route. Keep this private channel
behind a separately authorized client interface. The [executor](execution.md)
has a separate qualification boundary.

Repeat both exercises and the frozen redactor comparison for each package
upgrade. Verify that the selected host permits the sandbox helper under
its normal namespace policy. Use a host-managed policy for the exact
root-owned executable wherever the distribution profile covers only a
different installation path.
