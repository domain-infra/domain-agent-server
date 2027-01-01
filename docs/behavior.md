# Domain Agent Server behavior v0.9

This is the acceptance contract for the app. Track implementation and
qualification in #78 and turn supervision in #77. The operating instructions
in [Thread execution](threads.md) describe the installed implementation.
A requirement here earns credit only after an observed exercise.

## Operator experience

Use the pinned stock protocol as the compatibility reference. Maintain
the reviewed differences for tenant isolation, resource budgets, access
control and redaction. Check the applicable stock implementation, schemas
and representative client requests on each upgrade. Identify unavailable
features explicitly. Never present an unsupported nonempty queue as empty.

Start a thread or fork on demand. Preserve a durable request identity through
setup and contact verification. Reconcile lost replies before creating any
other identity. Keep setup restricted during a provider outage. The System
owns provisioning and retirement. Preserve one verified user per thread
across rename, reconnect, compaction, settings changes and reload. A fork
needs its own identity, contact and grants. Human control of the client
and a thread's ability to act are distinct.

An operator can send a prompt with attachments, inspect progress, steer,
interrupt, queue or withdraw input, reconnect from another enrolled device
and read the same conversation. Enforce the same disclosure rules on live
events and replay. Preserve claimed input for authorized continued use
while issuing fresh temporary paths. Discard abandoned drafts by policy.
Offer the stock catalog and support changing model and effort in the same
thread. Record the effective choice when a turn is accepted, even if the
turn later fails. Honor subsequent explicit choices.

## Continuing work

The app owns recovery for every interactive, scheduled and notification
turn. A device connection, a stock process and a workspace lease can each
end independently. Keep responsive control and independent progress across
threads. Serialize effects and reconcile state within their own thread.
A slow process, a quota wait or an unhealthy publisher cannot monopolize
the controller. Handle cancellations promptly while work is active.

Correlate by authenticated client, stable assignment, thread, operation and
stock turn. Commit the intent before dispatch and keep the receipt, effective
selection, reason, outstanding obligations, retry eligibility, deadlines and
latest operator intent across restart. Maintain one authoritative pending
continuation per failed turn. Reconcile stock history and owner receipts
after interruption. A transport receipt alone cannot establish completion.
A late event or repeated submission cannot cause a second effect.

| Observation | Required behavior |
| --- | --- |
| Healthy, quiet or long-running | Let stock finish. Bound individual communication attempts and reconcile stalled connections. |
| Voluntary completion or waiting for a person | Stop automatic continuation. Honor independently registered requests and timers. |
| Operator cancellation or newer instructions | Suppress obsolete continuations and reconcile the most recent intent before acting. |
| Verified involuntary provider cutoff | Continue safely on the original thread with minimal context when prerequisites hold. |
| Ordinary usage depleted | Retain the obligation across restarts. Wait for fresh positive ordinary allowance for the same account and relevant model bucket. |
| Known transient or capacity failure | Use capped backoff with jitter. Coordinate limited trials for shared capacity. |
| Policy denial, spend limit, changed account or unknown reason | Hold and expose a safe reason and the required intervention. |
| Lost acknowledgment, incomplete process, uncertain command or tool effect | Reconcile before advancing. Never resubmit as a way of finding out what happened. |

Use trusted structured outcomes. Preserve explicit stop across restart.
Do not infer permission to continue from an error message, idle time or
a lack of output. Do not buy additional usage, switch identities or silently
substitute a model. Keep well-formed failures local to their thread. On
a broken shared transport, recover unaffected work independently.
Expose pending, blocked and completed states without publishing private
provider errors, command data or credentials.

### Deadline evidence on stock 0.177.4

The [Responses API](https://developers.openai.com/api/docs/guides/persistent-reasoning)
can end a step with `reasoning_deadline_exceeded`. Stock maps this and
unrelated failures to `other`. Time elapsed, session budget exhaustion,
silence and interruption cannot establish a cutoff.

For the isolated lab, use the managed [sampling hook](https://github.com/openai/codex/blob/rust-v0.177.4/codex-rs/hooks/src/events/model_request.rs).
A failed sampling attempt with a provider response ID identifies an
incomplete response on this pin. Match the exact stock reason, model,
thread and accepted turn. Record one bit on that intent. Verify the same
terminal failure against the latest full stock turn and the original
user item after restart. A missing hook, changed error format or lost
acceptance leaves the cause unconfirmed. Requalify on any stock upgrade.
This check identifies a cause only. It never authorizes dispatch.

## Ordinary work and delegated effects

Provide domain discovery, access requests, verified contacts, scoped
self-wakes, attachments and approved connectivity without a workspace.
For common pending operations, register durable interest and use the
authoritative result to wake the requester. A turn ending for review
can have an outstanding result. Observe a specific operation once,
deduplicate wake delivery, distinguish decisions from fulfillment and
resume safely after a missed signal. Support user-owned polling with timers.

Use ordinary SSH to the leased development user. Support interactive input,
long-running processes, output polling and cancellation. Avoid incidental
command duration and tool-count cutoffs. Preserve stream redaction, audit
ordering and finite buffers. Apply resource quotas to actual resource use.
Allow ordinary contained work and permitted public access without repeated
approval prompts. Require appropriate authority and Guardian automatic
review for protected actions outside containment. Recheck actual scope at
execution. A review cannot authorize a lease, loosen containment or revive
withdrawn access.

After a wait, inspect current grants, workspace generation, inputs and
active commands. A continuation cannot extend a lease. Surface expired
access and use normal reacquisition or authorized restoration. Respect
exclusive transfer, withdrawal and retirement on every path.

## Acceptance

Use controlled time and synthetic provider events for multi-day depletion,
long work, retries and races. Exercise the real pinned protocol in short
offline trials. Include a lost reply, repeated event, manual stop before
restart, changed grants while waiting, a queued human message, simultaneous
unrelated work and a backup or replacement during activity. Demonstrate
safe rotation and reclamation under storage pressure. Preserve unresolved
evidence. Separate source tests, installed behavior, native device acceptance
and live provider behavior in reports. Do not wait for actual quota resets.
