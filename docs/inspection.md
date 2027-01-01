# Controller inspection

The independent [administration package](../packages/domain-agent-server-administration)
offers a lease to verify the running controller's configuration, published SSH
login and listening process. Only the result leaves the controller. This operation
cannot start a turn, change a deployment, read a thread or accept a command.
Deployment separately checks the stock distribution and the service manager.

## Enrollment

1. Give the grantor a separate non-login System identity, resource, target,
   owner UUID, enrollment generation and private state directory (mode 0700).
   Build the administration group from the committed lock. Installing the
   wheel enables nothing. The ordinary thread publisher remains independent.
2. Set the optional integer `inspectorUid` in the installation to this service's
   UID as seen by the controller. The controller rejects a UID shared with
   the app, login or thread publisher. Mount the controller's protected
   socket directory read-only for the service. Configure `Controller` with
   the absolute path to `binding.sock`, the controller's UID as seen by the
   service and the corresponding installation digest. Each connection checks
   the peer and packet sender. A fresh challenge binds the result.
3. Bind the private owner's current enrollment to `Policy`. Select eligible
   consumers (an explicit `None` permits any active user), direct administrators,
   trusted portal collectors, named reviewers and groups, the advertised
   responsibility and a maximum of 1 to 86400 seconds. Return no policy to
   disable the operation. Supply a new generation after withdrawal or
   replacement. A changed policy revision invalidates earlier terms.
4. Construct `Inspections` with an active-identity lookup and a fresh System
   roster reader for those duties. Use `enroll()` once to initialize both
   stores. Bind `grantor(clock, ttl)` to the authenticated publisher and
   review adapters. The clock returns Unix seconds and the TTL bounds the
   request. Resolve callers from the System peer and current enrollment.
   Use the full roster for every target, including a single group. Bind the
   owner endpoint's System query handler to `Inspections.coverage(grantor, packet)`.
   Keep the portal collector identities in the policy and the authenticated
   endpoint assignment in sync. A collector may attest only a human reviewer.
   With no collector, only verified agents count toward current and proposed
   coverage. Authenticate direct decisions against the active agent account
   using the owner endpoint. The changed policy revision needs fresh terms.
   The examples use synthetic identities and a controlled clock.

## Operation version 1

Discover `lease` on the enrolled target. Bind `scope=verify-controller` and
`seconds` within the advertised range. The caller is the only possible
consumer. A request is blocked when no independent reviewer is reachable.
Use the grantor's recipient list privately for delivery. Review the immutable
request and record a single decision through the shared Approvals protocol.

Fulfill the approved ticket and check its status. A decision alone gives no
access. Only an active receipt contains a usable reference. Supply that
reference as the ID for `admin run` with operation `verify-controller` on the
same resource. The adapter passes the authenticated caller and exact packet
to `Inspections.run`. Success returns the versioned request with
`result=true`. A missing reply, refused request or unavailable controller
provides no evidence of readiness. A new inspection is safe. A direct
administrator uses `Inspections.direct` under their own current authority.
Both paths use the same controller check.

## Withdrawal and recovery

Cancel a pending request or have an enrolled administrator revoke its ticket.
Check expiration, current membership, reviewer coverage and the owner record
at use. Leases do not renew. Submit a new request for new terms.

Back up the request ledger and inspection records together while quiesced.
Keep restored publishers offline until authority, elapsed time and withdrawals
are reconciled. Reconcile an uncertain fulfillment by the original ticket.
An exact independent effect can complete it. A missing or contradictory
record cannot release a reference. Preserve ambiguous records for owner review.
Never initialize over lost state.

Run the [synthetic example](../tools/inspection_example.py) and its [contracts](../tests/source/test_inspections.py) with
`mise run test:source -- -k inspections`. The package checks also install
the grantor offline with no controller or recovery modules on the import path.
