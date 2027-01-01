"""Read the controller's current binding offer through the installed System publisher."""

import json
import subprocess

from domain_delegation import LIMIT, Caller, Operation, encode, validate
from domain_delegation.schema import Message, check, key, mapping, sequence
from domain_devtools.administration import Target

from domain_agent_server.installation import BINDING, Installation


def unique_fields(pairs: list[tuple[str, object]]) -> Message:
    fields = dict(pairs)
    check(len(fields) == len(pairs))
    return fields


def verify_binding_route(system: Target, installation: Installation) -> None:
    """A deployer can observe the offer even without a personal thread assignment."""
    command = (
        f"/usr/local/bin/domain --require-version 1 access show --target {installation.route.target}"
        f" --operation {BINDING}"
    )
    result = subprocess.run(
        [*system.ssh(), command], input=b"", capture_output=True, timeout=20, check=True
    )
    raw = result.stdout
    check(0 < len(raw) <= LIMIT and not result.stderr)
    reply = mapping(json.loads(raw, object_pairs_hook=unique_fields))
    caller = Caller(installation.route, key(reply["identity"]))
    validated = validate(caller.query(), encode(reply))
    (item,) = sequence(validated["result"], 1)
    offer = Operation(mapping(item))
    check(
        offer.operation == BINDING
        and offer.revision == installation.revision
        and offer.describe()["responsible"] == installation.principal
    )
