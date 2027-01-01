# Domain Agent Server

This independent project interoperates with the Codex app server. OpenAI does not sponsor or endorse this project. Install the compatible stock runtime separately.

The service owns Codex client sessions, thread operations, execution redaction
and audit. The Domain System owns domain users and their privileges.

One controller serves a single client authority. Enrolled devices share
that authority. The host owns its dedicated SSH listener. The app publishes
the restricted login program and runs the stock server with local execution
disabled. Each thread connects to a dedicated domain user.

See the [v0.9 behavior contract](docs/behavior.md) for required client behavior and continuity checks.

See [deployment](docs/deployment.md) for controller and publisher preflight, deployment and live checks.
See [controller startup](docs/controller.md) for the app process and private inputs.
See [native SSH ingress](docs/ingress.md) for the restricted client connection.
See [stock runtime qualification](docs/runtime.md) for the package and launch checks.
See [domain-user execution](docs/bindings.md) for the joined fixture
and [thread execution](docs/threads.md) for the stock server restart exercise.

See [thread archive qualification](docs/thread-archive.md) for authorized offline export.

The [redactor](src/domain_agent_server/redactor.py) works on byte streams.
It masks complete spans of enrolled literals and withholds ambiguous suffixes
until more input or confirmed EOF. Use a fresh stream per process and channel.
Abort after transport failure. File bytes, diagnostics, tool responses and
strings outside this route require separate policies and tests.

See [guarded process output](docs/execution.md), [reference provenance](docs/redactor.md) and [developer guidance](AGENTS.md).

## Development checks

Use Git, OpenSSH and Mise in an authorized clone. Install the locked tools
with `mise install`. Supply only the domain
wheels selected by this repository's `uv.lock` under `.local/tooling/`.
Build the selected releases from the reviewed tooling workspace with
`uv build --offline --wheel --all-packages`. Verify each wheel against
the lock before setup. Keep the selected wheels and locked tool cache
with the independent administration kit. The grantor extra supplies
the owner ledger for administrative tests.

Run `mise run ci` for dependency validation, Ruff formatting and lint,
strict Pyright and source tests. Use `mise tasks` for available operations.
The [release builder](tools/runtime.py) selects three independent sets of
wheels from one committed lock. The controller includes the app and
[SSH login](packages/domain-agent-server-ingress) distributions. The maintenance
group builds [activation, checkpoint and recovery](packages/domain-agent-server-maintenance)
with its own runtime dependencies. Recovery carries the exact controller
release as data for restore. Both programs run without a source checkout.
The optional [inspection service](docs/inspection.md) has its own administration
group. Its approval dependencies and databases stay outside both programs.

Run `mise run test:package -- --wheel "$WHEEL"` in a clean checkout with
the locked WebSockets wheel. This checks offline installation, refusal
with a required wheel missing and publication of the restricted login
from both an installed controller and its deployable archive.

## Delegated changes

Load `PLACEMENTS` from the protected [app administration module](tools/administration.py).
The controller and publisher share the delegation route. Changes to that
route, common tooling, dependency locks or unassigned inputs require both
components' permissions. Check each operation independently at the owner.

Follow the [shared package instructions](AGENTS.md#shared-packages) before setup.

## License

Project code and documentation are available under the [MIT License](LICENSE).
External dependencies retain their own licenses.
Keep the [original MIT notice](LICENSE.guard) with material derived from the Codex Output Guard reference implementation.
The assembled controller also includes websockets 16.0 under its [BSD 3-Clause license](https://github.com/python-websockets/websockets/blob/16.0/LICENSE). Retain its complete bundled notice when distributing the controller.
