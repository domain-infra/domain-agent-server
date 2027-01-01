"""The SSH grammar is data, not an executable shell fallback."""

import shlex
from collections.abc import Callable
from typing import TypedDict

import pytest

from domain_agent_server_ingress.client_commands import (
    AGENT_SETUP,
    PATH_PREFIX,
    UnsupportedCommand,
    bootstrap,
    parse,
)


class Bootstrap(TypedDict, total=False):
    log_direct: bool
    cli: str
    log: str
    child: str
    control: str
    retries: str
    count: str
    delay: str
    path: str
    lookup: str


def wrapped(command: str):
    nonce = bytes(range(8))
    encoded = "".join(f"\\{b:03o}" for b in nonce)
    payload = "printf '%b' '" + encoded + "'; " + PATH_PREFIX + command
    return (
        "sh -c "
        + shlex.quote('exec "$SHELL" -l -i -c "$CODEX_REMOTE_PAYLOAD"')
        + " sh "
        + shlex.quote(payload)
    )


@pytest.mark.parametrize(
    "command,operation",
    [
        ("'codex' --version", "version"),
        ("if command -v 'codex' >/dev/null 2>&1; then exit 0; fi; exit 86", "ready"),
        (bootstrap("'codex'"), "ready"),
        (AGENT_SETUP + " && exec 'codex' app-server proxy", "proxy"),
        (
            'pkill -9 -U "$(id -u)" -f ' + shlex.quote("codex.* app-server.* --listen"),
            "restart-proxy",
        ),
        ("uname -s", "platform"),
    ],
)
def test_installed_desktop_vocabulary(command: str, operation: str):
    assert parse(wrapped(command)) == (bytes(range(8)), operation)


@pytest.mark.parametrize(
    "command",
    [
        "",
        "env",
        "cat /etc/passwd",
        "bash",
        "sh",
        "codex exec anything",
        "codex app-server --listen unix://",
        "codex app-server proxy --sock /elsewhere",
        "codex app-server proxy; id",
        "codex --version && id",
        "$(id)",
        'sh -c "echo anything"',
        "x" * 16385,
        "codex\x00 --version",
    ],
)
def test_no_shell_install_endpoint_or_execution_fallback(command: str):
    with pytest.raises(UnsupportedCommand):
        parse(command)


def test_outer_wrapper_cannot_authorize_arbitrary_payloads():
    # Even a malicious outer script is only data; the only interpreted payload
    # is a known fixed operation, and arbitrary payloads are refused.
    command = wrapped("cat /etc/passwd")
    with pytest.raises(UnsupportedCommand):
        parse(command)


def mobile(
    command: str,
    *,
    path: str = "/usr/local/bin:/usr/bin:/bin:$PATH",
    fmt: str = "\\n%s\\n",
    marker: str = "__CODEX_SYNTHETIC_FRAME_12345678__",
):
    payload = (
        "export "
        + shlex.quote("PATH=" + path)
        + "; printf "
        + shlex.quote(fmt)
        + " "
        + shlex.quote(marker)
        + "; "
        + command
    )
    return "/bin/sh -c " + shlex.quote(payload)


@pytest.mark.parametrize(
    "command,operation",
    [
        ("uname -s", "platform"),
        ("codex --version", "version"),
        ("'codex' --version", "version"),
        ("codex app-server proxy", "proxy"),
        ("exec codex app-server proxy", "proxy"),
    ],
)
def test_mobile_framing_preserves_fixed_operations(command: str, operation: str):
    assert parse(mobile(command)) == (b"\n__CODEX_SYNTHETIC_FRAME_12345678__\n", operation)


@pytest.mark.parametrize(
    "command",
    [
        "cat /etc/passwd",
        "env",
        "codex exec anything",
        "codex app-server --listen unix://",
        "codex app-server proxy --sock /elsewhere",
        "uname -s; id",
        "uname -s && id",
        "uname -s || true",
        "$(uname -s)",
        "uname -s > /tmp/anything",
        "uname -s # comment",
    ],
)
def test_mobile_frame_never_adds_execution_or_shell_fallback(command: str):
    with pytest.raises(UnsupportedCommand):
        parse(mobile(command))


@pytest.mark.parametrize(
    "path",
    [
        "$(id)",
        "/bin;id",
        "/bin:$(id)",
        "/bin:/usr/bin:$OTHER",
        "/bin::/usr/bin",
        "/bin:$OTHER:/usr/bin",
        "/bin:`id`",
        "",
        "/bin\n/usr/bin",
        "/bin:$HOME/private",
    ],
)
def test_mobile_path_is_bounded_data(path: str):
    with pytest.raises(UnsupportedCommand):
        parse(mobile("uname -s", path=path))


@pytest.mark.parametrize(
    "path",
    [
        "$PATH:/usr/local/bin:/opt/homebrew/bin",
        "/bin:${PATH}:/usr/bin",
        "$HOME/.local/bin:/bin:$PATH",
        "~/.local/bin:/usr/bin",
    ],
)
def test_mobile_path_text_never_selects_the_executable(path: str):
    assert parse(mobile("codex app-server proxy", path=path))[1] == "proxy"


@pytest.mark.parametrize(
    "kwargs",
    [
        {"fmt": "%s%s"},
        {"fmt": "%n"},
        {"fmt": "%b"},
        {"fmt": "%100000s"},
        {"marker": "$(id)"},
        {"marker": "__CODEX_FRAME__; id"},
        {"marker": "__CODEX_FRAME_\n__"},
        {"marker": "__CODEX_" + "A" * 97 + "__"},
        {"marker": "arbitrary text"},
        {"marker": "__OTHER_FRAME__"},
    ],
)
def test_mobile_frame_rejects_unreviewed_format_and_marker(kwargs: dict[str, str]):
    with pytest.raises(UnsupportedCommand):
        parse(mobile("uname -s", **kwargs))


def test_mobile_export_cannot_change_another_variable():
    request = mobile("uname -s").replace("PATH=", "CODEX_HOME=")
    with pytest.raises(UnsupportedCommand):
        parse(request)


@pytest.mark.parametrize(
    "fmt,expected",
    [
        ("\\n%s\\n", b"\n__CODEX_SYNTHETIC_FRAME_12345678__\n"),
        ("\n%s\n", b"\n__CODEX_SYNTHETIC_FRAME_12345678__\n"),
        ("\\012%s\\012", b"\n__CODEX_SYNTHETIC_FRAME_12345678__\n"),
        ("%s\\n", b"__CODEX_SYNTHETIC_FRAME_12345678__\n"),
        ("\\0%s\\0", b"\0__CODEX_SYNTHETIC_FRAME_12345678__\0"),
    ],
)
def test_mobile_frame_bytes_are_exact(fmt: str, expected: bytes):
    assert parse(mobile("uname -s", fmt=fmt)) == (expected, "platform")


def nested_mobile(command: str):
    outer = 'CODEX_REMOTE_PAYLOAD="$1"; export CODEX_REMOTE_PAYLOAD; exec "$SHELL" -l -i -c "$CODEX_REMOTE_PAYLOAD"'
    payload = "exec " + mobile(command)
    return "sh -c " + shlex.quote(outer) + " sh " + shlex.quote(payload)


@pytest.mark.parametrize(
    "command,operation",
    [
        ("uname -s", "platform"),
        ("'codex' --version", "version"),
        ("if command -v 'codex' >/dev/null 2>&1; then exit 0; fi; exit 86", "ready"),
        (bootstrap("'codex'"), "ready"),
        (AGENT_SETUP + " && exec 'codex' app-server proxy", "proxy"),
    ],
)
def test_nested_mobile_envelope_preserves_existing_operation_grammar(command: str, operation: str):
    assert parse(nested_mobile(command)) == (b"\n__CODEX_SYNTHETIC_FRAME_12345678__\n", operation)


@pytest.mark.parametrize(
    "command",
    [
        "cat /etc/passwd",
        "codex app-server --listen unix://",
        "uname -s; id",
        "'codex' --version && id",
        "env",
        "codex exec anything",
    ],
)
def test_nested_mobile_envelope_adds_no_execution_fallback(command: str):
    with pytest.raises(UnsupportedCommand):
        parse(nested_mobile(command))


def test_known_bootstrap_body_cannot_be_prefixed_or_suffixed():
    for command in ("id; " + bootstrap("'codex'"), bootstrap("'codex'") + "; id"):
        with pytest.raises(UnsupportedCommand):
            parse(nested_mobile(command))


def nested_desktop(command: str, mutate: Callable[[list[str]], list[str]] | None = None):
    outer = shlex.split(wrapped(command))
    inner = ["/bin/sh", "-c", outer[4]]
    if mutate is not None:
        inner = mutate(inner)
    outer[4] = "exec " + shlex.join(inner)
    return shlex.join(outer)


@pytest.mark.parametrize(
    "command,operation",
    [
        ("codex --version", "version"),
        ("'codex' --version", "version"),
        ("if command -v codex >/dev/null 2>&1; then exit 0; fi; exit 86", "ready"),
        ("if command -v 'codex' >/dev/null 2>&1; then exit 0; fi; exit 86", "ready"),
        (bootstrap("codex"), "ready"),
        (bootstrap("'codex'"), "ready"),
        (bootstrap("codex").replace("'unix://'", "unix://"), "ready"),
        (AGENT_SETUP + " && exec codex app-server proxy", "proxy"),
        (AGENT_SETUP + " && exec 'codex' app-server proxy", "proxy"),
        ("exec codex app-server proxy", "proxy"),
        ("uname -s", "platform"),
        (
            'pkill -9 -U "$(id -u)" -f ' + shlex.quote("codex.* app-server.* --listen"),
            "restart-proxy",
        ),
    ],
)
def test_nested_desktop_frame_preserves_exact_nonce_and_fixed_operation(
    command: str, operation: str
):
    assert parse(nested_desktop(command)) == (bytes(range(8)), operation)


@pytest.mark.parametrize(
    "command",
    [
        "cat /etc/passwd",
        "codex exec anything",
        "codex app-server --listen unix://",
        "codex app-server proxy --sock /elsewhere",
        "uname -s; id",
        "env PATH=/elsewhere codex --version",
        "uname $OPTION",
        bootstrap("codex") + "; id",
        "id; " + bootstrap("codex"),
    ],
)
def test_nested_desktop_frame_adds_no_execution_endpoint_or_shell_operations(command: str):
    with pytest.raises(UnsupportedCommand):
        parse(nested_desktop(command))


DESKTOP_WRAPPERS: list[Callable[[list[str]], list[str]]] = [
    lambda inner: [inner[0], "-lc", inner[2]],
    lambda inner: ["/bin/bash", inner[1], inner[2]],
    lambda inner: [*inner, "extra"],
    lambda inner: [inner[0], inner[1], "exec " + shlex.join(inner)],
    lambda inner: [
        inner[0],
        inner[1],
        inner[2].replace(PATH_PREFIX, "PATH=/elsewhere; export PATH; "),
    ],
    lambda inner: [inner[0], inner[1], inner[2].replace("printf '%b'", "printf '%s'")],
]


@pytest.mark.parametrize("mutate", DESKTOP_WRAPPERS)
def test_nested_desktop_frame_refuses_other_shell_flags_depth_and_framing(
    mutate: Callable[[list[str]], list[str]],
):
    with pytest.raises(UnsupportedCommand):
        parse(nested_desktop("codex --version", mutate))


def discovery_script(
    variable: str = "cli",
    path: str = "${CODEX_INSTALL_DIR:-$HOME/.local/bin}:$PATH",
    lookup: str = "$(command -v codex || true)",
    missing: str = "synthetic missing codex\\n",
    unusable: str = "synthetic unusable codex\\n",
):
    return (
        "export "
        + shlex.quote("PATH=" + path)
        + "\n"
        + variable
        + "="
        + shlex.quote(lookup)
        + "\n"
        + 'if [ -z "$'
        + variable
        + '" ]; then\n printf '
        + shlex.quote(missing)
        + " >&2\n exit 127\nfi\n"
        + 'if "$'
        + variable
        + '" --version </dev/null >/dev/null 2>&1; then\n export '
        + variable
        + "\n"
        + "else\n printf "
        + shlex.quote(unusable)
        + " >&2\n exit 126\nfi\n"
        + 'printf \'%s\\n\' "$(uname -s)"\n"$'
        + variable
        + '" --version\n'
    )


def wrapped_discovery(script: str):
    outer = shlex.split(wrapped("codex --version"))
    outer[4] = "exec " + shlex.join(["/bin/sh", "-c", script])
    return shlex.join(outer)


@pytest.mark.parametrize(
    "kwargs",
    [
        {},
        {"variable": "_CODEX_BINARY"},
        {"path": "$HOME/.local/bin:/bin:$PATH"},
        {"path": "/usr/local/bin:/usr/bin:/bin:${PATH}"},
        {
            "path": "$HOME/.cargo/bin:$HOME/.local/bin:$HOME/bin:/opt/homebrew/bin:/usr/local/bin:/usr/local/sbin:/usr/bin:/usr/sbin:/bin${PATH:+:$PATH}"
        },
        {"path": "${HOME}/.cargo/bin:${HOME}/bin:/usr/bin:/bin${PATH:+:${PATH}}"},
        {"lookup": "$(command -v 'codex' || true)"},
        {"lookup": "$(command -v codex 2>/dev/null || true)"},
        {"lookup": "$(command -v codex)"},
        {"lookup": "$(command -v codex 2>/dev/null)"},
        {"missing": "SYNTHETIC_MESSAGE_ONLY", "unusable": "SYNTHETIC_MESSAGE_ONLY"},
    ],
)
def test_mobile_discovery_reports_only_fixed_platform_and_stock_version(kwargs: dict[str, str]):
    assert parse(wrapped_discovery(discovery_script(**kwargs))) == (b"", "platform-version")


@pytest.mark.parametrize(
    "kwargs",
    [
        {"lookup": "$(command -v bash || true)"},
        {"lookup": "$(command -v codex; id)"},
        {"lookup": "$(command -v codex || curl anything)"},
        {"lookup": "$(id)"},
        {"path": "$(id):/bin"},
        {"path": "/bin:$OTHER"},
        {"variable": "BASH_ENV"},
        {"path": "$HOME/private:$PATH"},
        {"path": "/bin${OTHER:+:$PATH}"},
        {"path": "/bin${PATH:+:$(id)}"},
        {"path": "/bin${PATH:+:$PATH}; id"},
        {"missing": "$(id)"},
        {"unusable": "%100000s"},
        {"missing": "X" * 513},
    ],
)
def test_discovery_rejects_alternate_programs_environment_and_diagnostic_expansions(
    kwargs: dict[str, str],
):
    with pytest.raises(UnsupportedCommand):
        parse(wrapped_discovery(discovery_script(**kwargs)))


DISCOVERY_CHANGES: list[Callable[[str], str]] = [
    lambda script: "id; " + script,
    lambda script: script + "\nid",
    lambda script: script.replace("exit 127", "id; exit 127"),
    lambda script: script.replace("exit 127", "exit 0"),
    lambda script: script.replace("export cli", "export HOME"),
    lambda script: script.replace('"$cli" --version', '"$other" --version'),
    lambda script: script.replace("$(uname -s)", "$(id)"),
    lambda script: script.replace("$(uname -s)", "$(uname -s; id)"),
    lambda script: script.replace("$(uname -s)", "$(uname -m)"),
    lambda script: script.replace("--version", "exec anything"),
    lambda script: script.replace(">/dev/null", ">/tmp/elsewhere"),
    lambda script: script.replace("; then", ";; then"),
]


@pytest.mark.parametrize("mutate", DISCOVERY_CHANGES)
def test_discovery_refuses_extra_commands_changed_bindings_and_operators(
    mutate: Callable[[str], str],
):
    with pytest.raises(UnsupportedCommand):
        parse(wrapped_discovery(mutate(discovery_script())))


@pytest.mark.parametrize("script", ["", "X" * 16385, "\x00"])
def test_discovery_input_remains_bounded(script: str):
    with pytest.raises(UnsupportedCommand):
        parse(wrapped_discovery(script))


def mobile_bootstrap_script(
    cli: str = "cli",
    control: str = "control",
    log: str = "log",
    child: str = "child",
    retries: str = "retries",
    count: str = "50",
    delay: str = "0.1",
    log_direct: bool = False,
    path: str = "${CODEX_INSTALL_DIR:-$HOME/.local/bin}:$PATH",
    lookup: str = "$(command -v codex || true)",
):
    suffix = 'printf \'%s\\n\' "$(uname -s)"\n"$' + cli + '" --version\n'
    prefix = discovery_script(variable=cli, path=path, lookup=lookup)
    assert prefix.endswith(suffix)
    return prefix[: -len(suffix)] + (
        "set -e\numask 077\n"
        + control
        + '="${CODEX_HOME:-$HOME/.codex}/app-server-control"\n'
        + log
        + "="
        + shlex.quote(
            "${CODEX_HOME:-$HOME/.codex}/app-server-control/app-server.log"
            if log_direct
            else "$" + control + "/app-server.log"
        )
        + "\n"
        + 'mkdir -p "$'
        + control
        + '"\n\n'
        + 'if ! "$'
        + cli
        + '" app-server proxy </dev/null >/dev/null 2>&1; then\n'
        + ' nohup "$'
        + cli
        + "\" app-server --listen 'unix://' </dev/null >\"$"
        + log
        + '" 2>&1 &\n'
        + " "
        + child
        + "=$!\n\n "
        + retries
        + "="
        + count
        + "\n"
        + ' while [ "$'
        + retries
        + '" -gt 0 ]; do\n'
        + '  if "$'
        + cli
        + '" app-server proxy </dev/null >/dev/null 2>&1; then\n exit 0\n fi\n'
        + '  if ! kill -0 "$'
        + child
        + '" 2>/dev/null; then\n cat "$'
        + log
        + '" >&2\n exit 1\n fi\n'
        + "  "
        + retries
        + "=$(("
        + retries
        + " - 1))\n sleep "
        + delay
        + "\n done\n\n"
        + ' cat "$'
        + log
        + '" >&2\n exit 1\nfi\n'
    )


@pytest.mark.parametrize(
    "kwargs",
    [
        {"log_direct": True},
        {"log_direct": True, "cli": "_CODEX_BINARY", "log": "log_path"},
        {},
        {
            "cli": "_CODEX_BINARY",
            "control": "state_dir",
            "log": "log_path",
            "child": "backend_pid",
            "retries": "remaining",
        },
        {"count": "1", "delay": "0.05"},
        {"count": "300", "delay": "1.0"},
        {"path": "$HOME/.cargo/bin:$HOME/.local/bin:$HOME/bin:/usr/bin:/bin${PATH:+:$PATH}"},
        {"lookup": "$(command -v codex 2>/dev/null || true)"},
    ],
)
def test_mobile_bootstrap_only_checks_readiness(kwargs: Bootstrap):
    script = mobile_bootstrap_script(**kwargs)
    assert parse(wrapped_discovery(script)) == (b"", "ready")


STARTUP_CHANGES: list[Callable[[str], str]] = [
    lambda s: s + "\nid",
    lambda s: "id; " + s,
    lambda s: s.replace("set -e", "set +e"),
    lambda s: s.replace("umask 077", "umask 000"),
    lambda s: s.replace("mkdir -p", "mkdir -m 777 -p"),
    lambda s: s.replace("${CODEX_HOME:-$HOME/.codex}/app-server-control", "/unapproved-root"),
    lambda s: s.replace("$control/app-server.log", "/unapproved-log"),
    lambda s: s.replace("$control/app-server.log", "$(id)/app-server.log"),
    lambda s: s.replace("unix://", "tcp://0.0.0.0:9000"),
    lambda s: s.replace("app-server proxy", "exec anything"),
    lambda s: s.replace("app-server proxy", "app-server proxy --sock /elsewhere"),
    lambda s: s.replace('nohup "$cli"', "nohup bash"),
    lambda s: s.replace("child=$!", "child=$(id)"),
    lambda s: s.replace("kill -0", "kill -9"),
    lambda s: s.replace('kill -0 "$child"', 'kill -0 "$other"'),
    lambda s: s.replace('cat "$log"', "cat /unapproved-log"),
    lambda s: s.replace("exit 0", "exit 1"),
    lambda s: s.replace("exit 1", "exit 0"),
    lambda s: s.replace("retries=$((retries - 1))", "retries=$((retries + 1))"),
    lambda s: s.replace("retries=$((retries - 1))", "retries=$((other - 1))"),
    lambda s: s.replace("sleep 0.1", "sleep $(id)"),
    lambda s: s.replace("; then", ";; then"),
    lambda s: s.replace("; do", "; id; do"),
    lambda s: s.replace('>"$log"', ">/unapproved-log"),
    lambda s: s.replace(">&2", ">/unapproved-log"),
]


@pytest.mark.parametrize("mutate", STARTUP_CHANGES)
def test_mobile_bootstrap_refuses_changed_launch_signal_paths_loops_and_commands(
    mutate: Callable[[str], str],
):
    with pytest.raises(UnsupportedCommand):
        parse(wrapped_discovery(mutate(mobile_bootstrap_script())))


@pytest.mark.parametrize(
    "kwargs",
    [
        {"control": "HOME"},
        {"log": "PATH"},
        {"child": "CODEX_HOME"},
        {"retries": "SSH_AUTH_SOCK"},
        {"control": "cli"},
        {"log": "control"},
        {"child": "retries"},
        {"count": "0"},
        {"count": "301"},
        {"count": "-1"},
        {"count": "$(id)"},
        {"count": "1000"},
        {"delay": "0"},
        {"delay": "0.0"},
        {"delay": "2"},
        {"delay": "nan"},
        {"delay": "$(id)"},
        {"path": "/bin:$(id)"},
        {"lookup": "$(command -v bash || true)"},
    ],
)
def test_mobile_bootstrap_bindings_and_reviewed_parameters_remain_bounded(kwargs: Bootstrap):
    with pytest.raises(UnsupportedCommand):
        parse(wrapped_discovery(mobile_bootstrap_script(**kwargs)))


@pytest.mark.parametrize(
    "path",
    [
        "${CODEX_HOME:-$HOME/.codex}/app-server-control/other.log",
        "${CODEX_HOME:-$HOME/.codex}/private/app-server.log",
    ],
)
def test_mobile_bootstrap_direct_log_has_only_the_exact_standard_path(path: str):
    script = mobile_bootstrap_script(log_direct=True)
    script = script.replace("${CODEX_HOME:-$HOME/.codex}/app-server-control/app-server.log", path)
    with pytest.raises(UnsupportedCommand):
        parse(wrapped_discovery(script))


def mobile_proxy_script(
    variable: str = "cli",
    fmt: str = "\\n%s\\n",
    marker: str = "__CODEX_SYNTHETIC_PROXY_12345678__",
    **kwargs: str,
):
    suffix = 'printf \'%s\\n\' "$(uname -s)"\n"$' + variable + '" --version\n'
    prefix = discovery_script(variable=variable, **kwargs)
    assert prefix.endswith(suffix)
    return (
        prefix[: -len(suffix)]
        + "printf "
        + shlex.quote(fmt)
        + " "
        + shlex.quote(marker)
        + '\nexec "$'
        + variable
        + '" app-server proxy\n'
    )


@pytest.mark.parametrize(
    "kwargs,frame",
    [
        ({"fmt": "%s", "marker": "CODEX_PROXY_SYNTHETIC-1234"}, b"CODEX_PROXY_SYNTHETIC-1234"),
        (
            {"fmt": "%s", "marker": "__CODEX_PROXY_SYNTHETIC-1234__"},
            b"__CODEX_PROXY_SYNTHETIC-1234__",
        ),
        ({"fmt": "%s", "marker": "codex_proxy_synthetic:1234"}, b"codex_proxy_synthetic:1234"),
        ({}, b"\n__CODEX_SYNTHETIC_PROXY_12345678__\n"),
        ({"variable": "_CODEX_BINARY"}, b"\n__CODEX_SYNTHETIC_PROXY_12345678__\n"),
        (
            {"lookup": "$(command -v codex 2>/dev/null || true)"},
            b"\n__CODEX_SYNTHETIC_PROXY_12345678__\n",
        ),
        (
            {"path": "$HOME/.cargo/bin:$HOME/.local/bin:$HOME/bin:/usr/bin:/bin${PATH:+:$PATH}"},
            b"\n__CODEX_SYNTHETIC_PROXY_12345678__\n",
        ),
        ({"fmt": "%s\\n"}, b"__CODEX_SYNTHETIC_PROXY_12345678__\n"),
        ({"fmt": "\\0%s\\0"}, b"\0__CODEX_SYNTHETIC_PROXY_12345678__\0"),
    ],
)
def test_mobile_lookup_frame_selects_only_existing_stock_proxy(
    kwargs: dict[str, str], frame: bytes
):
    script = mobile_proxy_script(**kwargs)
    assert parse(wrapped_discovery(script)) == (frame, "proxy")


PROXY_CHANGES: list[Callable[[str], str]] = [
    lambda s: s + "\nid",
    lambda s: "id; " + s,
    lambda s: s.replace('exec "$cli"', "exec bash"),
    lambda s: s.replace('exec "$cli"', 'exec "$other"'),
    lambda s: s.replace("app-server proxy", "app-server proxy --sock /elsewhere"),
    lambda s: s.replace("app-server proxy", "app-server --listen unix://"),
    lambda s: s.replace("app-server proxy", "exec anything"),
    lambda s: s.replace("app-server proxy", "app-server proxy; id"),
]


@pytest.mark.parametrize("mutate", PROXY_CHANGES)
def test_mobile_lookup_proxy_rejects_changed_programs_endpoints_or_additional_commands(
    mutate: Callable[[str], str],
):
    with pytest.raises(UnsupportedCommand):
        parse(wrapped_discovery(mutate(mobile_proxy_script())))


@pytest.mark.parametrize(
    "kwargs",
    [
        {"fmt": "%n"},
        {"fmt": "%b"},
        {"fmt": "%s%s"},
        {"fmt": "%100000s"},
        {"marker": "$(id)"},
        {"marker": "__CODEX_MARKER__; id"},
        {"marker": "__CODEX_MARKER_\n__"},
        {"marker": "__CODEX_" + "A" * 97 + "__"},
        {"marker": "OTHER_MARKER"},
        {"path": "/bin:$(id)"},
        {"lookup": "$(command -v bash || true)"},
    ],
)
def test_mobile_lookup_proxy_uses_original_bounded_framing_policy(kwargs: dict[str, str]):
    with pytest.raises(UnsupportedCommand):
        parse(wrapped_discovery(mobile_proxy_script(**kwargs)))


@pytest.mark.parametrize(
    "marker",
    [
        "OTHER_MARKER",
        "CODEX_PROXY_$(id)",
        "CODEX_PROXY_`id`",
        "CODEX_PROXY_; id",
        "CODEX_PROXY_\nHTTP/1.1",
        "CODEX_PROXY_" + ("A" * 129),
    ],
)
def test_literal_mobile_proxy_marker_is_bounded_ascii_with_fixed_codex_prefix(marker: str):
    with pytest.raises(UnsupportedCommand):
        parse(wrapped_discovery(mobile_proxy_script(fmt="%s", marker=marker)))


def uid_bootstrap(variable: str = "remote_uid", fmt: str = r"%s\n"):
    return (
        variable
        + "=$(id -u) || exit 1; printf "
        + shlex.quote(fmt)
        + ' "$'
        + variable
        + '"; '
        + bootstrap("'codex'").replace('"$(id -u)"', '"$' + variable + '"')
    )


@pytest.mark.parametrize("variable", ["remote_uid", "CODEX_REMOTE_UID"])
@pytest.mark.parametrize("fmt", [r"%s\n", r"%s\\n"])
def test_desktop_uid_bootstrap_is_readiness_data_with_original_framing(variable: str, fmt: str):
    assert parse(wrapped(uid_bootstrap(variable, fmt))) == (bytes(range(8)), "bootstrap-uid")


UID_CHANGES: list[Callable[[str], str]] = [
    lambda s: s.replace("id -u", "id -g", 1),
    lambda s: s.replace("id -u", "id -u; id", 1),
    lambda s: s.replace("exit 1", "exit 0", 1),
    lambda s: s.replace("printf", "eval", 1),
    lambda s: s.replace(r"%s\n", "%n", 1),
    lambda s: s.replace('"$remote_uid"', '"$other_uid"', 1),
    lambda s: s.replace('-U "$remote_uid"', '-U "$other_uid"'),
    lambda s: s.replace("remote_uid", "PATH"),
    lambda s: s + "; id",
    lambda s: "id; " + s,
    lambda s: s.replace("app-server --listen", "exec --listen"),
]


@pytest.mark.parametrize("mutate", UID_CHANGES)
def test_uid_bootstrap_rejects_changed_authority_or_incomplete_templates(
    mutate: Callable[[str], str],
):
    with pytest.raises(UnsupportedCommand):
        parse(wrapped(mutate(uid_bootstrap())))
