"""Recognize native OpenSSH requests as bounded data. Never evaluate shell text."""

import re
import shlex
from collections.abc import Sequence
from typing import Literal

type Operation = Literal[
    "platform", "version", "platform-version", "ready", "proxy", "bootstrap-uid", "restart-proxy"
]
type Request = tuple[bytes, Operation]
PATH_PREFIX = 'PATH="${CODEX_INSTALL_DIR:-$HOME/.local/bin}:$PATH"; export PATH; '
CONTROL = '"${CODEX_HOME:-$HOME/.codex}/app-server-control'
AGENT = CONTROL + '/forwarded-ssh-agent.sock"'
LOG = CONTROL + '/app-server.log"'
DIRECTORY = CONTROL + '"'
AGENT_SETUP = (
    'if [ -S "${SSH_AUTH_SOCK:-}" ]; then ln -sfn -- "$SSH_AUTH_SOCK" '
    + AGENT
    + "; elif [ ! -S "
    + AGENT
    + " ]; then rm -f -- "
    + AGENT
    + "; fi"
)


class UnsupportedCommand(ValueError):
    """Contains no command or environment contents."""


def bootstrap(cli: str) -> str:
    return (
        'if [ "${CODEX_SSH_SKIP_APP_SERVER_BOOT:-}" = "true" ]; then exit 0; fi; '
        "(umask 077; mkdir -p -- "
        + DIRECTORY
        + ' && (pkill -9 -U "$(id -u)" -f '
        + shlex.quote("codex.*[d]esktop-ssh-websocket-v0.sock")
        + " || true) && "
        + AGENT_SETUP
        + " && : >"
        + LOG
        + ") && { SSH_AUTH_SOCK="
        + AGENT
        + " nohup "
        + cli
        + " -c features.code_mode_host=true app-server --listen 'unix://'"
        + " </dev/null >"
        + LOG
        + " 2>&1 & }"
    )


def _path(value: str, *, lookup: bool = False) -> None:
    if lookup and value == "${CODEX_INSTALL_DIR:-$HOME/.local/bin}:$PATH":
        return
    accepted = {"$PATH", "${PATH}", "$HOME/.local/bin", "${HOME}/.local/bin", "~/.local/bin"}
    if lookup:
        accepted.update({"$HOME/.cargo/bin", "${HOME}/.cargo/bin", "$HOME/bin", "${HOME}/bin"})
        for suffix in ("${PATH:+:$PATH}", "${PATH:+:${PATH}}"):
            if value.endswith(suffix):
                value = value[: -len(suffix)]
                break
    if not value or len(value) > 2048:
        raise UnsupportedCommand
    for item in value.split(":"):
        if item not in accepted and not re.fullmatch(r"/[A-Za-z0-9_./-]+", item):
            raise UnsupportedCommand


def _marker(fmt: str, marker: str, *, literal: bool = False) -> bytes:
    if literal and fmt == "%s":
        if len(marker) > 128 or not re.fullmatch(
            r"(?:__)?(?:CODEX|codex)_[A-Za-z0-9_.:-]{1,122}", marker
        ):
            raise UnsupportedCommand
        return marker.encode("ascii")
    frames = {
        "\\n%s\\n": (b"\n", b"\n"),
        "\n%s\n": (b"\n", b"\n"),
        "\\012%s\\012": (b"\n", b"\n"),
        "%s\\n": (b"", b"\n"),
        "%s\n": (b"", b"\n"),
        "\\0%s\\0": (b"\0", b"\0"),
        "\\000%s\\000": (b"\0", b"\0"),
    }
    if (
        fmt not in frames
        or re.fullmatch(r"__(?:CODEX|codex)_[A-Za-z0-9_]{1,96}__", marker) is None
    ):
        raise UnsupportedCommand()
    prefix, suffix = frames[fmt]
    return prefix + marker.encode("ascii") + suffix


def mobile_frame(command: str) -> tuple[bytes, str]:
    outer = shlex.split(command)
    if len(outer) != 3 or outer[:2] != ["/bin/sh", "-c"]:
        raise UnsupportedCommand
    parts = outer[2].split(";", 2)
    if len(parts) != 3:
        raise UnsupportedCommand
    export, printf = map(shlex.split, parts[:2])
    if (
        len(export) != 2
        or export[0] != "export"
        or not export[1].startswith("PATH=")
        or len(printf) != 3
        or printf[0] != "printf"
    ):
        raise UnsupportedCommand
    _path(export[1][5:])
    return _marker(printf[1], printf[2]), parts[2].strip()


def _script_words(command: str) -> list[str]:
    """Decode bounded shell-shaped data and normalize only token separators."""
    try:
        lexer = shlex.shlex(command, posix=True, punctuation_chars=";&|<>()\n")
        lexer.whitespace = " \t\r"
        lexer.whitespace_split = True
        lexer.commenters = ""
        words: list[str] = []
        for word in lexer:
            parts = (
                re.split(r"(\n+)", word)
                if word and all(c in ";&|<>()\n" for c in word)
                else [word]
            )
            for part in parts:
                if not part:
                    continue
                if all(c in ";\n" for c in part):
                    if part.count(";") > 1:
                        raise UnsupportedCommand()
                    if words and words[-1] != ";":
                        words.append(";")
                else:
                    words.append(part)
    except ValueError:
        raise UnsupportedCommand() from None
    if words and words[-1] == ";":
        words.pop()
    return words


def _binding(word: str) -> tuple[str, str]:
    match = re.fullmatch(r"([A-Za-z_][A-Za-z0-9_]{0,63})=(.*)", word, re.DOTALL)
    if match is None or match[1] in (
        "PATH",
        "HOME",
        "CODEX_HOME",
        "BASH_ENV",
        "ENV",
        "SHELL",
        "SSH_AUTH_SOCK",
    ):
        raise UnsupportedCommand()
    return match[1], match[2]


def _match_script(words: list[str], pattern: Sequence[str | None]) -> None:
    if len(words) != len(pattern):
        raise UnsupportedCommand()
    for actual, expected in zip(words, pattern, strict=True):
        if expected is None:
            if (
                not actual
                or len(actual) > 512
                or any(char in actual for char in "$`%")
                or any(
                    (ord(char) < 32 and char not in "\n\t\r") or ord(char) > 126 for char in actual
                )
            ):
                raise UnsupportedCommand()
        elif actual != expected:
            raise UnsupportedCommand()


def _mobile_lookup(command: str) -> tuple[list[str], str]:
    """Validate the complete common lookup/version prefix without executing it."""
    words = _script_words(command)
    if (
        len(words) < 4
        or words[0] != "export"
        or not words[1].startswith("PATH=")
        or words[2] != ";"
    ):
        raise UnsupportedCommand()
    _path(words[1][5:], lookup=True)
    variable, lookup = _binding(words[3])
    if not lookup.startswith("$(") or not lookup.endswith(")"):
        raise UnsupportedCommand()
    try:
        lookup_words = shlex.split(lookup[2:-1])
    except ValueError:
        raise UnsupportedCommand() from None
    if lookup_words not in (
        ["command", "-v", "codex"],
        ["command", "-v", "codex", "||", "true"],
        ["command", "-v", "codex", "2>/dev/null"],
        ["command", "-v", "codex", "2>/dev/null", "||", "true"],
    ):
        raise UnsupportedCommand()
    reference = "$" + variable
    words = [reference if word == "${" + variable + "}" else word for word in words]
    grammar = """
    export PATH ; LOOKUP ;
    if [ -z $cli ] ; then ; printf DIAGNOSTIC >& 2 ; exit 127 ; fi ;
    if $cli --version < /dev/null > /dev/null 2 >& 1 ; then ;
    export cli ; else ; printf DIAGNOSTIC >& 2 ; exit 126 ; fi ;
    """
    fields: dict[str, str | None] = {
        "PATH": words[1],
        "LOOKUP": words[3],
        "$cli": reference,
        "cli": variable,
        "DIAGNOSTIC": None,
    }
    pattern = [fields.get(word, word) for word in grammar.split()]
    _match_script(words[: len(pattern)], pattern)
    return words[len(pattern) :], variable


def _mobile_request(command: str) -> Request:
    words, cli = _mobile_lookup(command)
    ref = "$" + cli
    if words[:1] == ["set"]:
        _check_bootstrap(words, cli)
        return b"", "ready"
    if len(words) == 8:
        _match_script(
            words, ["printf", words[1], words[2], ";", "exec", ref, "app-server", "proxy"]
        )
        return _marker(words[1], words[2], literal=True), "proxy"
    _match_script(words, ["printf", "%s\\n", "$(uname -s)", ";", ref, "--version"])
    return b"", "platform-version"


def _check_bootstrap(words: list[str], cli: str) -> None:
    """Client launch, loop and signal syntax may only query existing readiness."""
    assignments = [
        word for word in words if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*=.*", word, re.DOTALL)
    ]
    if len(assignments) != 5:
        raise UnsupportedCommand()
    control, control_value = _binding(assignments[0])
    log, log_value = _binding(assignments[1])
    child, child_value = _binding(assignments[2])
    retries, count = _binding(assignments[3])
    decrement, decrement_value = _binding(assignments[4])
    if len({cli, control, log, child, retries}) != 5:
        raise UnsupportedCommand()
    if control_value != "${CODEX_HOME:-$HOME/.codex}/app-server-control":
        raise UnsupportedCommand()
    if log_value not in (
        "$" + control + "/app-server.log",
        "${" + control + "}/app-server.log",
        "${CODEX_HOME:-$HOME/.codex}/app-server-control/app-server.log",
    ):
        raise UnsupportedCommand()
    if child_value != "$!" or decrement != retries or decrement_value != "$":
        raise UnsupportedCommand()
    if not re.fullmatch(r"[1-9][0-9]{0,2}", count) or int(count) > 300:
        raise UnsupportedCommand()
    for variable in (control, log, child, retries):
        words = ["$" + variable if word == "${" + variable + "}" else word for word in words]
    sleep_positions = [i for i, word in enumerate(words) if word == "sleep"]
    if len(sleep_positions) != 1 or sleep_positions[0] + 1 >= len(words):
        raise UnsupportedCommand()
    delay = words[sleep_positions[0] + 1]
    if not re.fullmatch(r"(?:0\.[0-9]{1,3}|1(?:\.0{1,3})?)", delay) or not 0 < float(delay) <= 1:
        raise UnsupportedCommand()
    # Compare normalized tokens, including all operators. The only variable
    # fields were checked above. Labels are internal and never interpreted.
    grammar = """
    set -e ; umask 077 ; CONTROL ; LOG ;
    mkdir -p $control ;
    if ! $cli app-server proxy < /dev/null > /dev/null 2 >& 1 ; then ;
    nohup $cli app-server --listen unix:// < /dev/null > $log 2 >& 1 &
    CHILD ; RETRIES ;
    while [ $retries -gt 0 ] ; do ;
    if $cli app-server proxy < /dev/null > /dev/null 2 >& 1 ; then ;
    exit 0 ; fi ;
    if ! kill -0 $child 2 > /dev/null ; then ;
    cat $log >& 2 ; exit 1 ; fi ;
    DECREMENT (( retries - 1 )) ; sleep DELAY ;
    done ; cat $log >& 2 ; exit 1 ; fi
    """
    fields = dict(
        zip(["CONTROL", "LOG", "CHILD", "RETRIES", "DECREMENT"], assignments, strict=True)
    )
    fields.update(
        {
            "$control": "$" + control,
            "$cli": "$" + cli,
            "$log": "$" + log,
            "$retries": "$" + retries,
            "$child": "$" + child,
            "retries": retries,
            "DELAY": delay,
        }
    )
    pattern = [fields.get(word, word) for word in grammar.split()]
    # A background operator terminates its command; the following newline may
    # also appear as a separator token. Normalize just that reviewed spelling.
    words = [
        word for i, word in enumerate(words) if not (word == ";" and i and words[i - 1] == "&")
    ]
    _match_script(words, pattern)


def parse(command: object) -> Request:
    if (
        not isinstance(command, str)
        or not command
        or len(command) > 16384
        or not command.isascii()
        or "\0" in command
    ):
        raise UnsupportedCommand
    try:
        return _unwrap(command)
    except ValueError:
        raise UnsupportedCommand from None


def _unwrap(command: str) -> Request:
    nonce = b""
    if command.startswith("/bin/sh -c "):
        nonce, command = mobile_frame(command)
    elif command.startswith("sh -c "):
        words = shlex.split(command)
        if len(words) != 5 or words[:2] != ["sh", "-c"] or words[3] != "sh":
            raise UnsupportedCommand()
        # The outer script is deliberately not evaluated; only the payload's
        # bounded nonce and fixed supported operation have meaning to ingress.
        command = words[4]
        if command.startswith("exec /bin/sh -c "):
            inner = shlex.split(command[len("exec ") :])
            if len(inner) != 3 or inner[:2] != ["/bin/sh", "-c"]:
                raise UnsupportedCommand()
            try:
                return _mobile_request(inner[2])
            except UnsupportedCommand:
                pass
            if inner[2].lstrip().startswith("export "):
                nonce, command = mobile_frame(command[len("exec ") :])
                return _operation(nonce, command)
            command = inner[2]
        match = re.match(r"^printf '%b' '((?:\\[0-7]{3}){8})'; ", command)
        if match is None:
            raise UnsupportedCommand()
        nonce = bytes(int(match[1][i + 1 : i + 4], 8) for i in range(0, 32, 4))
        command = command[match.end() :]
        if not command.startswith(PATH_PREFIX):
            raise UnsupportedCommand()
        command = command[len(PATH_PREFIX) :]
    return _operation(nonce, command)


def desktop_bootstrap_uid(command: str) -> None:
    """Recognize the desktop's UID-prefixed readiness template as inert data."""
    words = _script_words(command)
    if len(words) < 13:
        raise UnsupportedCommand()
    binding = re.fullmatch(r"([A-Za-z_][A-Za-z0-9_]{0,63})=\$", words[0])
    if binding is None:
        raise UnsupportedCommand()
    variable = binding[1]
    if variable in {"PATH", "HOME", "CODEX_HOME", "BASH_ENV", "ENV", "SHELL", "SSH_AUTH_SOCK"}:
        raise UnsupportedCommand()
    # Both escaped spellings occur across the client's shell serialization
    # layers. Only the fixed UID line is emitted; printf is never evaluated.
    if words[10] not in {r"%s\n", r"%s\\n"}:
        raise UnsupportedCommand()
    prefix: list[str | None] = [
        variable + "=$",
        "(",
        "id",
        "-u",
        ")",
        "||",
        "exit",
        "1",
        ";",
        "printf",
        words[10],
        "$" + variable,
        ";",
    ]
    body = _script_words(bootstrap("codex"))
    if body.count("$(id -u)") != 1:
        raise UnsupportedCommand()
    body[body.index("$(id -u)")] = "$" + variable
    _match_script(words, [*prefix, *body])


def _operation(nonce: bytes, command: str) -> Request:
    # The installed desktop uses shell quoting even for the simple CLI name.
    for cli in ("codex", "'codex'"):
        if command == cli + " --version":
            return nonce, "version"
        if command == ("if command -v " + cli + " >/dev/null 2>&1; then exit 0; fi; exit 86"):
            return nonce, "ready"
        if command in (bootstrap(cli), bootstrap(cli).replace("'unix://'", "unix://")):
            return nonce, "ready"
        if command == AGENT_SETUP + " && exec " + cli + " app-server proxy":
            return nonce, "proxy"
    if command in ("codex app-server proxy", "exec codex app-server proxy"):
        return nonce, "proxy"
    if command == "uname -s":
        return nonce, "platform"
    if command == 'pkill -9 -U "$(id -u)" -f ' + shlex.quote("codex.* app-server.* --listen"):
        return nonce, "restart-proxy"
    desktop_bootstrap_uid(command)
    return nonce, "bootstrap-uid"
