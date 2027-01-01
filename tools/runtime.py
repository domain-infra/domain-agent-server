"""Build the reviewed wheel and resolve the runtime offline from pinned inputs."""

import hashlib
import io
import json
import subprocess
import tomllib
import zipfile
from pathlib import Path, PurePosixPath
from tempfile import TemporaryDirectory
from typing import Literal

from domain_devtools.administration import Revision


def dependency(lock: str, wheel: Path) -> bytes:
    packages = tomllib.loads(lock)["package"]
    (package,) = [row for row in packages if row["name"] == "websockets"]
    name = f"websockets-{package['version']}-py3-none-any.whl"
    (entry,) = [item for item in package["wheels"] if item["url"].endswith("/" + name)]
    if (
        wheel.name != name
        or wheel.is_symlink()
        or not wheel.is_file()
        or wheel.stat().st_size != entry["size"]
    ):
        raise ValueError("Unexpected dependency")
    data = wheel.read_bytes()
    if "sha256:" + hashlib.sha256(data).hexdigest() != entry["hash"]:
        raise ValueError("Dependency verification failed")
    return data


def bundle(*wheels: bytes, release: dict[str, str] | None = None) -> bytes:
    """Combine complete selected distributions without installers or checkout paths."""
    contents = {"__main__.py": b"from domain_agent_server.controller import main\nmain()\n"}
    if release is not None:
        contents = {
            "__main__.py": b"from domain_agent_server_maintenance.recovery import main\nmain()\n",
            "release.json": json.dumps(release, sort_keys=True).encode("ascii"),
        }
    for wheel in wheels:
        with zipfile.ZipFile(io.BytesIO(wheel)) as source:
            for member in source.infolist():
                if member.is_dir():
                    continue
                path = PurePosixPath(member.filename)
                if (
                    path.is_absolute()
                    or str(path) != member.filename
                    or ".." in path.parts
                    or member.filename in contents
                    or "\\" in member.filename
                    or member.filename.endswith((".so", ".pyd"))
                    or path.parts[0].endswith(".data")
                ):
                    raise ValueError("Invalid dependency entry")
                contents[member.filename] = source.read(member)
    target = io.BytesIO()
    with zipfile.ZipFile(target, "w") as archive:
        for name, body in sorted(contents.items()):
            info = zipfile.ZipInfo(name)
            info.create_system = 3
            info.external_attr = 0o100644 << 16
            archive.writestr(info, body)
    return target.getvalue()


def compile_wheel(project: Path, artifacts: Path) -> None:
    subprocess.run(
        ["uv", "build", "--offline", "--no-sources", "--wheel", "--out-dir", artifacts],
        cwd=project,
        check=True,
        capture_output=True,
        timeout=60,
    )


def build(
    revision: Revision, selection: Path | Literal["administration", "maintenance"], work: Path
) -> Path:
    """Build the app and stage just the runtime selected by the committed lock."""
    project = work / "project"
    artifacts = work / "wheels"
    artifacts.mkdir()
    if isinstance(selection, Path):
        wheel = selection
        options = ["--no-dev"]
        role = "domain-agent-server-ingress"
    else:
        wheel = None
        options = ["--only-group", selection]
        role = f"domain-agent-server-{selection}"
    members = ["packages/" + role]
    if wheel is not None:
        members.extend(["LICENSE", "LICENSE.guard", "src/domain_agent_server"])
    for path in revision.files("pyproject.toml", "uv.lock", *members):
        dest = project / path
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(revision.read(path).encode())
    result = subprocess.run(
        [
            "uv",
            "export",
            "--frozen",
            "--offline",
            *options,
            "--no-emit-project",
            "--format",
            "pylock.toml",
        ],
        cwd=project,
        check=True,
        capture_output=True,
        timeout=60,
    )
    locked = tomllib.loads((project / "uv.lock").read_text())["package"]
    (local,) = [item for item in locked if item["name"] == role]
    built = False
    for package in tomllib.loads(result.stdout.decode())["packages"]:
        if package["name"] == role:
            if package["directory"] != {"path": "packages/" + role, "editable": False} or built:
                raise ValueError("Unexpected local distribution")
            compile_wheel(project / "packages" / role, artifacts)
            expected = f"{role.replace('-', '_')}-{local['version']}-py3-none-any.whl"
            if not (artifacts / expected).is_file():
                raise ValueError("Local distribution differs from lock")
            built = True
            continue
        if wheel is not None and package["name"] == "websockets":
            (artifacts / wheel.name).write_bytes(dependency(revision.read("uv.lock"), wheel))
            continue
        module = package["name"].replace("-", "_")
        filename = f"{module}-{package['version']}-py3-none-any.whl"
        entry = package["archive"]
        path = Path(".local/tooling") / filename
        source = revision.root / path
        if (
            Path(filename).name != filename
            or not module.startswith("domain_")
            or entry["path"] != str(path)
            or source.resolve() != source
            or not source.is_file()
        ):
            raise ValueError("Unexpected protocol source")
        data = source.read_bytes()
        if hashlib.sha256(data).hexdigest() != entry["hashes"]["sha256"]:
            raise ValueError("Unexpected protocol bytes")
        with (artifacts / filename).open("xb") as output:
            output.write(data)
    if not built:
        raise ValueError("Missing local distribution")
    if wheel is not None:
        compile_wheel(project, artifacts)
    return artifacts


def maintenance_program(revision: Revision, release: dict[str, str]) -> bytes:
    """Build the independent recovery release from its own locked group."""
    with TemporaryDirectory() as temp:
        directory = build(revision, "maintenance", Path(temp).resolve())
        return bundle(
            *(path.read_bytes() for path in sorted(directory.glob("*.whl"))), release=release
        )


def controller(revision: Revision, wheel: Path, work: Path) -> bytes:
    directory = build(revision, wheel, work)
    return bundle(*(path.read_bytes() for path in sorted(directory.glob("*.whl"))))
