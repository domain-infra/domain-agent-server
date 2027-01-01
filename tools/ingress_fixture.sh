#!/bin/bash
# Run only from a trusted clean source export in the disposable offline guest.
set -euo pipefail
umask 077
test "${1:-}" = --disposable
test "$(id -u)" = 0
test "$(hostname)" = fixture
test "$(systemd-detect-virt --vm)" = kvm
test -z "$(ip route show default)"
test -z "$(ip -6 route show default)"
test -z "$(ss -H -lt 'sport = :23691')"
test -f tools/qualify_ingress.py
source_dir=$PWD
test -x /opt/codex-test-0.177.4/bin/codex
controller=$(id -u codex-lab)
test "$controller" -ge 1002
test "$(id -G codex-lab)" = "$(id -g codex-lab)"
if getent passwd native-lab >/dev/null || getent group native-lab >/dev/null; then exit 1; fi
root=/run/client-test
unit=fixture-ingress.service
test "$(findmnt -n -o FSTYPE -T /run)" = tmpfs
test "$(systemctl show "$unit" -p LoadState --value)" = not-found
mkdir -m 0755 "$root"
identity=$(stat -c '%d:%i:%u' "$root")
login=
started=false
cleanup_ingress() {
    set -e
    if "$started"; then
        systemctl stop "$unit" >/dev/null 2>&1 || test "$(systemctl show "$unit" -p LoadState --value)" = not-found
    fi
    if test -n "$login"; then
        test "$(id -u native-lab)" = "$login"
        if pgrep -u "$login" >/dev/null; then echo "test login still busy" >&2; exit 1; fi
        userdel native-lab
    fi
    test "$(stat -c '%d:%i:%u' "$root")" = "$identity"
    test "$(findmnt -n -o TARGET -T "$root")" = /run
    rm -rf --one-file-system -- "$root"
}
trap cleanup_ingress EXIT
useradd --no-create-home --user-group --home-dir "$root/home" --shell /bin/sh --password '*' native-lab
login=$(id -u native-lab)
install -d -m 0700 -o native-lab -g native-lab "$root/home"
install -d -m 0700 -o codex-lab -g codex-lab "$root/client"
install -d -m 2710 -o codex-lab -g native-lab "$root/peer"
python3 -IB -m venv --without-pip "$root/venv"
site=$("$root/venv/bin/python" -IB -c 'import sysconfig;print(sysconfig.get_path("purelib"))')
install -d -m 0755 "$site/domain_agent_server"
install -m 0644 src/domain_agent_server/*.py "$site/domain_agent_server/"
install -m 0644 tools/qualify_ingress.py "$root/"
chmod -R a+rX "$root/venv"
for name in host client/authorized client/other; do
    ssh-keygen -q -t ed25519 -N '' -C fixture -f "$root/$name"
done
chown codex-lab:codex-lab "$root/client/"*
printf '[127.0.0.1]:23691 ' >"$root/known_hosts"
cat "$root/host.pub" >>"$root/known_hosts"
chmod 0644 "$root/known_hosts"
cat > "$root/config" <<EOF
ListenAddress 127.0.0.1
Port 23691
PidFile $root/pid
HostKey $root/host
AuthorizedKeysFile none
AuthorizedKeysCommand /usr/bin/python3 -IB $root/peer/ingress.pyz keys
AuthorizedKeysCommandUser native-lab
ExposeAuthInfo yes
AllowUsers native-lab
AuthenticationMethods publickey
PasswordAuthentication no
KbdInteractiveAuthentication no
UsePAM no
PermitRootLogin no
PermitUserEnvironment no
PermitUserRC no
PermitTTY no
DisableForwarding yes
LogLevel QUIET
ForceCommand /usr/bin/python3 -IB $root/peer/ingress.pyz client
EOF
/usr/sbin/sshd -t -f "$root/config"
systemd-run --quiet --collect --unit="$unit" --property=RuntimeMaxSec=200 --property=StandardError=null --property=StandardOutput=null /usr/sbin/sshd -D -e -f "$root/config"
started=true
for _ in {1..40}; do
    if test -e "$root/pid"; then break; fi
    sleep 0.1
done
test "$(ss -H -ltn 'sport = :23691' | awk '{print $4}')" = 127.0.0.1:23691
cd "$root"
# Socket metadata matches, but the kernel sees a different listener.
timeout -k 3 20 "$root/venv/bin/python" -IB "$root/qualify_ingress.py" \
    --disposable --login-uid "$login" --wrong-peer
runuser -u codex-lab -- env -i PATH=/usr/bin:/bin HOME=/home/codex-lab LANG=C.UTF-8 \
    timeout -k 3 100 "$root/venv/bin/python" -IB "$root/qualify_ingress.py" --disposable --login-uid "$login"
if test "${2:-}" = --native; then
    # Include the same pinned dispatch protocol as the controller archive.
    protocols=$(python3 -IB - "$source_dir/uv.lock" <<'PROTOCOL'
import hashlib, re, sys, tomllib
from pathlib import Path
lock=Path(sys.argv[1])
packages=tomllib.loads(lock.read_text())["package"]
for project in ("domain-delegation","domain-notifications","domain-config","domain-records"):
    package, = [p for p in packages if p["name"] == project]
    wheel, = package["wheels"]
    name = wheel["filename"]
    if not re.fullmatch(project.replace("-","_")+r"-[0-9]+[.][0-9]+[.][0-9]+-py3-none-any[.]whl", name):
        raise SystemExit(1)
    if package["source"]["path"] != ".local/tooling/" + name:
        raise SystemExit(1)
    if "sha256:"+hashlib.sha256((lock.parent/".local/tooling"/name).read_bytes()).hexdigest()!=wheel["hash"]:
        raise SystemExit(1)
    print(name)
PROTOCOL
)
    while IFS= read -r protocol; do
        install -m 0600 -o codex-lab -g codex-lab "$source_dir/.local/tooling/$protocol" "$root/client/$protocol"
    done <<<"$protocols"
    wheel=websockets-16.0-py3-none-any.whl
    install -m 0600 -o codex-lab -g codex-lab "$source_dir/$wheel" "$root/client/$wheel"
    install -d -m 0700 -o codex-lab -g codex-lab "$root/client/domain_agent_server"
    install -m 0600 -o codex-lab -g codex-lab "$source_dir"/src/domain_agent_server/*.py "$root/client/domain_agent_server/"
    install -m 0600 -o codex-lab -g codex-lab "$source_dir"/tools/qualify_{native,ingress,stock,threads}.py "$root/client/"
    install -m 0600 -o codex-lab -g codex-lab "$source_dir/uv.lock" "$root/client/uv.lock"
    cd "$root/client"
    runuser -u codex-lab -- env -i PATH=/usr/bin:/bin HOME=/home/codex-lab LANG=C.UTF-8 \
        timeout -k 3 70 python3 -IB - "$login" <<'NATIVE'
from pathlib import Path
import hashlib,os,subprocess,sys,tomllib
wheel=Path("websockets-16.0-py3-none-any.whl")
package,=[p for p in tomllib.loads(Path("uv.lock").read_text())["package"] if p["name"]=="websockets"]
entry,=[item for item in package["wheels"] if item["url"].endswith("/"+wheel.name)]
if "sha256:"+hashlib.sha256(wheel.read_bytes()).hexdigest()!=entry["hash"]:
    raise SystemExit(1)
protocols=[]
for project in ("domain-delegation","domain-notifications","domain-config","domain-records"):
    dep,=[p for p in tomllib.loads(Path("uv.lock").read_text())["package"] if p["name"]==project]
    protocol=Path(dep["wheels"][0]["filename"])
    if "sha256:"+hashlib.sha256(protocol.read_bytes()).hexdigest()!=dep["wheels"][0]["hash"]:
        raise SystemExit(1)
    protocols.append(str(protocol.absolute()))
if not Path("domain_agent_server/models.py").is_file():
    raise SystemExit("Controller modules unavailable")
subprocess.run([sys.executable,"-IB","-m","venv","--without-pip","venv"],check=True)
python=Path("venv/bin/python").absolute()
site,=(Path("venv/lib")).glob("python*/site-packages")
(site/"fixture.pth").write_text("\n".join(protocols)+"\n"+str(wheel.absolute())+"\n"+str(Path.cwd())+"\n")
os.execv(python,[str(python),"-IB","qualify_native.py","--disposable","--package","/opt/codex-test-0.177.4","--login-uid",sys.argv[1]])
NATIVE
fi
