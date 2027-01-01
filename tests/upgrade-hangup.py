"""Exercise EXIT traps after a real Linux PTY disappears. No Docker or host services."""
import os
import pty
import signal
import tempfile
import time
from pathlib import Path

import subprocess

if "FC_V199_ROOT" in os.environ:
    ROOT = Path(os.environ["FC_V199_ROOT"]).resolve()
else:
    fixture = tempfile.TemporaryDirectory()
    ROOT = Path(fixture.name)
    repo = Path(__file__).resolve().parents[1]
    for name in ("VERSION", "panel_install.sh", "install.sh", "docker-compose-v4.yml"):
        (ROOT / name).write_bytes(subprocess.check_output(
            ["git", "show", "v1.9.9:" + name], cwd=repo))
assert (ROOT / "VERSION").read_text().strip() == "1.9.9"

HARNESS = r"""
set -eu
source "$1"
cd "$2"
target=$3 fault=$4
# Keep the parent alive to collect the upgrade subshell's exit status.
trap : HUP
mktemp() {
  local path
  path=$(command mktemp "$@") || return 1
  if [[ $path == *'/.backup-'* ]]; then
    case $fault in
      full) ln -s /dev/full "$path/rollback.log" ;;
      closed) mkdir "$path/rollback.log" ;;
    esac
  fi
  echo "$path"
}
disconnect_here() {
  echo stopped > state
  echo "$BASHPID" > ready
  for ((i=0; i<300; i++)); do [[ ! -f closed ]] || break; sleep 0.01; done
  return 1
}
recover() {
  [[ ! -t 0 && ! -t 1 && ! -t 2 ]] || return 1
  echo "recovery output" || return 1
  echo "recovery diagnostic" >&2 || return 1
  [[ $fault != failed-recovery ]] || return 1
  echo running > state
}

if [[ $target == panel ]]; then
  SCRIPT_DIR=$PWD
  check_docker(){ :; }
  check_panel_source(){ installed=1.2.7; }
  prepare_local_images(){ :; }
  export_migration_sql(){ :; }
  check_compose_images(){ :; }
  check_panel_ports(){ :; }
  start_panel_apps() {
    if [[ $1 == 1.9.9 ]]; then disconnect_here; return; fi
    cmp original docker-compose.yml && recover
  }
  update_panel
else
  INSTALL_DIR=$PWD
  BINARY_FILE=$PWD/new
  NODE_HEALTH_INTERVAL=0 NODE_HEALTH_CHECKS=1
  node_process_matches(){ cmp original gost; }
  systemctl() {
    case "$1" in
      stop) echo stopped > state ;;
      start) if cmp -s gost new; then disconnect_here; else recover; fi ;;
      is-active) grep -qx running state ;;
      show) echo 0 ;;
      reset-failed) : ;;
      *) return 1 ;;
    esac
  }
  update_gost
fi
"""


def check(target, fault):
    with tempfile.TemporaryDirectory() as tmp:
        cwd = Path(tmp)
        if target == "panel":
            script = ROOT / "panel_install.sh"
            active = cwd / "docker-compose.yml"
            original = (ROOT / "docker-compose-v4.yml").read_bytes().replace(b":1.9.9}", b":1.2.7}")
            (cwd / ".env").write_text("fixture\n")
        else:
            script = ROOT / "install.sh"
            active = cwd / "gost"
            original = b"#!/bin/sh\necho FluxChain Node 1.2.7\n"
            (cwd / "new").write_bytes(original.replace(b"1.2.7", b"1.9.9"))
            for name in ("config.json", "gost.json"):
                (cwd / name).write_text("{}\n")
        active.write_bytes(original)
        active.chmod(0o755)
        (cwd / "original").write_bytes(original)
        pid, master = pty.fork()
        if not pid:
            os.execvp("bash", ["bash", "-c", HARNESS, "pty-test", str(script), tmp, target, fault])
        try:
            for _ in range(500):
                if (cwd / "ready").exists() and (cwd / "ready").stat().st_size:
                    break
                time.sleep(0.01)
            assert (cwd / "ready").exists() and active.read_bytes() != original, (target, fault)
        finally:
            os.close(master)
        # Linux can deliver the terminal hangup to the session leader alone.
        # Exercise both the signalled subshell and the failed-command exit path.
        if fault == "normal":
            try:
                os.kill(int((cwd / "ready").read_text()), signal.SIGHUP)
            except ProcessLookupError:
                pass
        (cwd / "closed").touch()
        for _ in range(800):
            child, status = os.waitpid(pid, os.WNOHANG)
            if child:
                break
            time.sleep(0.01)
        else:
            os.kill(pid, signal.SIGKILL)
            os.waitpid(pid, 0)
            raise TimeoutError(target)
        rc = os.waitstatus_to_exitcode(status)
        assert rc == 129 or (rc == 1 and fault != "normal"), (target, fault, rc)
        assert active.read_bytes() == original, (target, fault, "version rollback")
        expected = "stopped" if fault == "failed-recovery" else "running"
        assert (cwd / "state").read_text().strip() == expected, (target, fault, expected)
        if fault in ("normal", "failed-recovery"):
            log, = cwd.glob(".backup-*/rollback.log")
            assert log.stat().st_mode & 0o777 == 0o600
            output = log.read_text()
            assert "recovery output" in output and "recovery diagnostic" in output
            if fault == "failed-recovery":
                assert output.splitlines()[-1].startswith("未能确认")
            else:
                assert output.splitlines()[-1].startswith("已恢复")
        print("PASS closed PTY", target, fault)


if __name__ == "__main__":
    for kind in ("panel", "node"):
        for mode in ("normal", "closed", "full", "failed-recovery"):
            check(kind, mode)
