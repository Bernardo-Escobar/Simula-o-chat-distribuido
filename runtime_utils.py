from __future__ import annotations

import os
import signal
import time
from pathlib import Path
from typing import Iterable, Set


PID_DIR_NAME = ".runtime"


def _pid_dir(base: Path) -> Path:
    path = base / PID_DIR_NAME
    path.mkdir(exist_ok=True)
    return path


def _pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False

    # Um processo zombie já terminou e não mantém portas abertas; tratá-lo como
    # vivo faria a limpeza esperar/forçar kill desnecessariamente até o pai dar wait().
    stat_path = Path("/proc") / str(pid) / "stat"
    if stat_path.exists():
        try:
            fields = stat_path.read_text(encoding="utf-8", errors="replace").split()
            if len(fields) >= 3 and fields[2] == "Z":
                return False
        except OSError:
            pass

    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False
    return True


def _linux_process_is_project_node(pid: int, base: Path) -> bool:
    """Confirma em Linux que o PID é um no.py executado nesta pasta do projeto."""
    proc = Path("/proc") / str(pid)
    if not proc.exists():
        return False
    try:
        cwd = Path(os.readlink(proc / "cwd")).resolve()
        raw = (proc / "cmdline").read_bytes()
        argv = [
            item.decode("utf-8", errors="replace")
            for item in raw.split(b"\x00")
            if item
        ]
    except (OSError, PermissionError):
        return False

    # Não basta procurar a substring "no.py": um shell que contém esse texto
    # em um comando também apareceria no /proc. Exigimos um argumento cujo nome
    # de arquivo seja exatamente no.py (ex.: python no.py --id 2 ...).
    has_node_script = any(Path(arg).name == "no.py" for arg in argv[1:])
    return cwd == base.resolve() and has_node_script


def _registered_pids(base: Path) -> Set[int]:
    result: Set[int] = set()
    directory = _pid_dir(base)
    for path in directory.glob("node_*.pid"):
        try:
            pid = int(path.read_text(encoding="utf-8").strip())
        except (OSError, ValueError):
            path.unlink(missing_ok=True)
            continue
        if pid != os.getpid():
            result.add(pid)
    return result


def _linux_discovered_pids(base: Path) -> Set[int]:
    """Encontra inclusive nós de versões antigas que ainda não criavam PID file."""
    proc = Path("/proc")
    if not proc.exists():
        return set()

    result: Set[int] = set()
    for entry in proc.iterdir():
        if not entry.name.isdigit():
            continue
        pid = int(entry.name)
        if pid == os.getpid():
            continue
        if _linux_process_is_project_node(pid, base):
            result.add(pid)
    return result


def _safe_to_kill_registered(pid: int, base: Path) -> bool:
    # Em Linux podemos validar o comando/cwd para evitar matar um PID reciclado.
    if Path("/proc").exists():
        return _linux_process_is_project_node(pid, base)
    # Em outros sistemas, o PID veio de um arquivo criado pelo próprio projeto.
    return True


def _terminate(pid: int, timeout: float = 1.3) -> bool:
    if not _pid_alive(pid):
        return True
    try:
        os.kill(pid, signal.SIGTERM)
    except (ProcessLookupError, OSError):
        return True

    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if not _pid_alive(pid):
            return True
        time.sleep(0.05)

    # SIGKILL não existe de forma útil em todas as plataformas. Quando existir,
    # usamos apenas como último recurso para liberar portas esquecidas.
    sigkill = getattr(signal, "SIGKILL", None)
    if sigkill is not None:
        try:
            os.kill(pid, sigkill)
        except (ProcessLookupError, OSError):
            return True
        time.sleep(0.08)
    return not _pid_alive(pid)


def cleanup_nodes(base: Path, *, verbose: bool = True) -> int:
    """Encerra nós antigos desta cópia do projeto e remove PID files obsoletos."""
    base = base.resolve()
    registered = _registered_pids(base)
    discovered = _linux_discovered_pids(base)
    candidates = sorted(registered | discovered)

    killed = 0
    for pid in candidates:
        if pid in registered and not _safe_to_kill_registered(pid, base):
            continue
        if pid in discovered or _safe_to_kill_registered(pid, base):
            if _terminate(pid):
                killed += 1

    for path in _pid_dir(base).glob("node_*.pid"):
        try:
            pid = int(path.read_text(encoding="utf-8").strip())
        except (OSError, ValueError):
            pid = -1
        if not _pid_alive(pid) or pid in candidates:
            path.unlink(missing_ok=True)

    if verbose:
        if killed:
            print(f"Limpeza automática: {killed} nó(s) antigo(s) encerrado(s).")
        else:
            print("Limpeza automática: nenhum nó antigo em execução.")
    return killed


def cleanup_outputs(base: Path, *, verbose: bool = True) -> None:
    """Limpa somente saídas temporárias; a pasta evidencias/ nunca é apagada."""
    logs_dir = base / "logs"
    snapshots_dir = base / "snapshots"
    logs_dir.mkdir(exist_ok=True)
    snapshots_dir.mkdir(exist_ok=True)

    removed = 0
    for pattern_dir, pattern in ((logs_dir, "node_*.log"), (snapshots_dir, "S-*.json")):
        for path in pattern_dir.glob(pattern):
            path.unlink(missing_ok=True)
            removed += 1
    if verbose:
        print(f"Limpeza de saídas: {removed} arquivo(s) temporário(s) removido(s).")


def claim_node_slot(base: Path, node_id: int) -> Path:
    """Garante que não existam duas instâncias do MESMO ID nesta pasta."""
    base = base.resolve()
    path = _pid_dir(base) / f"node_{int(node_id)}.pid"
    if path.exists():
        try:
            old_pid = int(path.read_text(encoding="utf-8").strip())
        except (OSError, ValueError):
            old_pid = -1
        if old_pid > 0 and old_pid != os.getpid() and _pid_alive(old_pid):
            if _safe_to_kill_registered(old_pid, base):
                _terminate(old_pid)
        path.unlink(missing_ok=True)

    path.write_text(str(os.getpid()), encoding="utf-8")
    return path


def release_node_slot(path: Path | None) -> None:
    if path is None:
        return
    try:
        current = int(path.read_text(encoding="utf-8").strip())
    except (OSError, ValueError):
        current = -1
    if current == os.getpid():
        path.unlink(missing_ok=True)
