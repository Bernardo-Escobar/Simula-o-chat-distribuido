from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
import time
from pathlib import Path
from typing import Dict, List, Tuple

from runtime_utils import cleanup_nodes, cleanup_outputs


BASE = Path(__file__).resolve().parent
POST_REELECTION_TEXT = "Mensagem após possível reeleição"
DELIVERY_RE = re.compile(r"DELIVER G(\d+) autor=(\d+): (.*)$")
FAILOVER_STABILITY_WINDOW = 4.2


def generate_config(n: int, path: Path, base_port: int = 5000) -> None:
    config = {
        "descricao": "Catálogo estático de endereços. Não é usado como canal de coordenação em runtime.",
        "nos": [
            {"id": i, "host": "127.0.0.1", "porta": base_port + i}
            for i in range(1, n + 1)
        ],
    }
    path.write_text(json.dumps(config, indent=2, ensure_ascii=False), encoding="utf-8")


def parse_deliveries(log_path: Path) -> List[Tuple[int, int, str]]:
    deliveries: List[Tuple[int, int, str]] = []
    if not log_path.exists():
        return deliveries
    for line in log_path.read_text(encoding="utf-8", errors="replace").splitlines():
        match = DELIVERY_RE.search(line)
        if match:
            deliveries.append((int(match.group(1)), int(match.group(2)), match.group(3)))
    return deliveries


def read_log(log_path: Path) -> str:
    if not log_path.exists():
        return ""
    return log_path.read_text(encoding="utf-8", errors="replace")


def current_sequences(logs_dir: Path, node_ids: List[int]) -> Dict[int, List[Tuple[int, int, str]]]:
    return {node_id: parse_deliveries(logs_dir / f"node_{node_id}.log") for node_id in node_ids}


def all_equal_nonempty(sequences: Dict[int, List[Tuple[int, int, str]]]) -> bool:
    if not sequences:
        return False
    values = list(sequences.values())
    return bool(values[0]) and all(value == values[0] for value in values[1:])


def snapshot_is_complete(snapshot_path: Path, expected_nodes: int) -> bool:
    try:
        data = json.loads(snapshot_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return False

    nodes = data.get("nodes", {})
    if len(nodes) != expected_nodes:
        return False

    # Em uma malha lógica completa com N nós, cada estado local registra N-1
    # canais de entrada. Isso fornece uma checagem adicional do Chandy-Lamport.
    expected_channels = expected_nodes * max(0, expected_nodes - 1)
    channel_count = sum(len(result.get("channels", {})) for result in nodes.values())
    return channel_count == expected_channels


def latest_complete_snapshot(snapshots_dir: Path, expected_nodes: int) -> Path | None:
    paths = sorted(snapshots_dir.glob("S-*.json"), key=lambda p: p.stat().st_mtime)
    for path in reversed(paths):
        if snapshot_is_complete(path, expected_nodes):
            return path
    return None


def has_post_failover_message(deliveries: List[Tuple[int, int, str]]) -> bool:
    return any(text == POST_REELECTION_TEXT for _, _, text in deliveries)


def new_leader_was_elected(logs_dir: Path, new_leader: int) -> bool:
    text = read_log(logs_dir / f"node_{new_leader}.log")
    return f"nó {new_leader} tornou-se COORDENADOR" in text


def false_timeout_for_new_leader(logs_dir: Path, active_ids: List[int], new_leader: int) -> bool:
    needle = f"Timeout do líder {new_leader}. Disparando Bully."
    return any(needle in read_log(logs_dir / f"node_{node_id}.log") for node_id in active_ids)


def print_summary(logs_dir: Path, active_ids: List[int]) -> Dict[int, List[Tuple[int, int, str]]]:
    sequences = current_sequences(logs_dir, active_ids)
    print("\nResumo das filas de ordem global:")
    for node_id in active_ids:
        deliveries = sequences[node_id]
        print(f"  nó {node_id}: {[seq for seq, _, _ in deliveries]}")
    return sequences


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Inicializa vários nós como processos independentes e valida o cenário automaticamente"
    )
    parser.add_argument("--nos", type=int, default=3, help="Quantidade de nós")
    parser.add_argument(
        "--duracao",
        type=float,
        default=25.0,
        help="Timeout MÁXIMO do teste em segundos (o teste termina antes quando as condições são satisfeitas)",
    )
    parser.add_argument("--demo", action="store_true", help="Nós enviam mensagens automaticamente")
    parser.add_argument(
        "--falha-lider",
        action="store_true",
        help="Derruba o maior ID após as mensagens iniciais e valida reeleição Bully + mensagem pós-failover",
    )
    parser.add_argument("--porta-base", type=int, default=5000)
    parser.add_argument("--config", default="nos.json")
    args = parser.parse_args()

    if not 1 <= args.nos <= 50:
        raise SystemExit("--nos deve estar entre 1 e 50")
    if args.falha_lider and args.nos < 2:
        raise SystemExit("--falha-lider exige pelo menos 2 nós")
    if args.falha_lider and not args.demo:
        raise SystemExit("--falha-lider deve ser usado junto com --demo")
    if args.duracao <= 0:
        raise SystemExit("--duracao deve ser maior que zero")

    # Todo teste automático começa de ambiente limpo. Isso evita processos
    # esquecidos, portas ocupadas e logs/snapshots de uma execução anterior.
    cleanup_nodes(BASE)
    cleanup_outputs(BASE)

    config_path = BASE / args.config
    generate_config(args.nos, config_path, args.porta_base)

    logs_dir = BASE / "logs"
    snapshots_dir = BASE / "snapshots"

    cmd_base = [sys.executable, str(BASE / "no.py")]
    processes: Dict[int, subprocess.Popen] = {}

    print(f"Iniciando {args.nos} processos independentes...")
    for node_id in range(1, args.nos + 1):
        cmd = cmd_base + ["--id", str(node_id), "--config", str(config_path), "--headless"]
        if args.demo:
            cmd.append("--demo")
        if args.falha_lider:
            # O snapshot é validado nos testes normais. No failover ele seria
            # iniciado depois da queda e ficaria esperando o nó morto, atrasando a
            # mensagem que precisa provar a continuidade após a eleição.
            cmd.append("--skip-demo-snapshot")

        process = subprocess.Popen(
            cmd,
            cwd=BASE,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.STDOUT,
        )
        processes[node_id] = process
        time.sleep(0.07)

    initial_leader = max(processes)
    leader_killed = False
    failure_reason = ""
    completed_reason = ""
    stability_started: float | None = None
    deadline = time.monotonic() + args.duracao

    try:
        while time.monotonic() < deadline:
            # Se algum processo que não foi derrubado de propósito morrer, o teste
            # deve falhar em vez de mascarar o erro pela comparação de menos nós.
            unexpected_dead = [
                node_id
                for node_id, process in processes.items()
                if process.poll() is not None and not (leader_killed and node_id == initial_leader)
            ]
            if unexpected_dead:
                failure_reason = f"processos encerraram inesperadamente: {unexpected_dead}"
                break

            if not args.demo:
                time.sleep(0.2)
                continue

            all_ids = sorted(processes)
            if args.falha_lider and not leader_killed:
                # Não usamos mais "sleep(5)". O líder só é derrubado depois que
                # TODOS os nós comprovadamente entregaram as N mensagens iniciais.
                initial = current_sequences(logs_dir, all_ids)
                if all(len(deliveries) >= args.nos for deliveries in initial.values()):
                    print(
                        f"Mensagens iniciais confirmadas em todos os nós. "
                        f"Simulando falha do líder nó {initial_leader}..."
                    )
                    processes[initial_leader].terminate()
                    try:
                        processes[initial_leader].wait(timeout=1.5)
                    except subprocess.TimeoutExpired:
                        processes[initial_leader].kill()
                    leader_killed = True
                    time.sleep(0.15)
                    continue

            active_ids = [
                node_id
                for node_id in sorted(processes)
                if not (leader_killed and node_id == initial_leader)
            ]
            sequences = current_sequences(logs_dir, active_ids)

            if args.falha_lider:
                if not leader_killed:
                    time.sleep(0.15)
                    continue

                new_leader = max(active_ids)
                same = all_equal_nonempty(sequences)
                enough = all(len(deliveries) >= args.nos + 1 for deliveries in sequences.values())
                post_ok = all(has_post_failover_message(deliveries) for deliveries in sequences.values())
                leader_ok = new_leader_was_elected(logs_dir, new_leader)

                if same and enough and post_ok and leader_ok:
                    if stability_started is None:
                        stability_started = time.monotonic()
                        print(
                            f"G{args.nos + 1:03d} pós-reeleição entregue por todos; "
                            f"observando estabilidade do novo líder {new_leader} por "
                            f"{FAILOVER_STABILITY_WINDOW:.1f}s..."
                        )
                    if false_timeout_for_new_leader(logs_dir, active_ids, new_leader):
                        failure_reason = (
                            f"algum nó ativo declarou falso timeout do novo líder {new_leader} "
                            "durante a janela de estabilidade"
                        )
                        break
                    if time.monotonic() - stability_started >= FAILOVER_STABILITY_WINDOW:
                        completed_reason = (
                            f"reeleição para nó {new_leader}, mensagem pós-failover entregue "
                            "e heartbeat permaneceu estável"
                        )
                        break
                else:
                    stability_started = None
            else:
                same = all_equal_nonempty(sequences)
                enough = all(len(deliveries) >= args.nos + 1 for deliveries in sequences.values())
                snapshot = latest_complete_snapshot(snapshots_dir, args.nos)
                if same and enough and snapshot is not None:
                    completed_reason = (
                        f"todos entregaram pelo menos {args.nos + 1} mensagens na mesma ordem "
                        f"e snapshot completo foi gerado ({snapshot.name})"
                    )
                    break

            time.sleep(0.15)
    finally:
        for node_id, process in processes.items():
            if process.poll() is None:
                process.terminate()
        time.sleep(0.35)
        for process in processes.values():
            if process.poll() is None:
                process.kill()
        # Remove PID files eventualmente deixados por SIGTERM/SIGKILL.
        cleanup_nodes(BASE, verbose=False)

    active_ids = [
        node_id
        for node_id in sorted(processes)
        if not (leader_killed and node_id == initial_leader)
    ]
    sequences = print_summary(logs_dir, active_ids)

    if not args.demo:
        if all_equal_nonempty(sequences):
            print("RESULTADO: OK - filas não vazias e idênticas.")
        else:
            print("RESULTADO: INCONCLUSIVO - execute com --demo para validação automática.")
        return

    if failure_reason:
        print(f"RESULTADO: FALHA - {failure_reason}.")
        raise SystemExit(2)

    if not completed_reason:
        if args.falha_lider and not leader_killed:
            failure_reason = "timeout antes de confirmar as mensagens iniciais e derrubar o líder"
        else:
            failure_reason = "timeout antes de satisfazer todas as condições de validação"
        print(f"RESULTADO: FALHA - {failure_reason}.")
        raise SystemExit(2)

    # Validação final rigorosa (não apenas "filas iguais e não vazias").
    if not all_equal_nonempty(sequences):
        print("RESULTADO: FALHA - filas globais divergentes.")
        raise SystemExit(2)

    if not all(len(deliveries) >= args.nos + 1 for deliveries in sequences.values()):
        print(
            f"RESULTADO: FALHA - demo deveria chegar a pelo menos G{args.nos + 1:03d}; "
            "alguma fila terminou antes."
        )
        raise SystemExit(2)

    if args.falha_lider:
        new_leader = max(active_ids)
        if not all(has_post_failover_message(deliveries) for deliveries in sequences.values()):
            print("RESULTADO: FALHA - mensagem posterior à reeleição não apareceu em todos os nós.")
            raise SystemExit(2)
        if not new_leader_was_elected(logs_dir, new_leader):
            print(f"RESULTADO: FALHA - nó {new_leader} não comprovou assumir como coordenador.")
            raise SystemExit(2)
        if false_timeout_for_new_leader(logs_dir, active_ids, new_leader):
            print(f"RESULTADO: FALHA - houve falso timeout do novo líder {new_leader}.")
            raise SystemExit(2)
        print(
            f"RESULTADO: OK - ordem global idêntica; líder {initial_leader} caiu; "
            f"Bully elegeu {new_leader}; G{args.nos + 1:03d} foi entregue após a reeleição; "
            "heartbeat permaneceu estável."
        )
    else:
        snapshot = latest_complete_snapshot(snapshots_dir, args.nos)
        if snapshot is None:
            print("RESULTADO: FALHA - nenhuma captura global completa foi validada.")
            raise SystemExit(2)
        print(
            "RESULTADO: OK - todos os nós possuem a MESMA ordem global e o "
            f"snapshot Chandy-Lamport completo foi validado ({snapshot.name})."
        )

    print(f"Validação concluída por condição: {completed_reason}.")


if __name__ == "__main__":
    main()
