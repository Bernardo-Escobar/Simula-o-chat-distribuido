from __future__ import annotations

import argparse
from pathlib import Path

from runtime_utils import cleanup_nodes, cleanup_outputs


BASE = Path(__file__).resolve().parent


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Encerra nós antigos desta pasta do projeto e, opcionalmente, limpa logs/snapshots."
    )
    parser.add_argument(
        "--manter-saidas",
        action="store_true",
        help="Encerra os processos, mas preserva logs/ e snapshots/ temporários.",
    )
    args = parser.parse_args()

    cleanup_nodes(BASE)
    if not args.manter_saidas:
        cleanup_outputs(BASE)
    print("Ambiente pronto para um novo teste.")


if __name__ == "__main__":
    main()
