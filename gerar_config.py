from __future__ import annotations

import argparse
import json
from pathlib import Path

from runtime_utils import cleanup_nodes, cleanup_outputs


BASE = Path(__file__).resolve().parent


def main() -> None:
    parser = argparse.ArgumentParser(description="Gera o catálogo estático de nós do trabalho")
    parser.add_argument("--nos", type=int, default=3, help="Quantidade de nós (1 a 50)")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--porta-base", type=int, default=5000)
    parser.add_argument("--saida", default="nos.json")
    parser.add_argument(
        "--manter-saidas",
        action="store_true",
        help="Preserva logs/snapshots antigos; os processos antigos ainda são encerrados.",
    )
    args = parser.parse_args()

    if not 1 <= args.nos <= 50:
        raise SystemExit("--nos deve estar entre 1 e 50")

    # Preparar uma nova configuração também prepara um novo experimento:
    # encerra nós esquecidos da execução anterior e evita misturar evidências.
    cleanup_nodes(BASE)
    if not args.manter_saidas:
        cleanup_outputs(BASE)

    config = {
        "descricao": "Catálogo estático de endereços. Não é usado como canal de coordenação em runtime.",
        "nos": [
            {"id": i, "host": args.host, "porta": args.porta_base + i}
            for i in range(1, args.nos + 1)
        ],
    }
    path = Path(args.saida)
    path.write_text(json.dumps(config, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"Configuração criada: {path.resolve()} ({args.nos} nós)")


if __name__ == "__main__":
    main()
