from __future__ import annotations

import argparse
import copy
import json
import os
import sys
import threading
import time
import uuid
from pathlib import Path
from typing import Dict, List, Optional

from distributed.clock import VectorClock
from distributed.network import TcpNetwork
from runtime_utils import claim_node_slot, release_node_slot


HEARTBEAT_INTERVAL = 1.0
LEADER_TIMEOUT = 3.5
ELECTION_REPLY_TIMEOUT = 1.2
COORDINATOR_TIMEOUT = 2.5
SEQUENCE_SYNC_TIMEOUT = 1.25
POST_REELECTION_TEXT = "Mensagem após possível reeleição"


class DistributedNode:
    def __init__(
        self,
        node_id: int,
        config_path: str,
        headless: bool = False,
        demo: bool = False,
        skip_demo_snapshot: bool = False,
    ) -> None:
        self.node_id = int(node_id)
        self.config_path = Path(config_path)
        self.headless = headless
        self.demo = demo
        self.skip_demo_snapshot = skip_demo_snapshot

        config = json.loads(self.config_path.read_text(encoding="utf-8"))
        raw_nodes = config["nos"]
        self.peers: Dict[int, dict] = {int(item["id"]): item for item in raw_nodes}
        if self.node_id not in self.peers:
            raise ValueError(f"Nó {self.node_id} não existe em {self.config_path}")

        self.ids = sorted(self.peers)
        self.id_to_index = {node_id: i for i, node_id in enumerate(self.ids)}
        self.clock = VectorClock(len(self.ids), self.id_to_index[self.node_id])

        me = self.peers[self.node_id]
        self.host = me["host"]
        self.port = int(me["porta"])

        base_dir = Path(__file__).resolve().parent
        self.log_dir = base_dir / "logs"
        self.snapshot_dir = base_dir / "snapshots"
        self.log_dir.mkdir(exist_ok=True)
        self.snapshot_dir.mkdir(exist_ok=True)
        self.log_path = self.log_dir / f"node_{self.node_id}.log"
        self.log_path.write_text("", encoding="utf-8")
        self._log_lock = threading.Lock()
        self._pid_file = None

        self.running = threading.Event()
        self.running.set()

        self.state_lock = threading.RLock()
        self.local_order: List[dict] = []
        self.global_order: List[dict] = []
        self.pending_global: Dict[int, dict] = {}
        self.next_global_seq = 1

        # Sequencer state. Only meaningful while this node is the leader.
        self.global_seq_counter = 0
        self.seq_lock = threading.Lock()

        # Bully election state.
        self.leader_id = max(self.ids)
        self.last_leader_heartbeat = time.monotonic()
        self.election_lock = threading.Lock()
        self.election_in_progress = False
        self.election_ok = threading.Event()
        # leader_ready significa "coordenador conhecido E sequenciador sincronizado".
        # Mesmo o maior ID começa como não pronto; ele só libera requisições após
        # concluir a sincronização inicial/da eleição.
        self.leader_ready = threading.Event()

        # Snapshot state: one active Chandy-Lamport snapshot per node for simplicity.
        self.snapshot_lock = threading.RLock()
        self.active_snapshot: Optional[dict] = None
        self.snapshot_collections: Dict[str, dict] = {}

        self.network = TcpNetwork(
            node_id=self.node_id,
            host=self.host,
            port=self.port,
            peers=self.peers,
            on_message=self._on_network_message,
            log=self.log,
        )

    # ------------------------------------------------------------------
    # Logging and state helpers
    # ------------------------------------------------------------------
    def log(self, message: str) -> None:
        stamp = time.strftime("%H:%M:%S")
        line = f"[{stamp}] [NÓ {self.node_id}] {message}"
        with self._log_lock:
            print(line, flush=True)
            with self.log_path.open("a", encoding="utf-8") as fp:
                fp.write(line + "\n")

    def _append_local(self, kind: str, detail: str, vector: Optional[List[int]] = None) -> None:
        if vector is None:
            vector = self.clock.snapshot()
        with self.state_lock:
            self.local_order.append(
                {
                    "n": len(self.local_order) + 1,
                    "tipo": kind,
                    "detalhe": detail,
                    "vetor": list(vector),
                }
            )

    def _new_message(self, msg_type: str, **fields) -> dict:
        vector = self.clock.tick()
        msg = {
            "type": msg_type,
            "origin": self.node_id,
            "vector": vector,
            "ts": time.time(),
        }
        msg.update(fields)
        return msg

    def _new_control_message(self, msg_type: str, **fields) -> dict:
        # Control traffic also participates in the logical clock so the local
        # history remains causally monotonic.
        return self._new_message(msg_type, **fields)

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------
    def start(self) -> None:
        # Se uma instância antiga do MESMO ID ficou esquecida, ela é encerrada
        # antes de abrir a porta. Isso evita "Address already in use" em testes manuais.
        self._pid_file = claim_node_slot(Path(__file__).resolve().parent, self.node_id)
        self.network.start()
        time.sleep(0.15)

        threading.Thread(target=self._heartbeat_loop, name="heartbeat", daemon=True).start()
        threading.Thread(target=self._leader_monitor_loop, name="leader-monitor", daemon=True).start()

        # If this is the highest configured ID, Bully says it wins. Announcing at
        # startup also corrects lower nodes that may have started earlier.
        if self.node_id == max(self.ids):
            threading.Thread(target=self._announce_self_as_leader, daemon=True).start()

        self.log(
            f"Inicializado. Líder esperado={self.leader_id}. Vetor={self.clock.snapshot()} | "
            f"nós={len(self.ids)}"
        )

        if self.demo:
            threading.Thread(target=self._demo_scenario, name="demo", daemon=True).start()

    def stop(self) -> None:
        self.running.clear()
        self.network.stop()
        release_node_slot(self._pid_file)

    # ------------------------------------------------------------------
    # User/application operations
    # ------------------------------------------------------------------
    def send_private(self, destination: int, text: str) -> bool:
        if destination not in self.peers:
            self.log(f"Nó {destination} não existe.")
            return False
        if destination == self.node_id:
            self.log("Mensagem privada para si mesmo não é necessária; escolha outro nó.")
            return False

        msg = self._new_message("PRIVATE", destination=destination, text=text)
        self._append_local("ENVIO_PRIVADO", f"para {destination}: {text}", msg["vector"])
        ok = self.network.send(destination, msg)
        if ok:
            self.log(f"PRIVADO -> nó {destination}: {text} | V={msg['vector']}")
        else:
            self.log(f"Falha ao enviar mensagem privada para nó {destination}")
        return ok

    def send_group(self, text: str) -> bool:
        request = self._new_message(
            "GROUP_REQUEST",
            author=self.node_id,
            author_vector=None,  # replaced immediately below with the send vector
            text=text,
            request_id=f"{self.node_id}-{uuid.uuid4().hex[:10]}",
        )
        request["author_vector"] = list(request["vector"])
        self._append_local("ENVIO_GRUPO", text, request["vector"])

        leader = self.leader_id
        if leader == self.node_id:
            self._handle_group_request(request, local=True)
            return True

        ok = self.network.send(
            leader,
            request,
            retries=2,
            retry_delay=0.08,
            connect_timeout=0.35,
        )
        if ok:
            self.log(f"GRUPO -> sequenciador {leader}: {text} | V={request['vector']}")
            return True

        self.log(f"Sequenciador {leader} não respondeu. Iniciando eleição e tentando novamente...")
        self.leader_ready.clear()
        self._start_election_async()
        self.leader_ready.wait(timeout=COORDINATOR_TIMEOUT + ELECTION_REPLY_TIMEOUT + 1.0)
        new_leader = self.leader_id
        if new_leader == self.node_id:
            self._handle_group_request(request, local=True)
            return True
        # Reenvia mesmo se o ID do líder não mudou: a primeira falha pode ter sido
        # apenas uma janela de startup/conexão, e a eleição/heartbeat já confirmou
        # que o coordenador está pronto.
        if self.leader_ready.is_set() and self.network.send(
            new_leader,
            request,
            retries=3,
            retry_delay=0.08,
            connect_timeout=0.35,
        ):
            self.log(f"GRUPO reenviado ao sequenciador {new_leader}: {text}")
            return True

        self.log("Não foi possível enviar a mensagem de grupo após a eleição.")
        return False

    def show_status(self) -> None:
        with self.state_lock:
            local = copy.deepcopy(self.local_order)
            global_order = copy.deepcopy(self.global_order)
            pending = sorted(self.pending_global)

        self.log("=" * 66)
        self.log(f"STATUS | líder={self.leader_id} | vetor={self.clock.snapshot()}")
        self.log(f"Próxima sequência global esperada: {self.next_global_seq}")
        self.log(f"Buffer global pendente: {pending}")
        self.log("ORDEM LOCAL:")
        for item in local[-20:]:
            self.log(f"  L{item['n']:03d} {item['tipo']}: {item['detalhe']} | V={item['vetor']}")
        self.log("ORDEM GLOBAL:")
        for item in global_order[-30:]:
            self.log(
                f"  G{item['seq']:03d} autor={item['author']}: {item['text']} "
                f"| Vautor={item.get('author_vector')}"
            )
        self.log("=" * 66)

    # ------------------------------------------------------------------
    # Total order with elected sequencer
    # ------------------------------------------------------------------
    def _handle_group_request(self, msg: dict, local: bool = False) -> None:
        if self.leader_id != self.node_id:
            # A request may arrive just after a leadership change. Forward it as
            # uma NOVA mensagem de rede, preservando autor e request_id.
            leader = self.leader_id
            if leader != self.node_id:
                forwarded = self._new_message(
                    "GROUP_REQUEST",
                    author=int(msg["author"]),
                    author_vector=list(msg.get("author_vector") or msg.get("vector") or []),
                    text=msg["text"],
                    request_id=msg.get("request_id"),
                )
                self.network.send(
                    leader,
                    forwarded,
                    retries=3,
                    retry_delay=0.08,
                    connect_timeout=0.35,
                )
            return

        # Durante uma eleição o vencedor já pode conhecer a si próprio como líder,
        # mas ainda NÃO pode sequenciar mensagens até terminar SEQ_QUERY/SEQ_STATE.
        if not self.leader_ready.is_set():
            self.log("SEQUENCIADOR ainda sincronizando; aguardando antes de ordenar GROUP_REQUEST.")
            self.leader_ready.wait(timeout=SEQUENCE_SYNC_TIMEOUT + 1.0)

        # A liderança pode ter mudado enquanto aguardávamos a sincronização.
        if self.leader_id != self.node_id:
            leader = self.leader_id
            forwarded = self._new_message(
                "GROUP_REQUEST",
                author=int(msg["author"]),
                author_vector=list(msg.get("author_vector") or msg.get("vector") or []),
                text=msg["text"],
                request_id=msg.get("request_id"),
            )
            self.network.send(leader, forwarded, retries=3, retry_delay=0.08, connect_timeout=0.35)
            return

        if not self.leader_ready.is_set():
            self.log("GROUP_REQUEST não ordenada: líder ainda não ficou pronto após sincronização.")
            return

        with self.seq_lock:
            self.global_seq_counter = max(self.global_seq_counter, self.next_global_seq - 1)
            self.global_seq_counter += 1
            seq = self.global_seq_counter

        ordered = self._new_message(
            "ORDERED_GROUP",
            seq=seq,
            author=int(msg["author"]),
            author_vector=list(msg.get("author_vector") or msg.get("vector") or []),
            text=msg["text"],
            request_id=msg.get("request_id"),
        )
        self.log(
            f"SEQUENCIADOR atribuiu G{seq:03d} à mensagem de nó {ordered['author']}: {ordered['text']}"
        )
        self.network.broadcast(ordered, include_self=True)

    def _handle_ordered_group(self, msg: dict) -> None:
        seq = int(msg["seq"])
        with self.state_lock:
            # Ignore exact duplicate broadcasts.
            if seq < self.next_global_seq:
                return
            self.pending_global.setdefault(seq, msg)

            while self.next_global_seq in self.pending_global:
                ready = self.pending_global.pop(self.next_global_seq)
                delivered_seq = self.next_global_seq
                self.global_order.append(
                    {
                        "seq": delivered_seq,
                        "author": int(ready["author"]),
                        "text": ready["text"],
                        "author_vector": ready.get("author_vector"),
                        "sequencer": int(ready["origin"]),
                    }
                )
                # A ordem local registra também eventos OBSERVADOS neste nó, não
                # somente envios próprios. Assim, uma entrega global recebida de
                # outro participante aparece em R5 como evento local observado.
                self._append_local(
                    "ENTREGA_GRUPO",
                    f"G{delivered_seq:03d} autor={ready['author']}: {ready['text']}",
                    self.clock.snapshot(),
                )
                self.log(
                    f"DELIVER G{delivered_seq:03d} autor={ready['author']}: {ready['text']}"
                )
                self.next_global_seq += 1

    # ------------------------------------------------------------------
    # Bully election and leader heartbeat
    # ------------------------------------------------------------------
    def _announce_self_as_leader(self) -> None:
        time.sleep(0.35)
        if not self.running.is_set():
            return
        # No startup não existe histórico de sequência anterior a recuperar; o
        # contador começa em zero. Evitamos uma sincronização desnecessária que
        # poderia atrasar o primeiro heartbeat enquanto os 15 processos ainda
        # estão subindo.
        self._become_leader(reason="maior ID ativo no startup", synchronize=False)

    def _heartbeat_loop(self) -> None:
        while self.running.is_set():
            # Um coordenador só emite heartbeat depois que o contador global foi
            # sincronizado. O envio é assíncrono/rápido: um destino morto jamais
            # segura o loop periódico nem impede os nós ativos de receberem vida.
            if self.leader_id == self.node_id and self.leader_ready.is_set():
                msg = self._new_control_message("HEARTBEAT", leader=self.node_id)
                self.network.broadcast_async_fast(msg, include_self=False)
            time.sleep(HEARTBEAT_INTERVAL)

    def _leader_monitor_loop(self) -> None:
        while self.running.is_set():
            time.sleep(0.45)
            if self.leader_id == self.node_id:
                continue
            if time.monotonic() - self.last_leader_heartbeat > LEADER_TIMEOUT:
                self.log(f"Timeout do líder {self.leader_id}. Disparando Bully.")
                self.leader_ready.clear()
                # election_in_progress já impede eleições concorrentes. Não
                # atualizamos last_leader_heartbeat aqui: fazê-lo deixaria o líder
                # morto artificialmente "fresco" e poderia rejeitar o COORDINATOR
                # legítimo de um ID menor após o failover.
                self._start_election_async()

    def _start_election_async(self) -> None:
        threading.Thread(target=self._run_election, name="bully-election", daemon=True).start()

    def _run_election(self) -> None:
        with self.election_lock:
            if self.election_in_progress or not self.running.is_set():
                return
            self.election_in_progress = True

        try:
            self.leader_ready.clear()
            self.election_ok.clear()
            higher = [node_id for node_id in self.ids if node_id > self.node_id]
            self.log(f"BULLY: ELEIÇÃO -> IDs maiores {higher}")

            msg = self._new_control_message("ELECTION")
            any_sent = False
            for node_id in higher:
                if self.network.send(
                    node_id,
                    msg,
                    retries=2,
                    retry_delay=0.06,
                    connect_timeout=0.25,
                ):
                    any_sent = True

            if not higher or not any_sent:
                self._become_leader(reason="nenhum ID maior respondeu")
                return

            got_ok = self.election_ok.wait(timeout=ELECTION_REPLY_TIMEOUT)
            if not got_ok:
                self._become_leader(reason="timeout aguardando OK")
                return

            # Um processo maior respondeu. Ele deve sincronizar o sequenciador e
            # só então anunciar COORDINATOR/HEARTBEAT.
            if not self.leader_ready.wait(timeout=COORDINATOR_TIMEOUT):
                self.log("BULLY: recebi OK, mas nenhum COORDENADOR válido chegou. Reiniciando eleição.")
                with self.election_lock:
                    self.election_in_progress = False
                self._start_election_async()
                return
        finally:
            with self.election_lock:
                self.election_in_progress = False

    def _become_leader(self, reason: str, synchronize: bool = True) -> None:
        # Após FAILOVER o nó NÃO fica pronto ao vencer a eleição: primeiro
        # sincroniza a maior sequência global observada. No startup, por outro
        # lado, todos começam em G000 e essa etapa é desnecessária.
        self.leader_ready.clear()
        with self.state_lock:
            self.leader_id = self.node_id
            self.global_seq_counter = max(self.global_seq_counter, self.next_global_seq - 1)
            self.last_leader_heartbeat = time.monotonic()

        if synchronize:
            self.log(
                f"BULLY: nó {self.node_id} venceu a eleição ({reason}); "
                "sincronizando sequência antes de assumir requisições."
            )
            self._sync_sequence_before_ready()
        else:
            self.log(
                f"BULLY: nó {self.node_id} é o coordenador inicial ({reason}); "
                "contador global inicia em G000."
            )

        if not self.running.is_set() or self.leader_id != self.node_id:
            return

        self.leader_ready.set()
        self.log(f"BULLY: nó {self.node_id} tornou-se COORDENADOR ({reason}).")

        coordinator = self._new_control_message("COORDINATOR", leader=self.node_id)
        self.network.broadcast(
            coordinator,
            include_self=False,
            retries=2,
            retry_delay=0.05,
            connect_timeout=0.25,
            lock_timeout=0.10,
            parallel=True,
        )
        # Heartbeat imediato reduz a janela até o próximo ciclo periódico e
        # também corrige um eventual anúncio COORDINATOR perdido.
        heartbeat = self._new_control_message("HEARTBEAT", leader=self.node_id)
        self.network.broadcast_async_fast(heartbeat, include_self=False)

    def _sync_sequence_before_ready(self) -> None:
        """Sincroniza o contador global antes de liberar o novo líder.

        Só aguardamos resposta dos peers para os quais a consulta TCP foi enviada
        com sucesso. Um participante que caiu não bloqueia a eleição. Ainda há um
        timeout superior para cobrir a rara falha entre aceitar a conexão e
        responder ao SEQ_QUERY.
        """
        sync_id = uuid.uuid4().hex[:10]
        key = f"seqsync:{sync_id}"
        event = threading.Event()
        with self.snapshot_lock:
            self.snapshot_collections[key] = {
                "responses": {self.node_id: self._highest_seen_global_seq()},
                "expected": None,
                "event": event,
            }

        query = self._new_control_message("SEQ_QUERY", sync_id=sync_id)
        sent = self.network.broadcast(
            query,
            include_self=False,
            retries=1,
            retry_delay=0.0,
            connect_timeout=0.25,
            lock_timeout=0.10,
            parallel=True,
        )
        expected = {node_id for node_id, ok in sent.items() if ok}

        with self.snapshot_lock:
            info = self.snapshot_collections.get(key)
            if info is not None:
                info["expected"] = expected
                if expected.issubset(set(info["responses"])):
                    event.set()

        event.wait(timeout=SEQUENCE_SYNC_TIMEOUT)

        with self.snapshot_lock:
            info = self.snapshot_collections.pop(key, None)

        responses = info["responses"] if info else {self.node_id: self._highest_seen_global_seq()}
        missing = sorted(expected - set(responses))
        highest = max(responses.values(), default=self._highest_seen_global_seq())
        with self.seq_lock:
            self.global_seq_counter = max(self.global_seq_counter, highest)

        if missing:
            self.log(
                f"SEQUENCIADOR: timeout de sincronização para {missing}; "
                f"usando maior sequência confirmada G{highest:03d}."
            )
        self.log(f"SEQUENCIADOR sincronizado. Próxima sequência será G{self.global_seq_counter + 1:03d}.")

    def _highest_seen_global_seq(self) -> int:
        with self.state_lock:
            pending_max = max(self.pending_global, default=0)
            delivered = self.next_global_seq - 1
            return max(delivered, pending_max, self.global_seq_counter)

    # ------------------------------------------------------------------
    # Chandy-Lamport distributed snapshot
    # ------------------------------------------------------------------
    def start_snapshot(self) -> Optional[str]:
        with self.snapshot_lock:
            if self.active_snapshot is not None:
                self.log("Já existe um snapshot ativo neste nó.")
                return None

            snapshot_id = f"S-{self.node_id}-{int(time.time())}-{uuid.uuid4().hex[:6]}"
            self._begin_snapshot(snapshot_id, initiator=self.node_id, first_marker_from=None)
            self.snapshot_collections[snapshot_id] = {
                "initiator": self.node_id,
                "results": {},
                "started_at": time.time(),
            }

        self.log(f"SNAPSHOT {snapshot_id}: estado local registrado; enviando MARCADORES.")
        marker = self._new_control_message("MARKER", snapshot_id=snapshot_id, initiator=self.node_id)
        self.network.broadcast(marker, include_self=False)
        self._maybe_finish_local_snapshot()
        return snapshot_id

    def _capture_local_state(self) -> dict:
        with self.state_lock:
            return {
                "node_id": self.node_id,
                "leader_id": self.leader_id,
                "vector_clock": self.clock.snapshot(),
                "next_global_seq": self.next_global_seq,
                "highest_seen_global_seq": self._highest_seen_global_seq(),
                "pending_global_sequences": sorted(self.pending_global),
                "global_order": copy.deepcopy(self.global_order),
                "local_order": copy.deepcopy(self.local_order),
            }

    def _begin_snapshot(self, snapshot_id: str, initiator: int, first_marker_from: Optional[int]) -> None:
        incoming = [node_id for node_id in self.ids if node_id != self.node_id]
        markers_received = set()
        recording = {node_id: True for node_id in incoming}
        if first_marker_from is not None:
            markers_received.add(first_marker_from)
            recording[first_marker_from] = False

        self.active_snapshot = {
            "snapshot_id": snapshot_id,
            "initiator": initiator,
            "local_state": self._capture_local_state(),
            "markers_received": markers_received,
            "recording": recording,
            "channels": {str(node_id): [] for node_id in incoming},
        }

    def _record_in_transit_if_needed(self, msg: dict) -> None:
        if msg.get("type") in {"MARKER", "SNAPSHOT_RESULT"}:
            return
        origin = int(msg.get("origin", -1))
        with self.snapshot_lock:
            snap = self.active_snapshot
            if not snap:
                return
            if snap["recording"].get(origin):
                snap["channels"][str(origin)].append(self._summarize_message(msg))

    @staticmethod
    def _summarize_message(msg: dict) -> dict:
        keep = ["type", "origin", "destination", "seq", "author", "text", "leader", "request_id", "vector"]
        return {key: copy.deepcopy(msg[key]) for key in keep if key in msg}

    def _handle_marker(self, msg: dict) -> None:
        snapshot_id = msg["snapshot_id"]
        initiator = int(msg["initiator"])
        origin = int(msg["origin"])

        should_propagate = False
        with self.snapshot_lock:
            if self.active_snapshot is None:
                # First marker: record local state before processing anything that
                # follows this marker on the FIFO channel.
                self._begin_snapshot(snapshot_id, initiator=initiator, first_marker_from=origin)
                should_propagate = True
                self.log(f"SNAPSHOT {snapshot_id}: primeiro MARCADOR recebido de {origin}.")
            elif self.active_snapshot["snapshot_id"] == snapshot_id:
                self.active_snapshot["markers_received"].add(origin)
                self.active_snapshot["recording"][origin] = False
            else:
                # This implementation intentionally supports one active snapshot
                # at a time per node; ignore overlapping snapshots.
                self.log(
                    f"SNAPSHOT {snapshot_id}: ignorado porque {self.active_snapshot['snapshot_id']} está ativo."
                )
                return

        if should_propagate:
            marker = self._new_control_message("MARKER", snapshot_id=snapshot_id, initiator=initiator)
            self.network.broadcast(marker, include_self=False)

        self._maybe_finish_local_snapshot()

    def _maybe_finish_local_snapshot(self) -> None:
        result = None
        with self.snapshot_lock:
            snap = self.active_snapshot
            if not snap:
                return
            expected = {node_id for node_id in self.ids if node_id != self.node_id}
            if snap["markers_received"] != expected:
                return
            result = copy.deepcopy(snap)
            self.active_snapshot = None

        result.pop("recording", None)
        result["markers_received"] = sorted(result["markers_received"])
        self.log(f"SNAPSHOT {result['snapshot_id']}: parte local concluída.")

        initiator = int(result["initiator"])
        if initiator == self.node_id:
            self._collect_snapshot_result(self.node_id, result)
        else:
            msg = self._new_control_message(
                "SNAPSHOT_RESULT",
                snapshot_id=result["snapshot_id"],
                snapshot_result=result,
            )
            self.network.send(initiator, msg)

    def _collect_snapshot_result(self, source_node: int, result: dict) -> None:
        snapshot_id = result["snapshot_id"]
        complete = None
        with self.snapshot_lock:
            collection = self.snapshot_collections.get(snapshot_id)
            if collection is None:
                return
            collection["results"][source_node] = result
            if len(collection["results"]) == len(self.ids):
                complete = copy.deepcopy(collection)
                self.snapshot_collections.pop(snapshot_id, None)

        if complete is not None:
            output = {
                "snapshot_id": snapshot_id,
                "initiator": self.node_id,
                "captured_at": time.strftime("%Y-%m-%d %H:%M:%S"),
                "nodes": {str(k): v for k, v in sorted(complete["results"].items())},
            }
            path = self.snapshot_dir / f"{snapshot_id}.json"
            path.write_text(json.dumps(output, ensure_ascii=False, indent=2), encoding="utf-8")
            self.log(f"SNAPSHOT GLOBAL {snapshot_id} concluído com {len(self.ids)} nós -> {path.name}")
            self._display_snapshot_summary(output)

    def _display_snapshot_summary(self, output: dict) -> None:
        """Exibe um resumo legível do estado global capturado (requisito R6)."""
        nodes = output.get("nodes", {})
        total_channels = 0
        total_in_transit = 0

        self.log("=" * 66)
        self.log(f"SNAPSHOT GLOBAL - RESUMO | id={output.get('snapshot_id')}")
        for node_id, result in sorted(nodes.items(), key=lambda item: int(item[0])):
            local = result.get("local_state", {})
            channels = result.get("channels", {})
            in_transit = sum(len(messages) for messages in channels.values())
            total_channels += len(channels)
            total_in_transit += in_transit
            delivered = len(local.get("global_order", []))
            self.log(
                f"  Nó {node_id}: líder={local.get('leader_id')} | "
                f"V={local.get('vector_clock')} | entregues={delivered} | "
                f"próxima=G{int(local.get('next_global_seq', 1)):03d} | "
                f"pendentes={local.get('pending_global_sequences', [])} | "
                f"em trânsito={in_transit}"
            )
        self.log(
            f"  Canais registrados={total_channels} | "
            f"mensagens em trânsito capturadas={total_in_transit}"
        )
        self.log("=" * 66)

    # ------------------------------------------------------------------
    # Network dispatch
    # ------------------------------------------------------------------
    def _on_network_message(self, msg: dict) -> None:
        msg_type = msg.get("type")

        # Chandy-Lamport must process marker reception before updating the local
        # application state. FIFO is guaranteed by TcpNetwork's channel sequence.
        if msg_type == "MARKER":
            self._handle_marker(msg)
            return

        self._record_in_transit_if_needed(msg)

        origin = int(msg.get("origin", -1))
        if origin != self.node_id and "vector" in msg:
            try:
                self.clock.receive(msg["vector"])
            except ValueError as exc:
                self.log(f"Erro de relógio vetorial: {exc}")
                return

        if msg_type == "PRIVATE":
            self._append_local("RECEBIMENTO_PRIVADO", f"de {origin}: {msg['text']}")
            self.log(f"PRIVADO <- nó {origin}: {msg['text']} | V={self.clock.snapshot()}")

        elif msg_type == "GROUP_REQUEST":
            self._handle_group_request(msg)

        elif msg_type == "ORDERED_GROUP":
            self._handle_ordered_group(msg)

        elif msg_type == "HEARTBEAT":
            leader = int(msg["leader"])
            now = time.monotonic()
            current_is_fresh = now - self.last_leader_heartbeat <= LEADER_TIMEOUT

            # O heartbeat precisa vir do próprio coordenador anunciado.
            if origin != leader:
                self.log(f"BULLY: HEARTBEAT inválido ignorado (origem={origin}, leader={leader}).")
                return

            # Se este nó possui ID maior que o suposto coordenador, o anúncio viola
            # o Bully: este processo ativo deve disputar a liderança.
            if leader < self.node_id:
                self.log(
                    f"BULLY: HEARTBEAT do nó {leader} rejeitado; meu ID {self.node_id} é maior. "
                    "Iniciando eleição."
                )
                self._start_election_async()
                return

            # Evita rebaixar um coordenador maior que acabou de provar estar vivo
            # por causa de um heartbeat atrasado de um líder antigo menor.
            if leader < self.leader_id and current_is_fresh:
                return

            self.leader_id = leader
            self.last_leader_heartbeat = now
            self.leader_ready.set()

        elif msg_type == "ELECTION":
            if self.node_id > origin:
                ok = self._new_control_message("ELECTION_OK")
                self.network.send(
                    origin,
                    ok,
                    retries=2,
                    retry_delay=0.05,
                    connect_timeout=0.25,
                )
                self.log(f"BULLY: OK -> nó {origin}; iniciando minha eleição.")
                self._start_election_async()

        elif msg_type == "ELECTION_OK":
            if origin > self.node_id:
                self.election_ok.set()
                self.log(f"BULLY: OK recebido do nó {origin}.")
            else:
                self.log(f"BULLY: ELECTION_OK inválido de nó {origin} ignorado.")

        elif msg_type == "COORDINATOR":
            leader = int(msg["leader"])
            now = time.monotonic()
            current_is_fresh = now - self.last_leader_heartbeat <= LEADER_TIMEOUT

            if origin != leader:
                self.log(f"BULLY: COORDINATOR inválido ignorado (origem={origin}, leader={leader}).")
                return
            if leader < self.node_id:
                self.log(
                    f"BULLY: COORDINATOR {leader} rejeitado; meu ID {self.node_id} é maior. "
                    "Iniciando eleição."
                )
                self._start_election_async()
                return
            if leader < self.leader_id and current_is_fresh:
                self.log(
                    f"BULLY: COORDINATOR atrasado do nó {leader} ignorado; "
                    f"coordenador {self.leader_id} ainda está saudável."
                )
                return

            self.leader_id = leader
            self.last_leader_heartbeat = now
            # O novo líder só envia COORDINATOR depois da sincronização, então o
            # recebimento deste anúncio significa que ele está pronto.
            self.leader_ready.set()
            self.log(f"BULLY: COORDENADOR anunciado = nó {leader}.")

        elif msg_type == "SEQ_QUERY":
            response = self._new_control_message(
                "SEQ_STATE",
                sync_id=msg["sync_id"],
                highest=self._highest_seen_global_seq(),
            )
            self.network.send(
                origin,
                response,
                retries=2,
                retry_delay=0.04,
                connect_timeout=0.25,
            )

        elif msg_type == "SEQ_STATE":
            key = f"seqsync:{msg['sync_id']}"
            with self.snapshot_lock:
                info = self.snapshot_collections.get(key)
                if info is not None:
                    info["responses"][origin] = int(msg["highest"])
                    expected = info.get("expected")
                    if expected is not None and expected.issubset(set(info["responses"])):
                        info["event"].set()

        elif msg_type == "SNAPSHOT_RESULT":
            self._collect_snapshot_result(origin, msg["snapshot_result"])

        else:
            self.log(f"Tipo de mensagem desconhecido: {msg_type}")

    # ------------------------------------------------------------------
    # Demo and CLI
    # ------------------------------------------------------------------
    def _demo_scenario(self) -> None:
        # Stagger sends to intentionally create concurrent-looking traffic while
        # still keeping the demo deterministic enough for automated validation.
        time.sleep(2.0 + (self.node_id % 7) * 0.08)
        if not self.running.is_set():
            return
        self.send_group(f"Mensagem automática do nó {self.node_id}")

        if self.node_id == min(self.ids) and len(self.ids) >= 2:
            self.send_private(self.ids[1], "Olá privado da demonstração")
            time.sleep(2.0)
            if not self.skip_demo_snapshot:
                self.start_snapshot()
            # Esta segunda mensagem é a prova explícita de continuidade após a
            # eventual reeleição.
            time.sleep(3.0)
            self.send_group(POST_REELECTION_TEXT)

    def cli(self) -> None:
        help_text = (
            "\nComandos:\n"
            "  private <id> <texto>  - envia mensagem privada\n"
            "  group <texto>         - envia mensagem ao grupo (ordem total)\n"
            "  status                - mostra ordem local/global, vetor e buffer\n"
            "  snapshot              - inicia snapshot Chandy-Lamport\n"
            "  leader                - mostra o líder conhecido\n"
            "  election              - força uma eleição Bully\n"
            "  help                  - mostra esta ajuda\n"
            "  quit                  - encerra este nó\n"
        )
        print(help_text)
        while self.running.is_set():
            try:
                raw = input(f"no-{self.node_id}> ").strip()
            except (EOFError, KeyboardInterrupt):
                break
            if not raw:
                continue

            cmd, *rest = raw.split(" ", 1)
            arg = rest[0] if rest else ""
            cmd = cmd.lower()

            if cmd in {"quit", "exit", "sair"}:
                break
            if cmd in {"help", "ajuda"}:
                print(help_text)
            elif cmd == "private":
                parts = arg.split(" ", 1)
                if len(parts) != 2 or not parts[0].isdigit():
                    print("Uso: private <id> <texto>")
                else:
                    self.send_private(int(parts[0]), parts[1])
            elif cmd == "group":
                if not arg:
                    print("Uso: group <texto>")
                else:
                    self.send_group(arg)
            elif cmd == "status":
                self.show_status()
            elif cmd == "snapshot":
                self.start_snapshot()
            elif cmd == "leader":
                self.log(f"Líder conhecido: nó {self.leader_id}")
            elif cmd == "election":
                self._start_election_async()
            else:
                print("Comando desconhecido. Digite help.")

    def run_forever(self) -> None:
        try:
            while self.running.is_set():
                time.sleep(0.5)
        except KeyboardInterrupt:
            pass


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Nó do chat distribuído - Trabalho de Sistemas Distribuídos")
    parser.add_argument("--id", type=int, required=True, help="ID deste nó")
    parser.add_argument("--config", default="nos.json", help="Arquivo JSON de configuração")
    parser.add_argument("--headless", action="store_true", help="Executa sem menu interativo")
    parser.add_argument("--demo", action="store_true", help="Executa cenário automático de demonstração")
    parser.add_argument(
        "--skip-demo-snapshot",
        action="store_true",
        help="Usado pelo teste de failover para não iniciar snapshot depois de derrubar um nó",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    node = DistributedNode(
        args.id,
        args.config,
        headless=args.headless,
        demo=args.demo,
        skip_demo_snapshot=args.skip_demo_snapshot,
    )
    node.start()
    try:
        if args.headless:
            node.run_forever()
        else:
            node.cli()
    finally:
        node.stop()
        node.log("Encerrado.")


if __name__ == "__main__":
    main()
