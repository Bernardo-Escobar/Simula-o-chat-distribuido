from __future__ import annotations

import copy
import json
import socket
import threading
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Callable, Dict, Optional


class TcpNetwork:
    """Transporte TCP com um canal FIFO lógico por par (origem, destino).

    Cada mensagem enviada a um destino recebe um ``channel_seq`` crescente. O
    receptor segura chegadas fora de ordem até que as sequências anteriores
    apareçam. Assim, o projeto preserva FIFO lógico mesmo usando conexões TCP
    curtas (uma conexão por mensagem).

    O transporte também permite broadcasts paralelos com timeout curto. Isso é
    usado apenas em tráfego de controle sensível a tempo (heartbeat, eleição e
    sincronização), evitando que um nó morto bloqueie a comunicação com todos os
    nós ativos.
    """

    def __init__(
        self,
        node_id: int,
        host: str,
        port: int,
        peers: Dict[int, dict],
        on_message: Callable[[dict], None],
        log: Callable[[str], None],
    ) -> None:
        self.node_id = node_id
        self.host = host
        self.port = port
        self.peers = peers
        self.on_message = on_message
        self.log = log

        self._server_socket: Optional[socket.socket] = None
        self._running = threading.Event()
        self._running.set()

        self._send_locks = {peer_id: threading.Lock() for peer_id in peers if peer_id != node_id}
        self._next_send_seq = defaultdict(lambda: 1)

        self._recv_lock = threading.RLock()
        self._next_recv_seq = defaultdict(lambda: 1)
        self._recv_buffers: Dict[int, Dict[int, dict]] = defaultdict(dict)
        self._origin_dispatch_locks = defaultdict(threading.Lock)

    def start(self) -> None:
        thread = threading.Thread(target=self._serve, name=f"tcp-server-{self.node_id}", daemon=True)
        thread.start()

    def stop(self) -> None:
        self._running.clear()
        if self._server_socket is not None:
            try:
                self._server_socket.close()
            except OSError:
                pass

    def send(
        self,
        destination: int,
        message: dict,
        retries: int = 6,
        retry_delay: float = 0.15,
        connect_timeout: float = 0.8,
        lock_timeout: Optional[float] = None,
    ) -> bool:
        """Envia uma mensagem preservando a sequência FIFO do canal.

        ``lock_timeout`` é útil para tráfego de controle: se outro envio lento
        para o mesmo destino já estiver segurando o canal, um heartbeat pode
        desistir rapidamente daquele destino sem bloquear os heartbeats enviados
        aos demais participantes.
        """
        if destination == self.node_id:
            local = copy.deepcopy(message)
            local["channel_seq"] = 0
            self.on_message(local)
            return True

        peer = self.peers.get(destination)
        if not peer:
            self.log(f"Destino desconhecido: nó {destination}")
            return False

        lock = self._send_locks[destination]
        if lock_timeout is None:
            acquired = lock.acquire()
        else:
            acquired = lock.acquire(timeout=max(0.0, lock_timeout))
        if not acquired:
            return False

        try:
            seq = self._next_send_seq[destination]
            outbound = copy.deepcopy(message)
            outbound["channel_seq"] = seq
            data = json.dumps(outbound, ensure_ascii=False).encode("utf-8")

            for attempt in range(max(1, retries)):
                try:
                    with socket.create_connection(
                        (peer["host"], int(peer["porta"])),
                        timeout=connect_timeout,
                    ) as sock:
                        sock.sendall(data)
                    self._next_send_seq[destination] += 1
                    return True
                except OSError:
                    if attempt + 1 < max(1, retries):
                        time.sleep(max(0.0, retry_delay))
            return False
        finally:
            lock.release()

    def broadcast(
        self,
        message: dict,
        include_self: bool = True,
        *,
        retries: int = 6,
        retry_delay: float = 0.15,
        connect_timeout: float = 0.8,
        lock_timeout: Optional[float] = None,
        parallel: bool = False,
    ) -> Dict[int, bool]:
        destinations = [
            peer_id
            for peer_id in sorted(self.peers)
            if include_self or peer_id != self.node_id
        ]

        if not parallel or len(destinations) <= 1:
            return {
                peer_id: self.send(
                    peer_id,
                    message,
                    retries=retries,
                    retry_delay=retry_delay,
                    connect_timeout=connect_timeout,
                    lock_timeout=lock_timeout,
                )
                for peer_id in destinations
            }

        results: Dict[int, bool] = {}
        # Um worker por destino (limitado ao número de participantes configurados,
        # máximo 50 neste projeto). Falha de um destino não serializa os demais.
        with ThreadPoolExecutor(max_workers=len(destinations), thread_name_prefix="tcp-bcast") as pool:
            futures = {
                pool.submit(
                    self.send,
                    peer_id,
                    message,
                    retries,
                    retry_delay,
                    connect_timeout,
                    lock_timeout,
                ): peer_id
                for peer_id in destinations
            }
            for future in as_completed(futures):
                peer_id = futures[future]
                try:
                    results[peer_id] = bool(future.result())
                except Exception as exc:  # proteção do transporte; não derruba o nó
                    self.log(f"Erro de broadcast para nó {peer_id}: {exc}")
                    results[peer_id] = False

        return {peer_id: results.get(peer_id, False) for peer_id in destinations}

    def broadcast_async_fast(self, message: dict, include_self: bool = False) -> None:
        """Dispara tráfego de controle sem bloquear o loop chamador.

        Cada destino é tentado uma única vez, com timeout e espera pelo lock bem
        curtos. O objetivo é que um nó morto nunca impeça heartbeats periódicos de
        chegarem aos nós ativos. Os envios continuam respeitando o lock FIFO por
        destino.
        """

        def worker(peer_id: int) -> None:
            self.send(
                peer_id,
                message,
                retries=1,
                retry_delay=0.0,
                connect_timeout=0.20,
                lock_timeout=0.05,
            )

        for peer_id in sorted(self.peers):
            if peer_id == self.node_id and not include_self:
                continue
            threading.Thread(
                target=worker,
                args=(peer_id,),
                name=f"fast-send-{self.node_id}-to-{peer_id}",
                daemon=True,
            ).start()

    def _serve(self) -> None:
        server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._server_socket = server
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.bind((self.host, self.port))
        server.listen(64)
        server.settimeout(0.5)
        self.log(f"Escutando em {self.host}:{self.port}")

        while self._running.is_set():
            try:
                conn, _ = server.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            threading.Thread(target=self._handle_conn, args=(conn,), daemon=True).start()

    def _handle_conn(self, conn: socket.socket) -> None:
        chunks = []
        with conn:
            conn.settimeout(2.0)
            while True:
                try:
                    chunk = conn.recv(65536)
                except socket.timeout:
                    break
                if not chunk:
                    break
                chunks.append(chunk)

        if not chunks:
            return

        try:
            msg = json.loads(b"".join(chunks).decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            self.log(f"Mensagem inválida recebida: {exc}")
            return

        origin = int(msg.get("origin", -1))
        seq = int(msg.get("channel_seq", 0))

        if origin == self.node_id or seq == 0:
            self.on_message(msg)
            return

        # Um dispatcher por origem preserva FIFO tanto na chegada quanto durante
        # a execução dos handlers.
        with self._origin_dispatch_locks[origin]:
            ready_messages = []
            with self._recv_lock:
                self._recv_buffers[origin][seq] = msg
                expected = self._next_recv_seq[origin]
                while expected in self._recv_buffers[origin]:
                    ready_messages.append(self._recv_buffers[origin].pop(expected))
                    self._next_recv_seq[origin] += 1
                    expected += 1

            for ready in ready_messages:
                self.on_message(ready)
