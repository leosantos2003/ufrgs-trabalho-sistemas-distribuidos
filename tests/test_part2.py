"""Validações de protocolo e failover da Parte 2 em loopback."""

from __future__ import annotations

import socket
import threading
import time
import unittest

from cliente import SumClient
from protocol import (
    DISCOVER,
    REPLICATE,
    RM_HEARTBEAT,
    RM_JOIN_ACK,
    RM_RESYNC,
    RM_SNAPSHOT,
    pack_ack,
    pack_replicate,
    pack_request,
    pack_rm_join,
    pack_rm_join_ack,
    pack_rm_snapshot,
    pack_rm_snapshot_ack,
    pack_rm_progress,
    unpack_ack,
    unpack_replica_ack,
    unpack_replicate,
)
from servidor import FrontEnd, Replica, SumServer, discover_fe


class Part2IntegrationTest(unittest.TestCase):
    """Exercita entrada de RMs, replicação, eleição e continuidade do cliente."""

    def setUp(self) -> None:
        probe = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        probe.bind(("127.0.0.1", 0))
        self.port = probe.getsockname()[1]
        probe.close()
        self.created: list[object] = []
        self.promoted: list[FrontEnd] = []

    def _run_server(self, server: object) -> None:
        current = server
        while True:
            replacement = current.serve_forever()
            if replacement is None:
                return
            self.promoted.append(replacement)
            self.created.append(replacement)
            current = replacement

    @staticmethod
    def _close_server(server: object) -> None:
        stop_event = getattr(server, "stop_event", None)
        if stop_event is not None:
            stop_event.set()
        for attribute in (
            "socket",
            "discovery_socket",
            "heartbeat_socket",
            "multicast_socket",
        ):
            sock = getattr(server, attribute, None)
            if sock is not None:
                try:
                    sock.close()
                except OSError:
                    pass

    def tearDown(self) -> None:
        for server in self.created:
            self._close_server(server)

    def test_failover_keeps_client_sequence_and_total(self) -> None:
        front_end = FrontEnd(self.port, "127.0.0.1")
        rm_low = Replica(self.port, "127.0.0.1", "127.0.0.2")
        rm_high = Replica(self.port, "127.0.0.1", "127.0.0.3")
        self.created.extend((front_end, rm_low, rm_high))
        for server in (front_end, rm_low, rm_high):
            threading.Thread(target=self._run_server, args=(server,), daemon=True).start()

        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline and len(front_end.rm_ips) != 2:
            time.sleep(0.02)
        self.assertEqual(front_end.rm_ips, {"127.0.0.2", "127.0.0.3"})

        client = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        client.bind(("127.0.0.4", 0))
        client.settimeout(2.0)
        try:
            client.sendto(DISCOVER, ("127.0.0.1", self.port))
            self.assertEqual(client.recvfrom(64)[0], b"S")
            client.sendto(pack_request(1, 7), ("127.0.0.1", self.port))
            first_ack = unpack_ack(client.recvfrom(64)[0])
            self.assertEqual((first_ack.request_id, first_ack.total_sum), (1, 7))

            # Simula a queda abrupta: 127.0.0.3 deve vencer por ser o maior IP.
            self._close_server(front_end)
            deadline = time.monotonic() + 20.0
            while time.monotonic() < deadline and rm_high.replacement is None:
                time.sleep(0.02)
            self.assertIsNotNone(rm_high.replacement)
            new_front_end = rm_high.replacement
            assert new_front_end is not None
            if new_front_end not in self.created:
                self.created.append(new_front_end)
            self.assertEqual(new_front_end.own_ip, "127.0.0.3")

            # A promoção publica o novo FE antes de o thread do servidor
            # iniciar seu novo laço de recepção. Aguarda essa troca de papel
            # antes de enviar a próxima descoberta do cliente.
            # Podem coexistir duas rodadas de eleição iniciadas no mesmo
            # instante. Aguarda a estabilização completa antes de falar com o
            # FE promovido.
            deadline = time.monotonic() + 3.0
            while time.monotonic() < deadline and new_front_end not in self.promoted:
                time.sleep(0.01)
            self.assertIn(new_front_end, self.promoted)

            # O antigo FE regressa como RM depois da eleição. Aguardar ambos
            # os JOINs também exercita a sincronização com o FE promovido.
            recovered = Replica(self.port, "127.0.0.3", "127.0.0.1")
            self.created.append(recovered)
            threading.Thread(target=self._run_server, args=(recovered,), daemon=True).start()
            deadline = time.monotonic() + 4.0
            while time.monotonic() < deadline and not (recovered.active and rm_low.active):
                time.sleep(0.02)
            self.assertTrue(recovered.active)
            self.assertTrue(rm_low.active)

            client.sendto(DISCOVER, ("127.0.0.3", self.port))
            self.assertEqual(client.recvfrom(64)[0], b"S")
            client.sendto(pack_request(2, 5), ("127.0.0.3", self.port))
            second_ack = unpack_ack(client.recvfrom(64)[0])
            self.assertEqual(
                (second_ack.request_id, second_ack.num_reqs, second_ack.total_sum),
                (2, 2, 12),
            )
            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline and any(r.expected_seq < 3 for r in (recovered, rm_low)):
                time.sleep(0.02)
            for replica in (recovered, rm_low):
                self.assertEqual((replica.expected_seq, replica.total_sum), (3, 12))
        finally:
            client.close()

    def test_lone_promoted_frontend_accepts_new_request(self) -> None:
        """O único RM sobrevivente continua o serviço após virar FE."""
        front_end = FrontEnd(self.port, "127.0.0.1")
        rm = Replica(self.port, "127.0.0.1", "127.0.0.2")
        self.created.extend((front_end, rm))
        for server in (front_end, rm):
            threading.Thread(target=self._run_server, args=(server,), daemon=True).start()

        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline and front_end.rm_ips != {"127.0.0.2"}:
            time.sleep(0.02)
        self.assertEqual(front_end.rm_ips, {"127.0.0.2"})

        client = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        client.bind(("127.0.0.4", 0))
        client.settimeout(2.0)
        try:
            client.sendto(DISCOVER, ("127.0.0.1", self.port))
            self.assertEqual(client.recvfrom(64)[0], b"S")
            client.sendto(pack_request(1, 7), ("127.0.0.1", self.port))
            first_ack = unpack_ack(client.recvfrom(64)[0])
            self.assertEqual((first_ack.request_id, first_ack.total_sum), (1, 7))

            self._close_server(front_end)
            deadline = time.monotonic() + 20.0
            while time.monotonic() < deadline and rm.replacement is None:
                time.sleep(0.02)
            self.assertIsNotNone(rm.replacement)
            new_front_end = rm.replacement
            assert new_front_end is not None
            if new_front_end not in self.created:
                self.created.append(new_front_end)

            deadline = time.monotonic() + 3.0
            while time.monotonic() < deadline and new_front_end not in self.promoted:
                time.sleep(0.01)
            self.assertIn(new_front_end, self.promoted)

            client.sendto(DISCOVER, ("127.0.0.2", self.port))
            self.assertEqual(client.recvfrom(64)[0], b"S")
            client.sendto(pack_request(2, 5), ("127.0.0.2", self.port))
            second_ack = unpack_ack(client.recvfrom(64)[0])
            self.assertEqual(
                (second_ack.request_id, second_ack.num_reqs, second_ack.total_sum),
                (2, 2, 12),
            )
        finally:
            client.close()

    def test_server_discovery_reaches_frontend(self) -> None:
        """O socket do FE recebe a descoberta por broadcast."""
        own_ip = SumServer.get_local_ip()
        front_end = FrontEnd(self.port, own_ip)
        self.created.append(front_end)
        threading.Thread(target=self._run_server, args=(front_end,), daemon=True).start()
        time.sleep(0.05)
        self.assertEqual(discover_fe(self.port), (own_ip, True))

    def test_replica_recovers_packet_lost_after_quorum(self) -> None:
        front_end = FrontEnd(self.port, "127.0.0.1")
        replicas = [Replica(self.port, "127.0.0.1", f"127.0.0.{i}") for i in (2, 3, 4)]
        self.created.extend((front_end, *replicas))
        lagging = replicas[0]
        allow_first = threading.Event()
        original_handler = lagging._handle_replicate

        def drop_first(data: bytes, address: tuple[str, int]) -> None:
            if unpack_replicate(data).seq_id == 1 and not allow_first.is_set():
                return
            original_handler(data, address)

        lagging._handle_replicate = drop_first
        for server in (front_end, *replicas):
            threading.Thread(target=self._run_server, args=(server,), daemon=True).start()
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline and len(front_end.rm_ips) != 3:
            time.sleep(0.02)
        self.assertEqual(len(front_end.rm_ips), 3)

        client = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        client.bind(("127.0.0.5", 0))
        client.settimeout(2.0)
        try:
            client.sendto(DISCOVER, (front_end.own_ip, self.port))
            self.assertEqual(client.recvfrom(64)[0], b"S")
            client.sendto(pack_request(1, 7), (front_end.own_ip, self.port))
            self.assertEqual(unpack_ack(client.recvfrom(64)[0]).total_sum, 7)
            self.assertEqual(lagging.expected_seq, 1)
            allow_first.set()
            deadline = time.monotonic() + 3.0
            while time.monotonic() < deadline and lagging.expected_seq != 2:
                time.sleep(0.02)
            self.assertEqual((lagging.expected_seq, lagging.total_sum), (2, 7))
        finally:
            client.close()

    def test_ring_skips_a_failed_successor(self) -> None:
        """O nó .2 precisa pular .3 e ainda eleger o maior IP (.4)."""
        front_end = FrontEnd(self.port, "127.0.0.1")
        rm_low = Replica(self.port, "127.0.0.1", "127.0.0.2")
        rm_failed = Replica(self.port, "127.0.0.1", "127.0.0.3")
        rm_high = Replica(self.port, "127.0.0.1", "127.0.0.4")
        self.created.extend((front_end, rm_low, rm_failed, rm_high))
        for server in (front_end, rm_low, rm_failed, rm_high):
            threading.Thread(target=self._run_server, args=(server,), daemon=True).start()

        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline and len(front_end.rm_ips) != 3:
            time.sleep(0.02)
        self.assertEqual(
            front_end.rm_ips,
            {"127.0.0.2", "127.0.0.3", "127.0.0.4"},
        )

        # O RM .3 é o sucessor imediato de .2 no anel, mas cai antes do FE.
        self._close_server(rm_failed)
        self._close_server(front_end)
        deadline = time.monotonic() + 20.0
        while time.monotonic() < deadline and rm_high.replacement is None:
            time.sleep(0.02)
        self.assertIsNotNone(rm_high.replacement)
        new_front_end = rm_high.replacement
        assert new_front_end is not None
        if new_front_end not in self.created:
            self.created.append(new_front_end)
        self.assertEqual(new_front_end.own_ip, "127.0.0.4")

        # O FE promovido começa sem RMs no quórum e aguarda o JOIN do
        # sobrevivente; o sucessor que caiu não deve voltar ao conjunto.
        deadline = time.monotonic() + 15.0
        while time.monotonic() < deadline and new_front_end.rm_ips != {"127.0.0.2"}:
            time.sleep(0.02)
        self.assertEqual(new_front_end.rm_ips, {"127.0.0.2"})

        client = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        client.bind(("127.0.0.5", 0))
        client.settimeout(2.0)
        try:
            client.sendto(DISCOVER, ("127.0.0.4", self.port))
            self.assertEqual(client.recvfrom(64)[0], b"S")
            client.sendto(pack_request(1, 7), ("127.0.0.4", self.port))
            acknowledgement = unpack_ack(client.recvfrom(64)[0])
            self.assertEqual(
                (
                    acknowledgement.request_id,
                    acknowledgement.num_reqs,
                    acknowledgement.total_sum,
                ),
                (1, 1, 7),
            )
        finally:
            client.close()

    def test_promoted_frontend_waits_for_replicas_to_rejoin(self) -> None:
        """O novo FE não conta no quórum RMs ainda não sincronizados."""
        replica = Replica(self.port, "127.0.0.1", "127.0.0.4")
        self.created.append(replica)
        with replica.state_lock:
            replica.rm_ips = {"127.0.0.2", "127.0.0.3", "127.0.0.4"}

        promoted = FrontEnd.from_replica(replica)
        self.created.append(promoted)

        self.assertEqual(promoted.rm_ips, set())
        self.assertEqual(promoted.rm_last_seen, {})

    def test_restarted_rm_cannot_reuse_its_previous_generation(self) -> None:
        """ACK atrasado do processo morto não reativa o mesmo IPv4."""
        front_end = FrontEnd(self.port, "127.0.0.1")
        self.created.append(front_end)
        rm_ip = "127.0.0.2"
        old_generation = 101
        new_generation = 202

        with front_end.coord_lock:
            front_end.rm_ips.add(rm_ip)
            front_end.rm_last_seen[rm_ip] = time.monotonic()
            front_end.rm_generations[rm_ip] = old_generation

        # A nova geração remove o processo antigo do quórum antes de receber
        # o snapshot. A confirmação anterior não pode desfazer essa remoção.
        front_end._handle_rm_join(
            pack_rm_join(new_generation),
            (rm_ip, self.port),
        )
        self.assertNotIn(rm_ip, front_end.rm_ips)
        self.assertIn(rm_ip, front_end.rm_sync_pending)

        front_end._handle_rm_snapshot_ack(
            pack_rm_snapshot_ack(old_generation, front_end.rm_snapshot_ids[rm_ip]),
            (rm_ip, self.port),
        )
        self.assertNotIn(rm_ip, front_end.rm_ips)

        front_end._handle_rm_snapshot_ack(
            pack_rm_snapshot_ack(new_generation, front_end.rm_snapshot_ids[rm_ip]),
            (rm_ip, self.port),
        )
        self.assertIn(rm_ip, front_end.rm_ips)
        self.assertNotIn(rm_ip, front_end.rm_sync_pending)

    def test_replica_waits_for_join_authorization_before_voting(self) -> None:
        """Um RM sem autorização não aplica multicast nem envia REPLICA_ACK."""
        front_end = FrontEnd(self.port, "127.0.0.1")
        replica = Replica(self.port, "127.0.0.1", "127.0.0.2")
        self.created.extend((front_end, replica))
        operation = pack_replicate(1, 7, "127.0.0.3", 1)

        front_end.socket.settimeout(0.05)
        replica._handle_replicate(operation, ("127.0.0.1", self.port))
        with self.assertRaises(socket.timeout):
            front_end.socket.recvfrom(64)

        replica._handle_rm_snapshot(
            pack_rm_snapshot(0, 0, 1, generation=replica.generation, snapshot_id=1),
            ("127.0.0.1", self.port),
        )
        # Consome o SNAPSHOT_ACK que a réplica enviou ao FE.
        front_end.socket.recvfrom(64)
        replica._handle_rm_join_ack(
            pack_rm_join_ack(replica.generation, 1),
            ("127.0.0.1", self.port),
        )
        replica._handle_replicate(operation, ("127.0.0.1", self.port))

        acknowledgement = unpack_replica_ack(front_end.socket.recvfrom(64)[0])
        self.assertEqual(
            (acknowledgement.seq_id, acknowledgement.num_reqs, acknowledgement.total_sum),
            (1, 1, 7),
        )

    def test_restarted_replica_resyncs_before_processing_new_request(self) -> None:
        """Reiniciar um RM no mesmo IP não introduz voto com estado zerado."""
        front_end = FrontEnd(self.port, "127.0.0.1")
        old_replica = Replica(self.port, "127.0.0.1", "127.0.0.2")
        survivor = Replica(self.port, "127.0.0.1", "127.0.0.3")
        self.created.extend((front_end, old_replica, survivor))
        for server in (front_end, old_replica, survivor):
            threading.Thread(target=self._run_server, args=(server,), daemon=True).start()

        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline and len(front_end.rm_ips) != 2:
            time.sleep(0.02)
        self.assertEqual(front_end.rm_ips, {"127.0.0.2", "127.0.0.3"})

        client = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        client.bind(("127.0.0.4", 0))
        client.settimeout(2.0)
        try:
            client.sendto(DISCOVER, ("127.0.0.1", self.port))
            self.assertEqual(client.recvfrom(64)[0], b"S")
            client.sendto(pack_request(1, 7), ("127.0.0.1", self.port))
            self.assertEqual(unpack_ack(client.recvfrom(64)[0]).total_sum, 7)

            self._close_server(old_replica)
            recovered = Replica(self.port, "127.0.0.1", "127.0.0.2")
            self.created.append(recovered)
            threading.Thread(target=self._run_server, args=(recovered,), daemon=True).start()

            deadline = time.monotonic() + 3.0
            while time.monotonic() < deadline and not recovered.active:
                time.sleep(0.02)
            self.assertTrue(recovered.active)
            self.assertEqual(front_end.rm_ips, {"127.0.0.2", "127.0.0.3"})

            client.sendto(pack_request(2, 5), ("127.0.0.1", self.port))
            acknowledgement = unpack_ack(client.recvfrom(64)[0])
            self.assertEqual(
                (
                    acknowledgement.request_id,
                    acknowledgement.num_reqs,
                    acknowledgement.total_sum,
                ),
                (2, 2, 12),
            )
        finally:
            client.close()


class ReplicaRecoveryTest(unittest.TestCase):
    """Exercita perdas e reordenação sem depender da rede ou de temporização."""

    class CaptureSocket:
        def __init__(self) -> None:
            self.sent: list[tuple[bytes, tuple[str, int]]] = []

        def sendto(self, data: bytes, address: tuple[str, int]) -> None:
            self.sent.append((data, address))

    def setUp(self) -> None:
        self.fe_ip, self.rm_ip, self.port = "127.0.0.1", "127.0.0.2", 4000
        self.fe = FrontEnd.__new__(FrontEnd)
        self.fe.coord_lock = threading.Lock()
        self.fe.socket = self.CaptureSocket()
        self.fe.port = self.port
        self.fe.num_reqs = self.fe.total_sum = 0
        self.fe.next_commit_seq = self.fe.next_seq = 1
        self.fe.clients = {}
        self.fe.rm_sync_seq = {}
        self.fe.rm_snapshot_ids = {}
        self.fe.next_snapshot_id = 1
        self.fe.rm_generations = {self.rm_ip: 42}
        self.fe.rm_sync_pending = {self.rm_ip}
        self.fe.rm_ips = set()
        self.fe.rm_last_seen = {}
        self.fe.pending_quorums = {}
        self.fe._send_topology = lambda: None

        self.rm = Replica.__new__(Replica)
        self.rm.state_lock = threading.Lock()
        self.rm.socket = self.CaptureSocket()
        self.rm.port = self.port
        self.rm.fe_ip = self.fe_ip
        self.rm.generation = 42
        self.rm.snapshot_id = 0
        self.rm.stop_event = threading.Event()
        self.rm.pending_ops = {}
        self.rm.recent_acks = {}
        self.rm.client_states = {}
        self.rm.active = self.rm.synced = False
        self.rm.expected_seq = 1
        self.rm.num_reqs = self.rm.total_sum = 0

    def test_snapshot_ack_identifies_exact_snapshot(self) -> None:
        self.fe._send_rm_snapshot(self.rm_ip)
        old_snapshot = self.fe.socket.sent[-1][0]
        self.fe.next_seq = self.fe.next_commit_seq = 3
        self.fe.num_reqs = self.fe.total_sum = 2
        self.fe._send_rm_snapshot(self.rm_ip)
        new_snapshot = self.fe.socket.sent[-1][0]

        self.rm._handle_rm_snapshot(old_snapshot, (self.fe_ip, self.port))
        old_ack = self.rm.socket.sent[-1][0]
        self.fe._handle_rm_snapshot_ack(old_ack, (self.rm_ip, self.port))
        self.assertNotIn(self.rm_ip, self.fe.rm_ips)

        self.rm._handle_rm_snapshot(new_snapshot, (self.fe_ip, self.port))
        new_ack = self.rm.socket.sent[-1][0]
        self.rm._handle_rm_snapshot(old_snapshot, (self.fe_ip, self.port))
        self.assertEqual(self.rm.expected_seq, 3)
        self.fe.socket.sent.clear()
        self.fe._handle_rm_snapshot_ack(new_ack, (self.rm_ip, self.port))
        join_ack = next(data for data, _ in self.fe.socket.sent if data[:1] == RM_JOIN_ACK)
        self.rm._handle_rm_join_ack(pack_rm_join_ack(42, 1), (self.fe_ip, self.port))
        self.assertFalse(self.rm.active)
        self.rm._handle_rm_join_ack(join_ack, (self.fe_ip, self.port))
        self.rm._handle_rm_snapshot(new_snapshot, (self.fe_ip, self.port))
        self.assertTrue(self.rm.active)
        self.assertEqual(self.rm.expected_seq, 3)

    def test_heartbeat_recovers_lost_committed_operation(self) -> None:
        self.rm.active = self.rm.synced = True
        self.fe.rm_ips.add(self.rm_ip)
        self.fe.rm_sync_pending.clear()
        self.fe.next_seq = 3
        first = pack_replicate(1, 7, "127.0.0.3", 1)
        second = pack_replicate(2, 5, "127.0.0.3", 2)
        self.fe.pending_quorums = {
            1: {"packet": first, "completed": True},
            2: {"packet": second, "completed": True},
        }
        self.rm._handle_replicate(second, (self.fe_ip, self.port))
        self.assertEqual(self.rm.expected_seq, 1)
        heartbeat = pack_rm_progress(RM_HEARTBEAT, 42, self.rm.expected_seq)
        self.fe._handle_rm_heartbeat(heartbeat, (self.rm_ip, self.port))
        replay = [data for data, _ in self.fe.socket.sent if data[:1] == REPLICATE]
        self.assertEqual(replay, [first, second])
        # Uma resposta perdida é solicitada novamente pelo próximo heartbeat.
        self.fe.socket.sent.clear()
        self.fe._handle_rm_heartbeat(heartbeat, (self.rm_ip, self.port))
        for data, _ in self.fe.socket.sent:
            if data[:1] == REPLICATE:
                self.rm._handle_replicate(data, (self.fe_ip, self.port))
        self.assertEqual((self.rm.expected_seq, self.rm.num_reqs, self.rm.total_sum), (3, 2, 12))
        self.assertFalse(self.rm.pending_ops)

    def test_heartbeat_detects_missing_last_operation_and_expired_history(self) -> None:
        self.rm.active = self.rm.synced = True
        self.fe.rm_ips.add(self.rm_ip)
        self.fe.next_seq = 2
        heartbeat = pack_rm_progress(RM_HEARTBEAT, 42, 1)
        self.fe._handle_rm_heartbeat(heartbeat, (self.rm_ip, self.port))
        resync = next(data for data, _ in self.fe.socket.sent if data[:1] == RM_RESYNC)
        self.rm._join_cluster = lambda: None
        self.rm._handle_rm_resync(resync, (self.fe_ip, self.port))
        self.assertFalse(self.rm.active)
        self.assertNotEqual(self.rm.generation, 42)
        # Uma ordem atrasada da geração antiga não afeta a nova.
        new_generation = self.rm.generation
        self.rm._handle_rm_resync(resync, (self.fe_ip, self.port))
        self.assertEqual(self.rm.generation, new_generation)

        # A nova geração faz JOIN e recebe o estado consolidado, mesmo que a
        # operação perdida não esteja mais na janela de retransmissão.
        self.fe.num_reqs = 1
        self.fe.total_sum = 7
        self.fe.next_commit_seq = 2
        self.fe.socket.sent.clear()
        self.fe._handle_rm_join(pack_rm_join(new_generation), (self.rm_ip, self.port))
        snapshot = next(data for data, _ in self.fe.socket.sent if data[:1] == RM_SNAPSHOT)
        self.rm.socket.sent.clear()
        self.rm._handle_rm_snapshot(snapshot, (self.fe_ip, self.port))
        acknowledgement = self.rm.socket.sent[-1][0]
        self.fe.socket.sent.clear()
        self.fe._handle_rm_snapshot_ack(acknowledgement, (self.rm_ip, self.port))
        join_ack = next(data for data, _ in self.fe.socket.sent if data[:1] == RM_JOIN_ACK)
        self.rm._handle_rm_join_ack(join_ack, (self.fe_ip, self.port))
        self.assertTrue(self.rm.active)
        self.assertEqual((self.rm.expected_seq, self.rm.total_sum), (2, 7))


class ClientUdpResetTest(unittest.TestCase):
    """Garante que resets UDP do Windows não interrompam o failover."""

    class _Console:
        def __init__(self) -> None:
            self.messages: list[str] = []

        def log(self, message: str) -> None:
            self.messages.append(message)

    class _ResetThenAckSocket:
        def __init__(self, server: tuple[str, int], acknowledgement: bytes) -> None:
            self.server = server
            self.acknowledgement = acknowledgement
            self.sent: list[tuple[bytes, tuple[str, int]]] = []
            self.receives = 0

        def sendto(self, data: bytes, address: tuple[str, int]) -> None:
            self.sent.append((data, address))

        def settimeout(self, _timeout: float) -> None:
            pass

        def recvfrom(self, _size: int) -> tuple[bytes, tuple[str, int]]:
            self.receives += 1
            if self.receives == 1:
                # Mesmo erro emitido pelo Winsock após receber ICMP de uma
                # porta UDP fechada no FE que acabou de cair.
                raise ConnectionResetError(10054, "Connection reset by peer")
            return self.acknowledgement, self.server

    def test_udp_reset_is_retried_like_a_timeout(self) -> None:
        server = ("192.0.2.10", 4000)
        console = self._Console()
        fake_socket = self._ResetThenAckSocket(server, pack_ack(4, 4, 19))
        # O método testado não depende do construtor; criar a instância desta
        # forma deixa a prova unitária independente de sockets reais.
        client = SumClient.__new__(SumClient)
        client.console = console
        client.socket = fake_socket
        client.server = server

        self.assertTrue(client._send_until_acknowledged(4, 6))
        self.assertEqual(len(fake_socket.sent), 2)
        self.assertTrue(any("TIMEOUT id_req 4 value 6" in line for line in console.messages))
        self.assertTrue(any("RESEND id_req 4 value 6" in line for line in console.messages))


if __name__ == "__main__":
    unittest.main()
