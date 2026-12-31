"""Cài đặt thuật toán bầu chọn Ring qua TCP socket để đối chiếu định lượng với Bully."""
import threading
import time

from transport import MessageMetrics, QueueLogger, ThreadingNodeServer, _RPCHandler, send_rpc


class RingNode:
    def __init__(self, node_id, ring_order, directory, log_fn, metrics, done_event, rpc_timeout=0.2):
        self.node_id = node_id
        self.ring_order = ring_order
        self.directory = directory
        self.log = log_fn
        self.metrics = metrics
        self.done_event = done_event
        self.rpc_timeout = rpc_timeout
        self.coordinator_id = max(ring_order)
        self._alive = False
        self._lock = threading.RLock()
        self._server = None
        self._thread = None

    def start(self, initial_leader=None):
        with self._lock:
            self._server = ThreadingNodeServer(("127.0.0.1", 0), _RPCHandler)
            self._server.handler_fn = self.handle_message
            self.directory[self.node_id] = self._server.server_address[:2]
            self._alive = True
            if initial_leader is not None:
                self.coordinator_id = initial_leader
            self._thread = threading.Thread(target=self._server.serve_forever, args=(0.02,), daemon=True)
            self._thread.start()

    def crash(self):
        with self._lock:
            if not self._alive:
                return
            self._alive = False
            srv, t = self._server, self._thread
        if srv is not None:
            srv.shutdown()
            if t is not None:
                t.join(timeout=1.5)
            srv.server_close()

    def _send_to_next_alive(self, msg):
        idx = self.ring_order.index(self.node_id)
        for offset in range(1, len(self.ring_order)):
            nxt = self.ring_order[(idx + offset) % len(self.ring_order)]
            addr = self.directory.get(nxt)
            if addr is None:
                continue
            try:
                send_rpc(addr, msg, timeout=self.rpc_timeout)
                self.metrics.record(msg["type"])
                return nxt
            except OSError:
                self.metrics.record("RING_PROBE_FAIL")
                continue
        return None

    def initiate_election(self):
        self.log(f"[P{self.node_id}] Ring timeout detected! Forwarding RING_ELECTION [{self.node_id}]")
        msg = {"type": "RING_ELECTION", "initiator": self.node_id, "candidates": [self.node_id]}
        threading.Thread(target=self._send_to_next_alive, args=(msg,), daemon=True).start()

    def handle_message(self, msg):
        with self._lock:
            if not self._alive:
                return {"type": "DEAD"}
            mtype = msg.get("type")
            initiator = msg.get("initiator")

            if mtype == "RING_ELECTION":
                candidates = list(msg.get("candidates", []))
                if initiator == self.node_id:
                    winner = max(candidates)
                    self.coordinator_id = winner
                    self.log(
                        f"[P{self.node_id}] RING_ELECTION returned with {candidates} -> "
                        f"MAX ID = P{winner}. Sending RING_COORDINATOR..."
                    )
                    coord_msg = {"type": "RING_COORDINATOR", "initiator": self.node_id, "leader": winner}
                    threading.Thread(target=self._send_to_next_alive, args=(coord_msg,), daemon=True).start()
                    return {"type": "OK"}
                if self.node_id not in candidates:
                    candidates.append(self.node_id)
                self.log(f"[P{self.node_id}] Recv RING_ELECTION -> appended P{self.node_id} -> {candidates}")
                fwd = {"type": "RING_ELECTION", "initiator": initiator, "candidates": candidates}
                threading.Thread(target=self._send_to_next_alive, args=(fwd,), daemon=True).start()
                return {"type": "OK"}

            if mtype == "RING_COORDINATOR":
                leader = msg.get("leader")
                self.coordinator_id = leader
                if initiator == self.node_id:
                    self.log(f"[P{self.node_id}] RING_COORDINATOR completed full ring (Leader = P{leader})")
                    self.done_event.set()
                    return {"type": "OK"}
                self.log(f"[P{self.node_id}] Accepted RING_COORDINATOR P{leader}")
                threading.Thread(target=self._send_to_next_alive, args=(msg,), daemon=True).start()
                return {"type": "OK"}

            return {"type": "ERROR"}


class RingCluster:
    def __init__(self, node_ids=(1, 2, 3, 4, 5), sink=print, rpc_timeout=0.2):
        self.node_ids = list(node_ids)
        self.directory = {}
        self.metrics = MessageMetrics()
        self.done_event = threading.Event()
        self.logger = QueueLogger(sink=sink)
        self.nodes = {
            nid: RingNode(nid, self.node_ids, self.directory, self.logger.log, self.metrics, self.done_event, rpc_timeout)
            for nid in self.node_ids
        }

    def start(self):
        leader = max(self.node_ids)
        for nid in self.node_ids:
            self.nodes[nid].start(initial_leader=leader)

    def crash_node(self, node_id):
        self.logger.log(f"[SYSTEM] Ring Active Leader P{node_id} terminated.")
        self.nodes[node_id].crash()

    def wait_for_leader(self, expected_leader, timeout=3.0):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            alive = [n for n in self.nodes.values() if n._alive]
            if self.done_event.is_set() and alive and all(n.coordinator_id == expected_leader for n in alive):
                return True
            time.sleep(0.03)
        return False

    def shutdown(self):
        for n in self.nodes.values():
            n.crash()
        self.logger.flush_and_close()
