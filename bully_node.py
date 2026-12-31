"""Cài đặt thuật toán bầu chọn Bully qua TCP socket đa luồng kèm máy trạng thái và phát hiện lỗi heartbeat."""
from enum import Enum
import threading
import time

from transport import MessageMetrics, QueueLogger, ThreadingNodeServer, send_rpc


class NodeState(str, Enum):
    FOLLOWER = "FOLLOWER"
    ELECTION = "ELECTION"
    WAITING_COORDINATOR = "WAITING_COORDINATOR"
    LEADER = "LEADER"
    CRASHED = "CRASHED"


class BullyNode:
    """Một tiến trình nút P_i chạy TCP server và luồng giám sát heartbeat riêng."""

    def __init__(
        self,
        node_id,
        directory,
        log_fn,
        metrics,
        rpc_timeout=0.18,
        heartbeat_interval=0.12,
        max_missed=2,
        coord_wait_timeout=0.65,
        auto_monitor=True,
    ):
        self.node_id = node_id
        self.directory = directory  # dict[int, tuple[str, int]] chia sẻ địa chỉ cổng lắng nghe
        self.log = log_fn
        self.metrics = metrics
        self.rpc_timeout = rpc_timeout
        self.heartbeat_interval = heartbeat_interval
        self.max_missed = max_missed
        self.coord_wait_timeout = coord_wait_timeout
        self.auto_monitor = auto_monitor

        self._lock = threading.RLock()
        self.state = NodeState.FOLLOWER
        self.coordinator_id = max(directory.keys()) if directory else node_id
        self.election_epoch = 0
        self._alive = False
        self._in_election = False
        self._missed_heartbeats = 0
        self._wait_deadline = 0.0
        self._last_coord_broadcast = 0.0
        self._stop_event = threading.Event()
        self._server = None
        self._server_thread = None
        self._monitor_thread = None
        self.address = None

    def start(self, initial_leader=None):
        with self._lock:
            self._stop_event.clear()
            self._server = ThreadingNodeServer(("127.0.0.1", 0), self._handler_cls())
            self._server.handler_fn = self.handle_message
            self.address = self._server.server_address[:2]
            self.directory[self.node_id] = self.address
            self._alive = True
            if initial_leader is not None:
                self.coordinator_id = initial_leader
            self.state = NodeState.LEADER if self.coordinator_id == self.node_id else NodeState.FOLLOWER
            self._missed_heartbeats = 0
            self._in_election = False

            self._server_thread = threading.Thread(
                target=self._server.serve_forever, args=(0.02,), daemon=True, name=f"BullySrv-P{self.node_id}"
            )
            self._server_thread.start()

            if self.auto_monitor:
                self._monitor_thread = threading.Thread(
                    target=self._monitor_loop, daemon=True, name=f"BullyMon-P{self.node_id}"
                )
                self._monitor_thread.start()

    def _handler_cls(self):
        from transport import _RPCHandler
        return _RPCHandler

    def crash(self):
        """Ngắt tiến trình và đóng TCP socket để mô phỏng sự cố nút."""
        with self._lock:
            if not self._alive:
                return
            self._alive = False
            self.election_epoch += 1
            self.state = NodeState.CRASHED
            self._stop_event.set()
            srv = self._server
            srv_t = self._server_thread
            mon_t = self._monitor_thread
        if srv is not None:
            srv.shutdown()
            if srv_t is not None:
                srv_t.join(timeout=1.5)
            srv.server_close()
        if mon_t is not None and mon_t is not threading.current_thread():
            mon_t.join(timeout=1.5)

    def is_alive(self):
        with self._lock:
            return self._alive

    def set_monitor_enabled(self, enabled):
        self.auto_monitor = enabled
        if enabled and self._alive and (self._monitor_thread is None or not self._monitor_thread.is_alive()):
            self._monitor_thread = threading.Thread(
                target=self._monitor_loop, daemon=True, name=f"BullyMon-P{self.node_id}"
            )
            self._monitor_thread.start()

    def _get_peer_addr(self, peer_id):
        return self.directory.get(peer_id)

    def _higher_peers(self):
        return sorted(pid for pid in self.directory.keys() if pid > self.node_id)

    def _lower_peers(self):
        return sorted(pid for pid in self.directory.keys() if pid < self.node_id)

    def _monitor_loop(self):
        while not self._stop_event.is_set():
            time.sleep(self.heartbeat_interval)
            with self._lock:
                if not self._alive or not self.auto_monitor:
                    continue
                if self.state == NodeState.LEADER:
                    continue
                if self.state == NodeState.WAITING_COORDINATOR:
                    if time.monotonic() >= self._wait_deadline:
                        self.log(f"[P{self.node_id}] Timeout waiting for COORDINATOR -> Re-initiating Election...")
                        self.start_election_async(reason="coord_wait_timeout")
                    continue
                if self._in_election:
                    continue
                coord = self.coordinator_id

            if coord is None or coord == self.node_id:
                continue
            addr = self._get_peer_addr(coord)
            ok = False
            if addr is not None:
                try:
                    self.metrics.record("PING")
                    reply = send_rpc(addr, {"type": "PING", "from": self.node_id}, timeout=self.rpc_timeout)
                    ok = isinstance(reply, dict) and reply.get("type") == "PONG"
                except OSError:
                    ok = False

            if ok:
                with self._lock:
                    self._missed_heartbeats = 0
                continue

            trigger = False
            with self._lock:
                if not self._alive or self._in_election or self.state != NodeState.FOLLOWER:
                    continue
                if self.coordinator_id != coord:
                    continue
                self._missed_heartbeats += 1
                if self._missed_heartbeats >= self.max_missed:
                    self._missed_heartbeats = 0
                    trigger = True
            if trigger:
                self.log(f"[P{self.node_id}] Timeout detected! Initiating Election...")
                self.start_election_async(reason=f"leader_P{coord}_timeout")

    def handle_message(self, msg):
        with self._lock:
            if not self._alive:
                return {"type": "DEAD"}
            mtype = msg.get("type")
            sender = msg.get("from")

            if mtype == "PING":
                self.metrics.record("PONG")
                return {"type": "PONG", "from": self.node_id, "state": self.state.value}

            if mtype == "ELECTION":
                if self.node_id > sender:
                    self.log(f"[P{self.node_id}] Recv ELECTION from P{sender} -> Reply OK")
                    self.metrics.record("OK")
                    if self.state == NodeState.LEADER:
                        # Đang là leader hợp lệ -> chỉ phát lại COORDINATOR nếu lần phát trước không cùng đợt bầu
                        if time.monotonic() - self._last_coord_broadcast > self.coord_wait_timeout * 0.5:
                            threading.Thread(
                                target=self._broadcast_coordinator, daemon=True
                            ).start()
                    elif not self._in_election and self.state != NodeState.WAITING_COORDINATOR:
                        self.start_election_async(reason=f"takeover_from_P{sender}")
                    return {"type": "OK", "from": self.node_id}
                return {"type": "IGNORED", "from": self.node_id}

            if mtype == "COORDINATOR":
                new_leader = msg.get("leader")
                if new_leader is not None and new_leader >= self.node_id:
                    self.coordinator_id = new_leader
                    self.state = NodeState.LEADER if new_leader == self.node_id else NodeState.FOLLOWER
                    self._in_election = False
                    self.election_epoch += 1  # Hủy các vòng bầu cũ còn đang chờ RPC.
                    self._missed_heartbeats = 0
                    self.log(f"[P{self.node_id}] Accepted COORDINATOR P{new_leader} (state={self.state.value})")
                    return {"type": "ACK", "from": self.node_id}
                # Nếu một nút có ID nhỏ hơn tự xưng leader -> nút hiện tại phản bác bằng bầu chọn mới
                if not self._in_election:
                    self.start_election_async(reason=f"challenge_P{new_leader}")
                return {"type": "CHALLENGED", "from": self.node_id}

            return {"type": "ERROR", "reason": f"unknown message {mtype}"}

    def start_election_async(self, reason="manual"):
        with self._lock:
            if not self._alive or self._in_election:
                return None
            self._in_election = True
            self.state = NodeState.ELECTION
            self.election_epoch += 1
            my_epoch = self.election_epoch
            t = threading.Thread(
                target=self._run_election,
                args=(my_epoch, reason),
                daemon=True,
                name=f"BullyElect-P{self.node_id}",
            )
            t.start()
            return t

    def start_election_sync(self, reason="manual"):
        t = self.start_election_async(reason=reason)
        if t is not None:
            t.join(timeout=3.0)

    def _run_election(self, my_epoch, reason="manual"):
        higher = self._higher_peers()
        if higher:
            targets_str = ", ".join(f"P{p}" for p in higher)
            self.log(f"[P{self.node_id}] Send ELECTION -> {targets_str}")
        got_ok = False
        for peer in higher:
            if not self.is_alive():
                return
            addr = self._get_peer_addr(peer)
            self.metrics.record("ELECTION")
            try:
                reply = send_rpc(addr, {"type": "ELECTION", "from": self.node_id}, timeout=self.rpc_timeout)
                if isinstance(reply, dict) and reply.get("type") == "OK":
                    got_ok = True
            except OSError:
                if len(higher) == 1:
                    self.log(f"[P{self.node_id}] No reply from P{peer}")
                continue

        with self._lock:
            if not self._alive or self.election_epoch != my_epoch or self.state != NodeState.ELECTION:
                return
            if got_ok:
                self.state = NodeState.WAITING_COORDINATOR
                self._wait_deadline = time.monotonic() + self.coord_wait_timeout
                self._in_election = False
                return
            # Không có nút nào lớn hơn phản hồi -> trở thành Leader mới!
            if not higher:
                self.log(f"[P{self.node_id}] No higher node in cluster -> NEW LEADER!")
            else:
                self.log(f"[P{self.node_id}] No OK reply from higher nodes -> NEW LEADER!")
            self.coordinator_id = self.node_id
            self.state = NodeState.LEADER
            self._in_election = False
            self._missed_heartbeats = 0

        self._broadcast_coordinator()

    def _broadcast_coordinator(self):
        with self._lock:
            self._last_coord_broadcast = time.monotonic()
        lower = self._lower_peers()
        if lower:
            self.log(
                f"[P{self.node_id}] Broadcast COORDINATOR victory to "
                + ", ".join(f"P{p}" for p in lower)
            )
        for peer in lower:
            if not self.is_alive():
                return
            addr = self._get_peer_addr(peer)
            self.metrics.record("COORDINATOR")
            try:
                send_rpc(
                    addr,
                    {"type": "COORDINATOR", "from": self.node_id, "leader": self.node_id},
                    timeout=self.rpc_timeout,
                )
            except OSError:
                continue


class BullyCluster:
    """Cụm N nút (P1..PN) giao tiếp qua TCP socket chạy thuật toán Bully."""

    def __init__(
        self,
        node_ids=(1, 2, 3, 4, 5),
        sink=print,
        rpc_timeout=0.18,
        heartbeat_interval=0.12,
        max_missed=2,
        coord_wait_timeout=0.65,
        auto_monitor=True,
    ):
        self.node_ids = list(node_ids)
        self.directory = {}
        self.metrics = MessageMetrics()
        self.logger = QueueLogger(sink=sink)
        self.rpc_timeout = rpc_timeout
        self.heartbeat_interval = heartbeat_interval
        self.max_missed = max_missed
        self.coord_wait_timeout = coord_wait_timeout
        self.auto_monitor = auto_monitor
        self.initial_leader = max(self.node_ids)
        self.nodes = {
            nid: BullyNode(
                node_id=nid,
                directory=self.directory,
                log_fn=self.logger.log,
                metrics=self.metrics,
                rpc_timeout=rpc_timeout,
                heartbeat_interval=heartbeat_interval,
                max_missed=max_missed,
                coord_wait_timeout=coord_wait_timeout,
                auto_monitor=auto_monitor,
            )
            for nid in self.node_ids
        }

    def start(self):
        for nid in self.node_ids:
            self.nodes[nid].start(initial_leader=self.initial_leader)

    def crash_node(self, node_id):
        self.logger.log(f"[SYSTEM] Active Leader P{node_id} terminated." if self.nodes[node_id].state == NodeState.LEADER else f"[SYSTEM] Node P{node_id} terminated.")
        self.nodes[node_id].crash()

    def recover_node(self, node_id):
        node = self.nodes[node_id]
        if node.is_alive():
            return
        self.logger.log(f"[SYSTEM] Node P{node_id} recovered and re-joining cluster...")
        node.start(initial_leader=None)
        # Bắt đầu bầu chọn ngay khi hồi phục (Bully: nút lớn hơn giành lại quyền leader)
        node.start_election_async(reason="recovery")

    def wait_for_leader(self, expected_leader, timeout=4.0):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            alive = [n for n in self.nodes.values() if n.is_alive()]
            if alive and all(
                n.coordinator_id == expected_leader and (
                    (n.node_id == expected_leader and n.state == NodeState.LEADER)
                    or (n.node_id != expected_leader and n.state == NodeState.FOLLOWER)
                )
                for n in alive
            ):
                return True
            time.sleep(0.03)
        return False

    def shutdown(self):
        for n in self.nodes.values():
            n.crash()
        self.logger.flush_and_close()
