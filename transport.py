"""Tầng truyền thông TCP socket (frame 4 byte độ dài + JSON), bộ đếm thông điệp và logger an toàn luồng."""
import json
import queue
import socket
import socketserver
import threading

MAX_FRAME = 65536


def encode_frame(obj):
    raw = json.dumps(obj, ensure_ascii=False, allow_nan=False).encode("utf-8")
    if len(raw) > MAX_FRAME:
        raise ValueError("frame exceeds limit")
    return len(raw).to_bytes(4, "big") + raw


def read_exact(sock, size):
    buf = bytearray()
    while len(buf) < size:
        chunk = sock.recv(size - len(buf))
        if not chunk:
            raise ConnectionError("socket closed mid-frame")
        buf.extend(chunk)
    return bytes(buf)


def recv_frame(sock):
    length = int.from_bytes(read_exact(sock, 4), "big")
    if not 0 < length <= MAX_FRAME:
        raise ValueError("invalid frame length")
    return json.loads(read_exact(sock, length).decode("utf-8"))


def send_rpc(address, payload, timeout=0.35):
    """Gửi một thông điệp JSON qua kết nối TCP ngắn và chờ phản hồi."""
    frame = encode_frame(payload)
    with socket.create_connection(address, timeout=timeout) as sock:
        sock.settimeout(timeout)
        sock.sendall(frame)
        return recv_frame(sock)


class MessageMetrics:
    """Bộ đếm số lượng thông điệp bầu chọn an toàn luồng (bỏ qua PING/PONG khi đo chi phí bầu)."""

    def __init__(self):
        self._lock = threading.Lock()
        self._counts = {}

    def record(self, msg_type):
        with self._lock:
            self._counts[msg_type] = self._counts.get(msg_type, 0) + 1

    def snapshot(self):
        with self._lock:
            return dict(self._counts)

    def election_total(self):
        with self._lock:
            return sum(
                v for k, v in self._counts.items()
                if k in ("ELECTION", "OK", "COORDINATOR", "RING_ELECTION", "RING_COORDINATOR")
            )


class QueueLogger:
    """Ghi nhật ký tuần tự qua hàng đợi để các luồng socket không in xen kẽ nhau."""

    def __init__(self, sink=print):
        self._sink = sink
        self._queue = queue.Queue()
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def _run(self):
        while not self._stop.is_set() or not self._queue.empty():
            try:
                line = self._queue.get(timeout=0.02)
            except queue.Empty:
                continue
            self._sink(line)
            self._queue.task_done()

    def log(self, line):
        self._queue.put(line)

    def flush_and_close(self):
        self._stop.set()
        self._thread.join(timeout=2.0)


class _RPCHandler(socketserver.BaseRequestHandler):
    def handle(self):
        self.request.settimeout(0.5)
        try:
            msg = recv_frame(self.request)
            reply = self.server.handler_fn(msg)
            self.request.sendall(encode_frame(reply))
        except (OSError, ValueError, TypeError):
            return


class ThreadingNodeServer(socketserver.ThreadingMixIn, socketserver.TCPServer):
    daemon_threads = True
    allow_reuse_address = True
