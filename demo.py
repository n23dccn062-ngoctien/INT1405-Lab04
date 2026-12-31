"""Chạy toàn bộ kịch bản bầu chọn Leader (Bully, Cascading Crash, Recovery, Concurrent, Ring & Benchmark)."""
from process_demo import process_demo
import json
import os
import time

from bully_node import BullyCluster
from ring_node import RingCluster


def run_scenario_1_bully():
    print("1. Bully Election Protocol (5 TCP Nodes P1..P5, P5 Crashed, P2 Detects Timeout)")
    cluster = BullyCluster(
        node_ids=(1, 2, 3, 4, 5),
        rpc_timeout=0.18,
        heartbeat_interval=0.10,
        max_missed=2,
        coord_wait_timeout=0.6,
        auto_monitor=False,
    )
    try:
        cluster.start()
        cluster.crash_node(5)
        # Chỉ bật monitor trên P2 trước để tái hiện gọn gàng chuỗi P2 -> P3, P4, P5 -> P4 thắng
        cluster.nodes[2].set_monitor_enabled(True)
        assert cluster.wait_for_leader(4, timeout=4.0), "Cluster failed to elect P4"
        time.sleep(0.15)
        counts = cluster.metrics.snapshot()
        total = cluster.metrics.election_total()
        print(f"--- Scenario 1 Summary: New Leader = P4 | Election messages = {total} | breakdown = {counts} ---")
        return total, counts
    finally:
        cluster.shutdown()


def run_scenario_2_cascade_and_recovery():
    print("\n2. Cascading Coordinator Failure (P4 -> P3) & Recovery Re-join (P5 Reclaims Leadership)")
    cluster = BullyCluster(
        node_ids=(1, 2, 3, 4, 5),
        rpc_timeout=0.15,
        heartbeat_interval=0.10,
        max_missed=2,
        coord_wait_timeout=0.55,
        auto_monitor=True,
    )
    try:
        cluster.start()
        cluster.crash_node(5)
        assert cluster.wait_for_leader(4, timeout=4.0), "P4 not elected after P5 crash"
        time.sleep(0.1)
        cluster.crash_node(4)
        assert cluster.wait_for_leader(3, timeout=4.0), "P3 not elected after P4 crash"
        time.sleep(0.1)
        cluster.recover_node(5)
        assert cluster.wait_for_leader(5, timeout=4.0), "P5 did not reclaim leadership"
        time.sleep(0.1)
        print("--- Scenario 2 Summary: P5 crash -> P4 | P4 crash -> P3 | P5 recover -> P5 ---")
    finally:
        cluster.shutdown()


def run_scenario_3_ring_comparison():
    print("\n3. Ring Election Protocol Comparison (5 TCP Nodes P1..P5, P5 Crashed, P2 Initiates)")
    ring = RingCluster(node_ids=(1, 2, 3, 4, 5), rpc_timeout=0.2)
    try:
        ring.start()
        ring.crash_node(5)
        ring.nodes[2].initiate_election()
        assert ring.wait_for_leader(4, timeout=3.0), "Ring failed to elect P4"
        time.sleep(0.15)
        counts = ring.metrics.snapshot()
        total = ring.metrics.election_total()
        print(f"--- Scenario 3 Summary: New Leader = P4 | Ring delivered = {total} (= 2 * 4 alive) | breakdown = {counts} ---")
        return total, counts
    finally:
        ring.shutdown()


def run_benchmark():
    print("\n4. Empirical Message Complexity Benchmark (Real TCP Sockets, N = 3..7)")
    rows = []
    for n in (3, 4, 5, 6, 7):
        ids = tuple(range(1, n + 1))

        # Bully Best Case: node lớn thứ 2 (N-1) phát hiện N sập
        b_best = BullyCluster(node_ids=ids, sink=lambda _: None, auto_monitor=False, rpc_timeout=0.12)
        try:
            b_best.start()
            b_best.crash_node(n)
            b_best.nodes[n - 1].start_election_sync(reason="best_case")
            assert b_best.wait_for_leader(n - 1, timeout=3.0)
            best_msgs = b_best.metrics.election_total()
        finally:
            b_best.shutdown()

        # Bully Worst Case: node nhỏ nhất (1) phát hiện N sập
        b_worst = BullyCluster(node_ids=ids, sink=lambda _: None, auto_monitor=False, rpc_timeout=0.12)
        try:
            b_worst.start()
            b_worst.crash_node(n)
            b_worst.nodes[1].start_election_sync(reason="worst_case")
            assert b_worst.wait_for_leader(n - 1, timeout=8.0), f"N={n} Bully worst failed"
            time.sleep(0.25)
            worst_msgs = b_worst.metrics.election_total()
        finally:
            b_worst.shutdown()

        # Ring: node 2 (hoặc 1) khởi xướng sau khi N sập -> luôn 2*(N-1) thông điệp
        r_sim = RingCluster(node_ids=ids, sink=lambda _: None, rpc_timeout=0.15)
        try:
            r_sim.start()
            r_sim.crash_node(n)
            r_sim.nodes[1].initiate_election()
            assert r_sim.wait_for_leader(n - 1, timeout=3.0)
            time.sleep(0.12)
            ring_msgs = r_sim.metrics.election_total()
        finally:
            r_sim.shutdown()

        row = {"N": n, "alive": n - 1, "bully_best": best_msgs, "bully_worst": worst_msgs, "ring": ring_msgs}
        rows.append(row)
        print(
            f"N={n} (alive={n-1}) | Bully Best={best_msgs:2} | Bully Worst={worst_msgs:2} | Ring={ring_msgs:2}"
        )

    os.makedirs("results", exist_ok=True)
    with open(os.path.join("results", "benchmark.json"), "w", encoding="utf-8") as f:
        json.dump(rows, f, indent=2)
    return rows


if __name__ == "__main__":
    run_scenario_1_bully()
    run_scenario_2_cascade_and_recovery()
    run_scenario_3_ring_comparison()
    run_benchmark()
    process_demo()
