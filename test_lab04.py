import threading
import time
import unittest

from bully_node import BullyCluster, NodeState
from ring_node import RingCluster


class LeaderElectionTest(unittest.TestCase):
    def test_bully_automated_failure_detection_and_p4_elected(self):
        logs = []
        cluster = BullyCluster(
            node_ids=(1, 2, 3, 4, 5),
            sink=logs.append,
            rpc_timeout=0.15,
            heartbeat_interval=0.08,
            max_missed=2,
            coord_wait_timeout=0.5,
            auto_monitor=False,
        )
        try:
            cluster.start()
            cluster.crash_node(5)
            cluster.nodes[2].set_monitor_enabled(True)
            self.assertTrue(cluster.wait_for_leader(4, timeout=4.0))
            self.assertEqual(cluster.nodes[4].state, NodeState.LEADER)
            for nid in (1, 2, 3):
                self.assertEqual(cluster.nodes[nid].state, NodeState.FOLLOWER)
                self.assertEqual(cluster.nodes[nid].coordinator_id, 4)
            self.assertTrue(any("Timeout detected!" in line for line in logs))
            self.assertTrue(any("ELECTION" in line for line in logs))
            self.assertTrue(any("Reply OK" in line for line in logs))
            self.assertTrue(any("COORDINATOR" in line for line in logs))
        finally:
            cluster.shutdown()

    def test_bully_best_and_worst_case_message_counts(self):
        # Best case (N=5, P4 initiates): 1 ELECTION (to P5) + 3 COORDINATOR = 4
        best = BullyCluster(node_ids=(1, 2, 3, 4, 5), sink=lambda _: None, auto_monitor=False, rpc_timeout=0.12)
        try:
            best.start()
            best.crash_node(5)
            best.nodes[4].start_election_sync()
            self.assertTrue(best.wait_for_leader(4, timeout=3.0))
            self.assertEqual(best.metrics.election_total(), 4)
        finally:
            best.shutdown()

        # Worst case (N=5, P1 initiates): N^2 - N - 1 = 19
        worst = BullyCluster(node_ids=(1, 2, 3, 4, 5), sink=lambda _: None, auto_monitor=False, rpc_timeout=0.12)
        try:
            worst.start()
            worst.crash_node(5)
            worst.nodes[1].start_election_sync()
            self.assertTrue(worst.wait_for_leader(4, timeout=4.0))
            time.sleep(0.15)
            self.assertEqual(worst.metrics.election_total(), 19)
        finally:
            worst.shutdown()

    def test_bully_concurrent_initiators_converge(self):
        cluster = BullyCluster(node_ids=(1, 2, 3, 4, 5), sink=lambda _: None, auto_monitor=False, rpc_timeout=0.15)
        try:
            cluster.start()
            cluster.crash_node(5)
            barrier = threading.Barrier(3)

            def trigger(nid):
                barrier.wait()
                cluster.nodes[nid].start_election_sync()

            threads = [threading.Thread(target=trigger, args=(nid,)) for nid in (1, 2, 3)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()
            self.assertTrue(cluster.wait_for_leader(4, timeout=4.0))
            leaders = [n.node_id for n in cluster.nodes.values() if n.is_alive() and n.state == NodeState.LEADER]
            self.assertEqual(leaders, [4])
        finally:
            cluster.shutdown()

    def test_bully_cascading_crash_and_recovery(self):
        cluster = BullyCluster(
            node_ids=(1, 2, 3, 4, 5),
            sink=lambda _: None,
            rpc_timeout=0.14,
            heartbeat_interval=0.08,
            max_missed=2,
            coord_wait_timeout=0.5,
            auto_monitor=True,
        )
        try:
            cluster.start()
            cluster.crash_node(5)
            self.assertTrue(cluster.wait_for_leader(4, timeout=4.0))
            cluster.crash_node(4)
            self.assertTrue(cluster.wait_for_leader(3, timeout=4.0))
            cluster.recover_node(5)
            self.assertTrue(cluster.wait_for_leader(5, timeout=4.0))
            self.assertEqual(cluster.nodes[5].state, NodeState.LEADER)
        finally:
            cluster.shutdown()

    def test_bully_challenge_lower_id_coordinator(self):
        cluster = BullyCluster(node_ids=(1, 2, 3, 4, 5), sink=lambda _: None, auto_monitor=False, rpc_timeout=0.15)
        try:
            cluster.start()
            # Giả lập P2 tuyên bố leader trái phép gửi cho P4 đang sống -> P4 phản bác và thắng lại
            reply = cluster.nodes[4].handle_message({"type": "COORDINATOR", "from": 2, "leader": 2})
            self.assertEqual(reply["type"], "CHALLENGED")
            self.assertTrue(cluster.wait_for_leader(5, timeout=3.0))
        finally:
            cluster.shutdown()

    def test_ring_election_exact_2n_messages(self):
        logs = []
        ring = RingCluster(node_ids=(1, 2, 3, 4, 5), sink=logs.append, rpc_timeout=0.15)
        try:
            ring.start()
            ring.crash_node(5)
            ring.nodes[2].initiate_election()
            self.assertTrue(ring.wait_for_leader(4, timeout=3.0))
            self.assertEqual(ring.metrics.election_total(), 8)  # 2 * 4 alive nodes
            self.assertTrue(any("MAX ID = P4" in line for line in logs))
        finally:
            ring.shutdown()

    def test_ring_multiple_dead_nodes_bypass(self):
        ring = RingCluster(node_ids=(1, 2, 3, 4, 5), sink=lambda _: None, rpc_timeout=0.15)
        try:
            ring.start()
            ring.crash_node(5)
            ring.crash_node(4)
            ring.nodes[1].initiate_election()
            self.assertTrue(ring.wait_for_leader(3, timeout=3.0))
            self.assertEqual(ring.metrics.election_total(), 6)  # 2 * 3 alive nodes
        finally:
            ring.shutdown()
