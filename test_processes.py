import unittest

from process_demo import process_demo


class ProcessElectionTest(unittest.TestCase):
    def test_real_process_failures(self):
        trace = []
        pids, elected, survivor = process_demo(trace.append)
        self.assertEqual(len(set(pids.values())), 5)
        self.assertEqual(set(elected), {1, 2, 3, 4})
        self.assertTrue(all(s[1] == 4 for s in elected.values()))
        self.assertEqual(survivor[2][:2], ("LEADER", 2))
        for token in ("Timeout detected", "Send ELECTION", "Reply OK", "Broadcast COORDINATOR"):
            self.assertTrue(any(token in line for line in trace), token)
