"""Năm nút Bully trong năm tiến trình. Pipe chỉ phục vụ khởi động và quan sát."""
import multiprocessing as mp
import os
import time
from contextlib import ExitStack

from bully_node import BullyNode
from transport import MessageMetrics


def run_node(node_id, control):
    metrics = MessageMetrics()
    events = []

    def log(line):
        events.append((time.monotonic_ns(), line))

    # P2 thăm dò sớm hơn để dễ quan sát cả ba loại thông điệp.
    directory = {}
    node = BullyNode(node_id, directory, log, metrics, auto_monitor=False,
                     heartbeat_interval=0.09 if node_id == 2 else 0.32)
    node.start(initial_leader=5)
    try:
        control.send((os.getpid(), node.address))
        directory.update(control.recv())
        node.set_monitor_enabled(True)
        control.send("ready")
        while control.recv() == "status":
            with node._lock:
                status = (node.state.value, node.coordinator_id, metrics.snapshot(), events.copy())
            control.send(status)
    except EOFError:
        pass
    finally:
        node.crash()
        control.close()


def receive(pipe):
    if not pipe.poll(8):
        raise TimeoutError("Node did not answer the observation channel")
    return pipe.recv()


def stop(process):
    if process.is_alive():
        process.terminate()
    process.join(3)
    if process.is_alive():
        process.kill()
        process.join()
    process.close()


def process_demo(output=print):
    ctx = mp.get_context("spawn")
    processes, pipes, directory, pids = {}, {}, {}, {}
    with ExitStack() as cleanup:
        output("5. Five OS processes: terminate P5, observe automatic election")
        for i in range(1, 6):
            parent, child = ctx.Pipe()
            cleanup.callback(parent.close)
            proc = ctx.Process(target=run_node, args=(i, child), name=f"P{i}")
            proc.start()
            child.close()
            cleanup.callback(stop, proc)
            processes[i], pipes[i] = proc, parent
            pids[i], directory[i] = receive(parent)
            output(f"P{i}: PID={pids[i]} TCP={directory[i]}")
        assert len(set(pids.values())) == 5
        for pipe in pipes.values():
            pipe.send(directory)
            if receive(pipe) != "ready":
                raise RuntimeError("Node failed to start")

        def observe():
            states = {}
            for i, proc in processes.items():
                if proc.is_alive():
                    pipes[i].send("status")
                    states[i] = receive(pipes[i])
            return states

        def wait_for(leader):
            deadline = time.monotonic() + 8
            while time.monotonic() < deadline:
                states = observe()
                if leader in states and all(
                    status[:2] == ("LEADER" if i == leader else "FOLLOWER", leader)
                    for i, status in states.items()
                ):
                    return states
                time.sleep(0.04)
            raise TimeoutError(f"No convergence on P{leader}: {states}")

        def terminate(i):
            processes[i].terminate()
            processes[i].join(3)
            assert processes[i].exitcode is not None
            output(f"Terminated P{i}, PID={pids[i]}, exit={processes[i].exitcode}")

        wait_for(5)
        terminate(5)
        states = wait_for(4)
        events = sorted(event for status in states.values() for event in status[3])
        for _, line in events:
            output(line)
        output("Views: " + ", ".join(f"P{i}={s[0]}(P{s[1]})" for i, s in states.items()))

        output("6. Follower crash while P4 remains healthy")
        terminate(1)
        before = observe()
        time.sleep(0.75)
        after = wait_for(4)
        for i in after:
            assert after[i][2].get("ELECTION", 0) == before[i][2].get("ELECTION", 0)
        output("P2, P3 and P4 still agree on P4; no new ELECTION during observation.")

        output("7. Last survivor after P3 and P4 terminate")
        terminate(3)
        terminate(4)
        remaining = wait_for(2)
        assert set(remaining) == {2}
        for _, line in remaining[2][3][len(after[2][3]):]:
            output(line)
        output("Views: P2=LEADER(P2)")
        return pids, states, remaining


if __name__ == "__main__":
    process_demo()
