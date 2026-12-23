"""Acceptance test of the benchmark of a failover (ADR 0075).

`python -m shootout failover` starts two `zoe serve` processes that name each
other, commits through the native client and the stock client of ZEO, ends the
leader, and promotes the standby with `zoe admin promote`.

- A small run of each end of a leader ends with no lost commit, and its
  result gives each time.
- A round in which an acknowledged commit is missing fails the command, and
  the command names the tid. The old leader then stops with a reason, which
  the result holds.

`just bench test` runs it.
"""

import json
import re
import socket
import time

import pytest

from shootout import __main__ as command
from shootout import failover
from shootout import pair as pairs

ROUNDS = 2
# The seconds that a round waits for a client. The stock client does not find
# out that the host of its server is gone, so a round of `gone` takes them.
WAIT = 12
# The line of the log of a leader that goes on without its standby.
ALONE = "the server acknowledges the commits alone"


def run(tmp_path, *args):
    """Run the command. Return its exit code, its result or None, and the
    work directory."""
    work, output = tmp_path / "work", tmp_path / "result.json"
    options = ["--workdir", str(work), "--output", str(output), *args]
    code = command.main(["failover", *options])
    result = json.loads(output.read_text()) if output.exists() else None
    return code, result, work


def wait_for(condition, what):
    deadline = time.monotonic() + pairs.TIMEOUT
    while not condition():
        assert time.monotonic() < deadline, f"{what} did not happen"
        time.sleep(0.05)


def test_a_small_run_loses_no_commit_and_gives_each_time(tmp_path, capsys):
    options = ["--rounds", str(ROUNDS), "--wait", str(WAIT)]
    code, result, work = run(tmp_path, *options)

    printed = capsys.readouterr()
    assert code == 0, printed.err
    assert [row["end"] for row in result["rows"]] == list(failover.ENDS)
    for row in result["rows"]:
        assert len(row["rounds"]) == ROUNDS
        for number, done in enumerate(row["rounds"], 1):
            # The first leader of a pair leads in the term 1.
            assert done["term"] == number + 1
            assert done["lost"] == []
            assert done["stopped"] is None
            assert done["acknowledged"] > 0
            assert done["promoted_seconds"] > 0
            assert done["returned_seconds"] > 0
            native, zeo = done["clients"]["native"], done["clients"]["zeo"]
            assert 0 < native["first_commit_seconds"] <= WAIT
            assert native["gap_seconds"] > 0
            if row["end"] != failover.GONE:
                assert 0 < zeo["first_commit_seconds"] <= WAIT
            times = [each["first_commit_seconds"] for each in (native, zeo)]
            first = min(each for each in times if each is not None)
            assert done["first_commit_seconds"] == first
        assert row["summary"]["promoted_seconds"]["missing"] == 0
    # A run without a loss removes its stores.
    assert list(work.iterdir()) == []


def test_a_lost_commit_fails_the_command_and_names_its_tid(
    tmp_path, capsys, monkeypatch
):
    """The leader goes on alone before its end, so its standby does not have
    its last commits."""
    pair = None
    start, kill = pairs.Pair.start, pairs.Node.kill

    def remember(new):
        nonlocal pair
        pair = new
        start(new)

    def kill_after_a_time_alone(node):
        if node is not pair.leader or not node.leads_in_sync():
            kill(node)
            return
        kill(pair.standby)
        wait_for(lambda: ALONE in node.log.read_text(), "the leader alone")
        # The clients commit without a standby.
        time.sleep(1)
        kill(node)
        pair.standby.start(node)
        wait_for(lambda: pair.standby.get("/healthz"), "the standby")

    monkeypatch.setattr(pairs.Pair, "start", remember)
    monkeypatch.setattr(pairs.Node, "kill", kill_after_a_time_alone)
    code, result, work = run(tmp_path, "--end", "kill", "--rounds", "3")

    assert code == 1
    # The round with the loss is the last one.
    [row] = result["rows"]
    [done] = row["rounds"]
    assert done["lost"]
    assert all(re.fullmatch("0x[0-9a-f]{16}", tid) for tid in done["lost"])
    assert done["stopped"]
    assert done["returned_seconds"] is None
    printed = capsys.readouterr()
    assert done["lost"][0] in printed.err
    # The stores and the logs stay.
    [kept] = work.iterdir()
    assert str(kept) in printed.err
    assert (kept / "kill" / "first.serve.log").is_file()


def test_the_spread_counts_the_rounds_without_a_number():
    assert failover.spread([3.0, None, 1.0]) == {
        "median": 2.0,
        "low": 1.0,
        "high": 3.0,
        "missing": 1,
    }
    nothing = {"median": None, "low": None, "high": None, "missing": 2}
    assert failover.spread([None, None]) == nothing


def test_only_a_commit_after_the_last_tid_of_the_old_leader_counts():
    client = failover.Client("zeo", None, bytes(8))
    tids = [bytes([0] * 7 + [n]) for n in range(5)]
    # The reply of the tid 2 came after the end of the old leader.
    for at, tid in zip((1.0, 2.0, 5.5, 8.0, 9.0), tids, strict=True):
        client.acknowledged.append(failover.Commit(at, tid, b""))
    found = client.first_after(1, ended=5.0, last=tids[2], deadline=8.0)
    assert found == {"first_commit_seconds": 3.0, "gap_seconds": 2.5}
    nothing = {"first_commit_seconds": None, "gap_seconds": None}
    # Each commit is one of the old leader, or comes after the deadline.
    assert client.first_after(1, ended=5.0, last=tids[4], deadline=9.0) == nothing
    assert client.first_after(1, ended=5.0, last=tids[2], deadline=7.0) == nothing


def test_a_refusal_gives_its_code():
    text = "error: the server refused the call with 409 leader_answers: the leader"
    assert pairs.refusal(text) == "leader_answers"
    assert pairs.refusal("the admin port 127.0.0.1:1: the connect failed") == ""


@pytest.mark.skipif(not pairs.CAN_VANISH, reason="Linux only: IP_MINTTL")
def test_a_silent_relay_closes_nothing_and_answers_nothing():
    with socket.create_server(("127.0.0.1", 0)) as server:
        relay = pairs.Relay(server.getsockname())
        try:
            with socket.create_connection(relay.address, timeout=5) as client:
                far, _ = server.accept()
                client.sendall(b"before")
                assert far.recv(16) == b"before"
                relay.silence()
                far.close()
                client.settimeout(0.5)
                with pytest.raises(TimeoutError):
                    client.recv(1)
                with pytest.raises(TimeoutError):
                    socket.create_connection(relay.address, timeout=0.5)
                relay.close()
                relay.open()
                socket.create_connection(relay.address, timeout=5).close()
        finally:
            relay.close()
