"""--watch: a new server at the next tool call after a file changed."""

import os
import signal
import time

import pytest

from conftest import alive, text_of, wait_until


@pytest.fixture
def conf(tmp_path):
    path = tmp_path / "project.conf"
    path.write_text("one")
    return path


def rewrite(path, text):
    """Replace the file as git does: a new inode, whatever the clock says."""
    new = path.with_name(path.name + ".new")
    new.write_text(text)
    os.replace(new, path)


def session(env, *opts, **kw):
    """A legacy session answered from the cache; no server runs yet."""
    if not env.starts():
        w = env.wrapper()
        w.legacy_connect()
        w.close()
    w = env.wrapper(*opts, **kw)
    w.legacy_connect()
    return w


def pid_of(w, **kw):
    return int(text_of(w.call("pid", **kw)))


def in_flight(w, env, seconds, tool="sleep"):
    """A call that has reached the server and takes its time; returns its id."""
    id_ = w.request_async("tools/call", {"name": tool, "arguments": {"seconds": seconds}})
    assert wait_until(lambda: any(isinstance(m, dict) and m.get("id") == id_ for m in env.received()), 5)
    return id_


def reached(env, id_):
    return [e["pid"] for e in env.events("recv") if isinstance(e["msg"], dict) and e["msg"].get("id") == id_]


def test_changed_file_restarts_the_server_at_the_next_call(env, conf):
    w = session(env, "--watch", str(conf))
    first = pid_of(w)
    assert pid_of(w) == first, "an unchanged file changes nothing"
    rewrite(conf, "two, longer")
    second = pid_of(w)
    assert second != first and not alive(first)
    assert pid_of(w) == second, "one change, one restart"
    # The normal stop sequence, and the handshake replayed to the new server.
    assert env.signals(first) == []
    assert [e["why"] for e in env.events("exit") if e["pid"] == first] == ["eof"]
    assert [m.get("method") for m in env.received(second)][:2] == ["initialize", "notifications/initialized"]
    # The client saw its answers and nothing else.
    assert w.drain() == []
    assert "stop reason=watch" in env.debug()
    w.close()


def test_modern_session_restarts_too(env, conf):
    env.vars["FAKE_ERA"] = "dual"
    w = env.wrapper("--watch", str(conf))
    w.modern_connect()
    first = pid_of(w, modern=True)
    rewrite(conf, "two, longer")
    second = pid_of(w, modern=True)
    assert second != first
    assert "initialize" not in [m.get("method") for m in env.received(second)]
    w.close()


def test_edit_in_place_is_a_change(env, conf):
    w = session(env, "--watch", str(conf))
    first = pid_of(w)
    inode = conf.stat().st_ino
    os.utime(conf, ns=(1, 1))  # same inode and size, other mtime
    second = pid_of(w)
    assert second != first
    with conf.open("a") as f:  # same inode and mtime, other size
        f.write("more")
    os.utime(conf, ns=(1, 1))
    assert conf.stat().st_ino == inode
    assert pid_of(w) != second
    w.close()


def test_appearing_and_vanishing_are_changes(env, conf):
    conf.unlink()
    w = session(env, "--watch", str(conf))
    a = pid_of(w)
    assert pid_of(w) == a, "a missing file is a valid state"
    conf.write_text("now here")
    b = pid_of(w)
    assert b != a
    conf.unlink()
    c = pid_of(w)
    assert c != b
    assert pid_of(w) == c
    w.close()


def test_retargeted_symlink_is_a_change(env, conf, tmp_path):
    """Two hard links to one inode differ in nothing but the real path."""
    other = tmp_path / "other.conf"
    os.link(conf, other)
    link = tmp_path / "current"
    link.symlink_to(conf)
    w = session(env, "--watch", str(link))
    first = pid_of(w)
    link.unlink()
    link.symlink_to(other)
    assert pid_of(w) != first
    w.close()


def test_relative_path_and_several_files(env, tmp_path):
    project = tmp_path / "project"
    project.mkdir()
    (project / "a").write_text("a")
    absolute = tmp_path / "b"
    w = session(env, "--watch", "a", "--watch", str(absolute), cwd=project)
    first = pid_of(w)
    rewrite(project / "a", "a, longer")
    second = pid_of(w)
    assert second != first
    absolute.write_text("b")
    assert pid_of(w) != second
    w.close()


def test_only_a_tool_call_restarts(env, conf):
    w = session(env, "--watch", str(conf))
    first = pid_of(w)
    rewrite(conf, "two, longer")
    w.request("ping")
    w.request("tools/list")
    w.request("completion/complete", {})  # relayed, but no tool call
    w.notify("notifications/roots/list_changed")
    time.sleep(0.5)
    assert alive(first) and len(env.starts()) == 2
    assert "watch-changed" not in env.debug()
    w.close()


def test_change_while_no_server_runs_costs_no_restart(env, conf):
    w = session(env, "--watch", str(conf))
    rewrite(conf, "two, longer")
    first = pid_of(w)
    assert pid_of(w) == first
    assert len(env.starts()) == 2
    w.close()


def test_change_during_the_start_is_noticed_after_the_first_answer(env, conf):
    """The server may have read the old file. The queued call is still
    answered by it: a file that never rests must not starve the call."""
    env.vars["FAKE_START_DELAY"] = "0.6"
    w = session(env, "--watch", str(conf))
    id_ = w.request_async("tools/call", {"name": "pid", "arguments": {}})
    assert wait_until(lambda: len(env.starts()) == 2, 5)
    rewrite(conf, "two, longer")
    first = int(text_of(w.wait_response(id_)))
    assert first == env.starts()[1]
    assert pid_of(w) != first
    w.close()


def test_calls_in_flight_finish_before_the_restart(env, conf):
    w = session(env, "--watch", str(conf))
    first = pid_of(w)
    slow = in_flight(w, env, 1.0)
    rewrite(conf, "two, longer")
    calls = [w.request_async("tools/call", {"name": "pid", "arguments": {}}) for _ in range(3)]
    assert "result" in w.request("tools/list", timeout=0.6), "discovery is still answered at once"
    assert text_of(w.wait_response(slow)) == "slept"
    pids = {int(text_of(w.wait_response(c))) for c in calls}
    assert len(pids) == 1 and first not in pids
    assert len(env.starts()) == 3
    assert env.signals(first) == []
    w.close()


def test_client_answers_reach_the_server_while_calls_are_held(env, conf):
    """The call in flight needs the client's answer to finish."""
    w = session(env, "--watch", str(conf))
    first = pid_of(w)
    asking = w.request_async("tools/call", {"name": "ask_roots", "arguments": {}})
    ask = w.wait_for(lambda m: m.get("method") == "roots/list")
    rewrite(conf, "two, longer")
    held = w.request_async("tools/call", {"name": "pid", "arguments": {}})
    time.sleep(0.3)
    assert alive(first)
    w.send({"jsonrpc": "2.0", "id": ask["id"], "result": {"roots": []}})
    assert '"roots": []' in text_of(w.wait_response(asking))
    assert int(text_of(w.wait_response(held))) != first
    w.close()


def test_cancelling_the_call_in_flight_ends_the_wait(env, conf):
    w = session(env, "--watch", str(conf))
    first = pid_of(w)
    slow = in_flight(w, env, 30)
    rewrite(conf, "two, longer")
    held = w.request_async("tools/call", {"name": "pid", "arguments": {}})
    w.notify("notifications/cancelled", {"requestId": slow})
    assert int(text_of(w.wait_response(held, timeout=8))) != first
    w.close()


def test_request_that_does_not_finish_cannot_block_the_session(env, conf):
    w = session(env, "--watch", str(conf), constants={"WATCH_WAIT": 0.5})
    first = pid_of(w)
    slow = in_flight(w, env, 3.0)
    rewrite(conf, "two, longer")
    calls = [w.request_async("tools/call", {"name": "pid", "arguments": {}}) for _ in range(3)]
    t = time.time()
    assert [int(text_of(w.wait_response(c))) for c in calls] == [first] * 3  # the old server after all
    assert time.time() - t >= 0.3
    sent = [m["id"] for m in env.received(first) if m.get("id") in calls]
    assert sent == calls, "held calls keep their order"
    assert "restart-postponed why=in-flight" in env.debug()
    # The wait is not repeated at every later call.
    t = time.time()
    assert pid_of(w) == first
    assert time.time() - t < 0.4
    assert text_of(w.wait_response(slow)) == "slept"
    second = pid_of(w)
    assert second != first, "the restart comes once nothing is in flight"
    # The new server gets the benefit of the doubt again.
    slow = in_flight(w, env, 0.2)
    rewrite(conf, "three, longer still")
    assert pid_of(w) != second
    assert text_of(w.wait_response(slow)) == "slept"
    w.close()


def test_server_crash_while_calls_are_held(env, conf):
    w = session(env, "--watch", str(conf))
    first = pid_of(w)
    slow = in_flight(w, env, 30)
    rewrite(conf, "two, longer")
    held = w.request_async("tools/call", {"name": "pid", "arguments": {}})
    time.sleep(0.2)
    os.kill(first, signal.SIGKILL)
    assert w.wait_response(slow)["error"]["code"] == -32603
    second = int(text_of(w.wait_response(held)))
    assert second != first and pid_of(w) == second
    w.close()


def test_client_eof_while_calls_are_held(env, conf):
    w = session(env, "--watch", str(conf))
    first = pid_of(w)
    in_flight(w, env, 30)
    rewrite(conf, "two, longer")
    w.request_async("tools/call", {"name": "pid", "arguments": {}})
    time.sleep(0.2)
    assert w.close() == 0
    assert wait_until(lambda: not alive(first), 3)
    assert len(env.starts()) == 2, "no new server for a client that left"


def test_pinned_server_restarts_only_at_a_reset_tool(env, conf):
    w = session(env, "--watch", str(conf), "--pin", "counter,pid", "--reset", "pid")
    assert text_of(w.call("counter")) == "1"
    first = env.starts()[-1]
    rewrite(conf, "two, longer")
    assert text_of(w.call("counter")) == "2"  # state kept
    w.call("echo")
    assert text_of(w.call("counter")) == "3"
    assert env.debug().count("restart-postponed why=pinned") == 1, "once per change, not per call"
    second = pid_of(w)
    assert second != first
    assert text_of(w.call("counter")) == "1"
    rewrite(conf, "three, longer still")
    w.call("echo")
    assert text_of(w.call("counter")) == "2", "the new server is pinned again"
    assert env.debug().count("restart-postponed why=pinned") == 2
    w.close()


def test_pin_without_reset_never_restarts(env, conf):
    w = session(env, "--watch", str(conf), "--pin", "counter")
    first = pid_of(w)
    rewrite(conf, "two, longer")
    second = pid_of(w)
    assert second != first, "not pinned yet"
    w.call("counter")
    rewrite(conf, "three, longer still")
    assert pid_of(w) == second
    assert text_of(w.call("counter")) == "2"
    w.close()


def test_reset_tool_without_a_change_keeps_the_server(env, conf):
    w = session(env, "--watch", str(conf), "--pin", "counter", "--reset", "pid")
    w.call("counter")
    first = env.starts()[-1]
    assert pid_of(w) == first
    assert text_of(w.call("counter")) == "2"
    w.close()


def test_cancelled_reset_call_does_not_cost_the_state(env, conf):
    w = session(env, "--watch", str(conf), "--pin", "counter", "--reset", "pid")
    w.call("counter")
    first = env.starts()[-1]
    slow = in_flight(w, env, 0.8)
    rewrite(conf, "two, longer")
    reset = w.request_async("tools/call", {"name": "pid", "arguments": {}})
    after = w.request_async("tools/call", {"name": "counter", "arguments": {}})
    w.notify("notifications/cancelled", {"requestId": reset})
    w.wait_response(slow)
    assert text_of(w.wait_response(after)) == "2"
    assert reached(env, reset) == []
    assert "restart-postponed why=cancelled" in env.debug()
    assert pid_of(w) != first, "the next reset call restarts"
    w.close()


def test_reset_call_behind_a_cancelled_one_restarts(env, conf):
    w = session(env, "--watch", str(conf), "--pin", "counter", "--reset", "pid")
    w.call("counter")
    first = env.starts()[-1]
    slow = in_flight(w, env, 0.8)
    rewrite(conf, "two, longer")
    calls = [w.request_async("tools/call", {"name": "pid", "arguments": {}}) for _ in range(2)]
    w.notify("notifications/cancelled", {"requestId": calls[0]})
    w.wait_response(slow)
    assert int(text_of(w.wait_response(calls[1]))) != first
    w.close()


def test_held_calls_do_not_go_to_a_server_that_hung_up(env, conf):
    """The old server closes its stdout while calls wait, and takes a while
    to die. Released to it, the held call would never be answered."""
    env.vars["FAKE_IGNORE_EOF"] = "1"
    w = session(env, "--watch", str(conf), "--pin", "counter", "--reset", "pid", "--stop-grace", "0.5s")
    w.call("counter")
    dying = in_flight(w, env, 0.6, tool="hang_up")
    rewrite(conf, "two, longer")
    reset = w.request_async("tools/call", {"name": "pid", "arguments": {}})
    held = w.request_async("tools/call", {"name": "counter", "arguments": {}})
    w.notify("notifications/cancelled", {"requestId": reset})
    assert w.wait_response(dying)["error"]["code"] == -32603
    assert text_of(w.wait_response(held, timeout=5)) == "1"
    w.close()


def batch(w, *names):
    ids = []
    for _ in names:
        w.next_id += 1
        ids.append(w.next_id)
    w.send([{"jsonrpc": "2.0", "id": i, "method": "tools/call", "params": {"name": n, "arguments": {}}}
            for i, n in zip(ids, names)])
    return [text_of(w.wait_response(i)) for i in ids]


def test_batches(env, conf):
    """A batch restarts a pinned server only if every call in it resets."""
    w = session(env, "--watch", str(conf), "--pin", "counter", "--reset", "pid")
    first = pid_of(w)
    rewrite(conf, "two, longer")
    second, count = batch(w, "pid", "counter")  # not pinned
    assert int(second) != first and count == "1"
    rewrite(conf, "three, longer still")
    assert batch(w, "counter", "pid") == ["2", second]
    third = batch(w, "pid", "pid")
    assert third[0] == third[1] != second
    w.close()


def test_watched_files_are_not_part_of_the_cache_identity(env, conf):
    w = session(env)  # builds the cache without --watch
    w.close()
    starts = len(env.starts())
    w = env.wrapper("--watch", str(conf), "--reset", "pid")
    w.legacy_connect()
    w.close()
    rewrite(conf, "two, longer")
    w = env.wrapper("--watch", str(conf))
    w.legacy_connect()
    w.close()
    assert len(env.starts()) == starts
    assert len(list(env.cache.glob("*.json"))) == 1


def test_idle_stop_still_works_with_watch(env, conf):
    w = session(env, "--idle", "0.5s", "--watch", str(conf))
    first = pid_of(w)
    rewrite(conf, "two, longer")
    second = pid_of(w)
    assert second != first
    assert wait_until(lambda: not alive(second), 5)
    assert "stop reason=idle" in env.debug()
    w.close()
