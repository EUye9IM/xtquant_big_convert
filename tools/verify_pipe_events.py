# -*- coding: utf-8 -*-
"""Verify the named-pipe deployment: RPC reachable, events pipe alive, callbacks fire.

Run this **before** putting any relay in front of the bridge. Three things can
each independently produce "calls work, callbacks never arrive", and they look
identical from a caller:

  1. the QMT-side build still disables quote_push, so nobody creates
     ``\\\\.\\pipe\\<pipe_name>_events_<account_id>``  (see #408 / #379)
  2. the events pipe exists but the client subscribed to a different path
     (pipe_name or account_id mismatch)
  3. the pipe is fine, but no order/trade happened in the window we watched

The three probes below separate them. Nothing here is guessed from logs: the
events probe opens the publisher's pipe with the production client code
(``PipeQuotePushChannel._connect_client``), the RPC probe is a real ``ping``
round trip, and the callback probe drives the real ``BigQmtXtTrader`` event
loop with a real registration.

Windows only (named pipes), and the QMT strategy must be running.

Usage::

    python tools/verify_pipe_events.py --account-id 8888
    python tools/verify_pipe_events.py --account-id 8888 --pipe-name bigqmt_rpc
    python tools/verify_pipe_events.py --account-id 8888 --wait 120
    python tools/verify_pipe_events.py --account-id 8888 --subscribe 000001.SZ

Exit code 0 means all requested probes passed; 1 means at least one failed
(so it can gate a deployment script).
"""

from __future__ import print_function

import argparse
import os
import sys
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
for rel in (os.path.join(os.pardir, "src"), os.pardir):
    candidate = os.path.abspath(os.path.join(HERE, rel))
    if os.path.isdir(os.path.join(candidate, "bigqmt_signal_trader")):
        if candidate not in sys.path:
            sys.path.insert(0, candidate)
        break

from bigqmt_signal_trader.transports.pipe_transport import pipe_path  # noqa: E402
from bigqmt_signal_trader.transports.pipe_push_channel import (  # noqa: E402
    PipeQuotePushChannel,
    pipe_events_path,
)
from bigqmt_signal_trader.xtquant_compat import (  # noqa: E402
    BigQmtRpcClient,
    BigQmtXtData,
    BigQmtXtTrader,
)


PASS = "PASS"
FAIL = "FAIL"
SKIP = "SKIP"

_HINTS = {
    "events_pipe":
        "no publisher on that pipe. The QMT-side build must set "
        "BIGQMT_REDIS_CONFIG['quote_push'] = {'enabled': True} "
        "(tools/build_pipe_single_file_flat.py: pipe mode, #408) and the "
        "strategy must be restarted after the rebuild. Also check --pipe-name "
        "and --account-id match the strategy's config block.",
    "rpc":
        "the request/response pipe did not answer. Is the strategy running "
        "with transport=pipe? Does --account-id match? Is --pipe-name the same "
        "as BIGQMT_REDIS_CONFIG['pipe']['pipe_name'] on the QMT side?",
    "callbacks":
        "the events pipe answered, so the wire is fine -- nothing was seen in "
        "this window. Place or cancel one order while this script waits, or "
        "raise --wait. If orders DID happen and still nothing arrived, the "
        "server's exec-event sink is not publishing (check the strategy log "
        "for a 'quote_push' error line).",
    "whole_quote":
        "subscribe_whole_quote produced no frame in the window. The build "
        "publishes whole-quote frames on the same events pipe; a quiet "
        "instrument outside trading hours produces none.",
}


def _banner(title):
    print("")
    print("== %s %s" % (title, "=" * max(0, 66 - len(title))))


def _report(name, status, detail=""):
    print("  [%s] %-14s %s" % (status, name, detail))
    if status == FAIL and name in _HINTS:
        print("           hint: %s" % _HINTS[name])
    return status


def probe_events_pipe(pipe_name, account_id, seconds=2.0):
    """Open the publisher's events pipe once, with production client code.

    ``_connect_client`` loops on ERROR_FILE_NOT_FOUND forever by design (a
    late-starting publisher is normal), so we hand it a stop Event the timer
    clears -- that turns "retry forever" into "can I connect within N seconds",
    which is exactly the question. Returns (ok, path).
    """
    path = pipe_events_path(pipe_name, account_id)
    channel = PipeQuotePushChannel(connect_address=path)
    stopped = threading.Event()

    def _give_up():
        stopped.set()

    timer = threading.Timer(float(seconds), _give_up)
    timer.daemon = True
    timer.start()
    try:
        handle = channel._connect_client(stopped)
    finally:
        timer.cancel()
    if handle is None:
        return _report("events_pipe", FAIL, path), path
    try:
        channel._dll()[0].CloseHandle(handle)
    except Exception:
        pass
    return _report("events_pipe", PASS, path), path


def probe_rpc(account_id, pipe_name, timeout_seconds=10.0):
    client = BigQmtRpcClient(
        account_id=account_id,
        redis_config={"transport": "pipe", "pipe": {"pipe_name": pipe_name}},
        timeout_seconds=timeout_seconds,
    )
    started = time.time()
    try:
        _report("transport", PASS,
                "rpc transport=%s pipe=%s" % (client.transport_name,
                                              client._transport().path))
    except Exception as exc:  # noqa: BLE001 - report, do not crash
        return _report("rpc", FAIL, "%s: %s" % (exc.__class__.__name__, exc)), client
    try:
        pong = client.call("ping")
    except Exception as exc:  # noqa: BLE001
        return _report("rpc", FAIL, "%s: %s" % (exc.__class__.__name__, exc)), client
    elapsed_ms = (time.time() - started) * 1000.0
    return _report("rpc", PASS, "ping %.0fms -> %r" % (elapsed_ms, pong)), client


def probe_callbacks(account_id, pipe_name, wait_seconds):
    seen = []

    def callback(event):
        data = event
        topic = ""
        if isinstance(event, dict):
            topic = str(event.get("topic") or event.get("event") or "")
        seen.append((time.time(), topic, data))
        print("  ... callback #%d topic=%r keys=%s"
              % (len(seen), topic,
                 sorted(data.keys())[:6] if isinstance(data, dict) else type(data).__name__))

    trader = BigQmtXtTrader(
        account_id=account_id,
        redis_config={"transport": "pipe", "pipe": {"pipe_name": pipe_name}},
    )
    poll_interval = os.environ.get("BIGQMT_EXEC_POLL_SECONDS", "(unset)")
    print("  info: transport=%s exec_events_source=push-channel (pipe, #408) "
          "poll_interval_env=%s" % (trader.client.transport_name, poll_interval))
    trader.register_callback(callback)
    trader.start()
    print("  waiting up to %ss for one order/trade event (place or cancel an "
          "order now) ..." % wait_seconds)
    deadline = time.time() + float(wait_seconds)
    try:
        while time.time() < deadline and not seen:
            time.sleep(0.2)
    finally:
        try:
            trader.stop()
        except Exception:
            pass
    if seen:
        return _report("callbacks", PASS, "%d event(s) received" % len(seen))
    return _report("callbacks", FAIL, "0 events in %ss" % wait_seconds)


def probe_whole_quote(account_id, pipe_name, codes, wait_seconds):
    xtdata = BigQmtXtData(
        BigQmtRpcClient(
            account_id=account_id,
            redis_config={"transport": "pipe", "pipe": {"pipe_name": pipe_name}},
        )
    )
    seen = []

    def on_quote(data):
        seen.append(data)
        print("  ... quote frame #%d" % len(seen))

    seq = None
    try:
        seq = xtdata.subscribe_whole_quote(codes, on_quote)
    except Exception as exc:  # noqa: BLE001
        return _report("whole_quote", FAIL, "%s: %s"
                       % (exc.__class__.__name__, exc))
    print("  subscribed seq=%s codes=%s, waiting %ss ..."
          % (seq, codes, wait_seconds))
    deadline = time.time() + float(wait_seconds)
    try:
        while time.time() < deadline and not seen:
            time.sleep(0.2)
    finally:
        try:
            xtdata.unsubscribe_quote(seq)
        except Exception:
            pass
    if seen:
        note = "%d frame(s)" % len(seen)
        if len(seen) == 1:
            note += " -- frame 1 may be the get_full_tick primer; further " \
                    "frames are the push wire"
        return _report("whole_quote", PASS, note)
    return _report("whole_quote", FAIL, "0 frames in %ss" % wait_seconds)


def main(argv=None):
    ap = argparse.ArgumentParser(
        description="Verify a named-pipe Big QMT bridge: RPC, events pipe, callbacks")
    ap.add_argument("--account-id", required=True,
                    help="the strategy's BIGQMT_ACCOUNT_ID (the pipe name suffix)")
    ap.add_argument("--pipe-name", default="bigqmt_rpc",
                    help="BIGQMT_REDIS_CONFIG['pipe']['pipe_name'] (default bigqmt_rpc)")
    ap.add_argument("--probe-seconds", type=float, default=2.0,
                    help="how long to keep trying to open the events pipe")
    ap.add_argument("--wait", type=float, default=60.0,
                    help="seconds to wait for a callback / quote frame")
    ap.add_argument("--subscribe", default="",
                    help="comma separated codes for a whole-quote push probe")
    ap.add_argument("--skip-callbacks", action="store_true",
                    help="only probe the two pipes (no trader event loop)")
    args = ap.parse_args(argv)

    if os.name != "nt":
        print("named pipes are Windows-only; nothing to verify here")
        return 2

    print("account_id=%s pipe_name=%s" % (args.account_id, args.pipe_name))
    print("rpc    pipe: %s" % pipe_path(args.pipe_name, args.account_id))
    print("events pipe: %s" % pipe_events_path(args.pipe_name, args.account_id))

    results = []

    _banner("1/3 events pipe (does the publisher exist?)")
    status, _path = probe_events_pipe(args.pipe_name, args.account_id,
                                      args.probe_seconds)
    results.append(status)

    _banner("2/3 RPC round trip")
    status, _client = probe_rpc(args.account_id, args.pipe_name)
    results.append(status)

    if args.skip_callbacks:
        results.append(SKIP)
        _banner("3/3 callbacks (skipped)")
    else:
        _banner("3/3 exec callbacks")
        results.append(probe_callbacks(args.account_id, args.pipe_name, args.wait))

    if args.subscribe:
        _banner("4/4 whole-quote push")
        codes = [c.strip() for c in args.subscribe.split(",") if c.strip()]
        results.append(probe_whole_quote(args.account_id, args.pipe_name,
                                         codes, args.wait))

    _banner("summary")
    failed = [r for r in results if r == FAIL]
    print("  %d passed, %d failed, %d skipped"
          % (results.count(PASS), len(failed), results.count(SKIP)))
    if failed:
        print("  FAILED: run the probes top-down; the first FAIL names the layer "
              "to fix.")
        return 1
    print("  pipe deployment verified: RPC + events wire are both live.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
