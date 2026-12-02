# -*- coding: utf-8 -*-
r"""Serve a local named-pipe RPC over ZMQ, for callers on another machine.

Topology this exists for
------------------------
A QMT terminal that cannot import ``socket`` (broker sandbox, EDR kills the
process on ``connect()``) only ever *serves* a named pipe. A pipe is a local
kernel object, so the wire stops at the machine boundary: a caller on another
box has nothing to connect to. This process sits in that gap, on the QMT
machine::

    remote client --zmq TCP--> this bridge --named pipe--> QMT strategy

Nothing on the QMT side changes, and the remote side changes nothing either --
it is the *same* SDK, with ``transport="zmq"`` pointing at this bridge instead
of at a QMT process that binds directly.

Why a bridge and not an HTTP API
--------------------------------
The RPC envelope (``schema_version``/``request_id``/``account_id``/``method``/
``params``/``timeout_seconds``), the response envelope (``ok``/``data``/
``error``/``server_error``/``handled_at``), the timeout-refusal semantics
(``RequestExpired``, #303), the at-most-once order dedup by ``request_id``
(#245) and the typed-payload fast path all already live in the transport layer.
A new wire protocol in front of them would have to re-derive or silently drop
each of those; this bridge is byte-transparent, so every one of them keeps
working unchanged. It moves JSON, it does not interpret it.

Reuse, not reimplementation
---------------------------
Every leg is an existing component: ``NamedPipeTransport`` as the client here,
``ZmqTransport`` as the ROUTER server, ``PipeQuotePushChannel`` /
``ZmqQuotePushChannel`` for the event push (#408). The only logic this file
adds is the two decisions below.

Deliberate choices
------------------
* **The bridge's pipe timeout is the caller's timeout plus a grace.**
  ``ZmqTransport``'s client polls until *its* ``timeout_seconds`` and raises
  ``TransportTimeout`` on its own. If the bridge timed out first it would have
  to answer with an ``ok: false`` envelope, the client would raise
  ``RpcServerRepliedError`` instead of a timeout, and the #303 follow-up
  (``get_request_outcome``: did that order actually go out?) would never run.
  So the caller always expires first and keeps that machinery.
* **One pipe connection, owned by the ROUTER thread.** ``ZmqTransport``
  invokes the handler inline on its receive thread ("Handlers run one at a
  time on this thread"), and a named-pipe client handle is thread-local
  (``pipe_transport._client_local``). Serving inline therefore means exactly
  one pipe connection for the process lifetime -- the ``PIPE_UNLIMITED_INSTANCES``
  exhaustion of #431 cannot happen here, and no worker pool is needed. It also
  matches QMT, which drains requests serially on the strategy thread anyway.
* **No authentication of its own.** The ZMQ transport has none (no CURVE, no
  PLAIN, no method allowlist) and adding a half-measure here would be worse
  than saying so: anyone who can reach the port can call anything the strategy
  exposes, including orders. Bind the LAN interface and firewall it to the
  callers that need it; use ``--bind tcp://127.0.0.1:PORT`` plus an SSH/tunnel
  hop if the network is not trusted.

Usage
-----
::

    python tools/pipe_zmq_bridge.py --account-id 8888
    python tools/pipe_zmq_bridge.py --account-id 8888 --bind tcp://10.0.0.5:15563
    python tools/pipe_zmq_bridge.py --account-id 8888 --bind tcp://10.0.0.5:15563 \
        --no-events

Remote client config (``bigqmt_signal_trader_client_config.py``)::

    BIGQMT_REDIS_CONFIG = {
        "transport": "zmq",
        "zmq": {
            "connect_address": "tcp://10.0.0.5:15563",
            # Derived from zmq["host"] (default 127.0.0.1), NOT from
            # connect_address -- set it explicitly or callbacks never arrive.
            "quote_push_connect_address": "tcp://10.0.0.5:15564",
        },
    }

Verify the pipe side *before* adding this: ``tools/verify_pipe_events.py``.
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

from bigqmt_signal_trader.quote_push_channel import ZmqQuotePushChannel  # noqa: E402
from bigqmt_signal_trader.redis_rpc import TYPED_PAYLOAD_FLAG  # noqa: E402
from bigqmt_signal_trader.transports.base import (  # noqa: E402
    TransportError,
    TransportTimeout,
)
from bigqmt_signal_trader.transports.factory import build_transport  # noqa: E402
from bigqmt_signal_trader.transports.pipe_push_channel import (  # noqa: E402
    PipeQuotePushChannel,
    pipe_events_path,
)
from bigqmt_signal_trader.transports.pipe_transport import pipe_path  # noqa: E402
from bigqmt_signal_trader.transports.zmq_transport import (  # noqa: E402
    _default_zmq_port,
)


GRACE_SECONDS = 5.0
LOOPBACK_HOSTS = ("127.0.0.1", "localhost", "::1")


def parse_endpoint(address):
    """``tcp://host:port`` -> ``(host, port)``. Raises ValueError otherwise."""
    text = str(address or "").strip()
    if not text.startswith("tcp://"):
        raise ValueError("only tcp:// endpoints are supported, got %r" % (address,))
    host, _, port_text = text[len("tcp://"):].rpartition(":")
    if not host or not port_text.isdigit():
        raise ValueError("expected tcp://host:port, got %r" % (address,))
    return host, int(port_text)


def derive_push_bind(bind_address):
    """The PUB endpoint the SDK's clients expect: same host, RPC port + 1.

    ``xtquant_compat._quote_push_zmq_address`` derives the subscribe address as
    ``zmq['host']`` + RPC port + 1, so the bridge must publish there or the
    remote clients subscribe to nothing (silently -- ZMQ SUB to a dead endpoint
    is not an error).
    """
    host, port = parse_endpoint(bind_address)
    return "tcp://%s:%d" % (host, port + 1)


def is_loopback(address):
    try:
        host, _port = parse_endpoint(address)
    except ValueError:
        return False
    return host in LOOPBACK_HOSTS


class Bridge(object):
    """pipe client on the inside, ZMQ ROUTER (+ PUB) on the outside."""

    def __init__(
        self,
        account_id,
        pipe_name="bigqmt_rpc",
        bind="",
        push_bind=None,
        events=True,
        default_timeout=30.0,
        grace_seconds=GRACE_SECONDS,
        pipe_connect_timeout=5.0,
        verbose=False,
        print_prefix="[bridge]",
    ):
        if not str(account_id or "").strip():
            raise ValueError("account_id is required (it is the pipe name suffix)")
        self.account_id = str(account_id)
        self.pipe_name = str(pipe_name or "bigqmt_rpc")
        # Default port is the account-derived one the SDK's clients compute
        # themselves (_default_zmq_port), so an explicit connect_address is a
        # choice rather than a necessity -- and the push port (+1) matches too.
        self.bind = str(bind) if bind else (
            "tcp://127.0.0.1:%d" % _default_zmq_port(self.account_id))
        self.events = bool(events)
        self.push_bind = str(push_bind) if push_bind else (
            derive_push_bind(self.bind) if self.events else "")
        self.default_timeout = float(default_timeout)
        self.grace_seconds = float(grace_seconds)
        self.pipe_connect_timeout = float(pipe_connect_timeout)
        self.verbose = bool(verbose)
        self.print_prefix = print_prefix

        self.pipe = None
        self.front = None
        self._push_in = None
        self._push_out = None

        self._lock = threading.Lock()
        self.requests = 0
        self.failures = 0
        self.timeouts = 0
        self.events_published = 0
        self.last_error = ""
        self.start_pipe_path = pipe_path(self.pipe_name, self.account_id)
        self.started_at = time.time()

    # -- lifecycle ---------------------------------------------------------
    def start(self):
        self.pipe = build_transport(
            "pipe",
            {"pipe": {"pipe_name": self.pipe_name,
                      "connect_timeout_seconds": self.pipe_connect_timeout}},
            account_id=self.account_id,
            print_prefix=self.print_prefix,
        )
        if self.events:
            self._start_events()
        self.front = build_transport(
            "zmq", {"zmq": {"bind_address": self.bind}},
            account_id=self.account_id,
            print_prefix=self.print_prefix,
        )
        self.front.start_receiving(self.handle, background_threads=True)
        return self

    def _start_events(self):
        self._push_out = ZmqQuotePushChannel(
            bind_address=self.push_bind, print_prefix=self.print_prefix)
        self._push_out.start_publisher()
        self._push_in = PipeQuotePushChannel(
            connect_address=pipe_events_path(self.pipe_name, self.account_id),
            print_prefix=self.print_prefix,
        )
        # No topic filter: the bridge must be transparent, and the remote
        # subscriber applies the same prefix filter it would have applied to
        # the pipe directly.
        self._push_in.start_subscriber([], self._republish)

    def stop(self):
        for closer in (lambda: self.front and self.front.stop(),
                       lambda: self._push_in and self._push_in.stop(),
                       lambda: self._push_out and self._push_out.stop(),
                       lambda: self.pipe and self.pipe.stop()):
            try:
                closer()
            except Exception as exc:  # noqa: BLE001 - shutdown must finish
                print("%s shutdown step failed: %s: %s"
                      % (self.print_prefix, exc.__class__.__name__, exc))
        self.front = self.pipe = self._push_in = self._push_out = None

    # -- request path ------------------------------------------------------
    def handle(self, request):
        """Called on the ZMQ ROUTER thread. Returns the response envelope."""
        request = dict(request or {})
        # The transport's own bookkeeping, not part of the wire contract:
        # forwarding it would put "__bigqmt_typed__" into the pipe request.
        request.pop(TYPED_PAYLOAD_FLAG, None)
        timeout = self._caller_timeout(request)
        started = time.perf_counter()
        outcome = "replied"
        try:
            # Caller's timeout + grace: the caller must expire first, or the
            # #303 follow-up (get_request_outcome) never runs. See module doc.
            response = self.pipe.send_request(request, timeout + self.grace_seconds)
        except TransportTimeout as exc:
            outcome = "timeout"
            response = self._error_envelope(request, "TransportTimeout", exc)
        except TransportError as exc:
            outcome = "transport-error"
            response = self._error_envelope(request, "TransportError", exc)
        except Exception as exc:  # noqa: BLE001 - never lose the answer
            outcome = "bridge-error"
            response = self._error_envelope(request, exc.__class__.__name__, exc)
        else:
            if not isinstance(response, dict):
                outcome = "non-object-response"
                response = self._error_envelope(
                    request, "NonObjectResponse",
                    ValueError("pipe returned %s" % type(response).__name__))
            elif not response.get("ok"):
                outcome = "ok-false"
        elapsed_ms = (time.perf_counter() - started) * 1000.0
        self._note(request, outcome, elapsed_ms, response)
        return response

    def _caller_timeout(self, request):
        try:
            value = float(request.get("timeout_seconds") or 0)
        except (TypeError, ValueError):
            value = 0.0
        return value if value > 0 else self.default_timeout

    def _error_envelope(self, request, kind, exc):
        """Same shape as ``RpcTransport.deliver``'s handler-exception envelope."""
        return {
            "schema_version": 1,
            "request_id": str(request.get("request_id") or ""),
            "account_id": str(request.get("account_id") or self.account_id or ""),
            "method": str(request.get("method") or ""),
            "ok": False,
            "data": None,
            "error": "%s: %s" % (kind, exc),
            # Extra keys are ignored by the SDK and name the failing layer in
            # logs, which is the whole difference between "bridge is down" and
            # "the strategy said no".
            "bridge_error": kind,
            "handled_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        }

    def _note(self, request, outcome, elapsed_ms, response):
        with self._lock:
            self.requests += 1
            if outcome in ("timeout", "transport-error", "bridge-error",
                           "non-object-response"):
                self.failures += 1
                self.last_error = "%s: %s" % (outcome, (response or {}).get("error", ""))
            if outcome == "timeout":
                self.timeouts += 1
        if self.verbose:
            print("%s %-28s %-18s %7.1fms ok=%s"
                  % (self.print_prefix, request.get("method"), outcome, elapsed_ms,
                     (response or {}).get("ok")))
            sys.stdout.flush()

    # -- event path --------------------------------------------------------
    def _republish(self, topic, data):
        publisher = self._push_out
        if publisher is None:
            return
        publisher.publish(topic, data)
        with self._lock:
            self.events_published += 1
        if self.verbose:
            print("%s event topic=%s" % (self.print_prefix, topic))

    # -- diagnostics -------------------------------------------------------
    def snapshot(self):
        with self._lock:
            return {
                "account_id": self.account_id,
                "rpc_pipe": self.start_pipe_path,
                "events_pipe": (pipe_events_path(self.pipe_name, self.account_id)
                                if self.events else ""),
                "bind": self.bind,
                "push_bind": self.push_bind if self.events else "",
                "requests": self.requests,
                "failures": self.failures,
                "timeouts": self.timeouts,
                "events_published": self.events_published,
                "last_error": self.last_error,
                "uptime_seconds": round(time.time() - self.started_at, 1),
            }


def _stats_loop(bridge, interval):
    while True:
        time.sleep(interval)
        snap = bridge.snapshot()
        print("%s stats requests=%s failures=%s timeouts=%s events=%s uptime=%ss"
              % (bridge.print_prefix, snap["requests"], snap["failures"],
                 snap["timeouts"], snap["events_published"], snap["uptime_seconds"]))
        sys.stdout.flush()


def main(argv=None):
    ap = argparse.ArgumentParser(
        description="Serve a local named-pipe Big QMT RPC over ZMQ (remote callers)",
        epilog="The remote client uses transport='zmq' with "
               "zmq.connect_address here and zmq.quote_push_connect_address on "
               "the RPC port + 1. Verify the pipe side first with "
               "tools/verify_pipe_events.py.")
    ap.add_argument("--account-id", required=True,
                    help="must match the QMT strategy's account_id (pipe name suffix)")
    ap.add_argument("--pipe-name", default="bigqmt_rpc",
                    help="the strategy's rpc.pipe.pipe_name (default bigqmt_rpc)")
    ap.add_argument("--bind", default="",
                    help="ZMQ ROUTER endpoint to bind (default "
                         "tcp://127.0.0.1:<15560 + account digits %% 100>, the port "
                         "the SDK's clients derive themselves); pass the LAN "
                         "interface, e.g. tcp://10.0.0.5:15563, to accept other "
                         "machines")
    ap.add_argument("--push-bind", default="",
                    help="ZMQ PUB endpoint for events (default: --bind port + 1, "
                         "which is what the SDK's client derives)")
    ap.add_argument("--no-events", action="store_true",
                    help="do not relay the events pipe (no callbacks remotely)")
    ap.add_argument("--timeout", type=float, default=30.0,
                    help="fallback seconds for requests that carry no "
                         "timeout_seconds (old clients); default 30")
    ap.add_argument("--grace", type=float, default=GRACE_SECONDS,
                    help="seconds the bridge waits past the caller's timeout "
                         "before giving up on the pipe (default %g)" % GRACE_SECONDS)
    ap.add_argument("--connect-timeout", type=float, default=5.0,
                    help="seconds to keep retrying while the pipe is absent "
                         "(QMT not up yet); default 5")
    ap.add_argument("--stats-interval", type=float, default=0.0,
                    help="seconds between stats lines (0 = only on exit)")
    ap.add_argument("--verbose", action="store_true",
                    help="log every request and event")
    args = ap.parse_args(argv)

    if os.name != "nt":
        print("%s named pipes are Windows-only: this bridge must run on the "
              "QMT machine" % "[bridge]")
        return 2

    try:
        bridge = Bridge(
            account_id=args.account_id,
            pipe_name=args.pipe_name,
            bind=args.bind,
            push_bind=args.push_bind or None,
            events=not args.no_events,
            default_timeout=args.timeout,
            grace_seconds=args.grace,
            pipe_connect_timeout=args.connect_timeout,
            verbose=args.verbose,
        )
    except ValueError as exc:
        print("[bridge] %s" % exc)
        return 2

    print("[bridge] account    = %s" % bridge.account_id)
    print("[bridge] rpc pipe   = %s" % bridge.start_pipe_path)
    if bridge.events:
        print("[bridge] events pipe= %s"
              % pipe_events_path(bridge.pipe_name, bridge.account_id))
    print("[bridge] listen     = %s" % bridge.bind)
    print("[bridge] events pub = %s"
          % (bridge.push_bind if bridge.events else "(disabled)"))
    if not is_loopback(bridge.bind):
        print("[bridge] WARNING: bound to a non-loopback interface with no "
              "authentication.")
        print("[bridge]          Anyone who can reach this port can call every "
              "method the strategy exposes,")
        print("[bridge]          including orders. Restrict it with a firewall "
              "rule to the callers that need it.")
    print("[bridge] starting (grace=%gs, fallback timeout=%gs)"
          % (bridge.grace_seconds, bridge.default_timeout))
    sys.stdout.flush()

    bridge.start()
    if args.stats_interval and args.stats_interval > 0:
        thread = threading.Thread(target=_stats_loop,
                                  args=(bridge, args.stats_interval),
                                  name="bridge-stats", daemon=True)
        thread.start()

    try:
        # The ROUTER thread does the work; the main thread just waits.
        while True:
            time.sleep(1.0)
    except KeyboardInterrupt:
        print("\n[bridge] stopping")
    finally:
        bridge.stop()
        snap = bridge.snapshot()
        print("[bridge] served %s request(s), %s failure(s), %s timeout(s), "
              "%s event(s) in %ss"
              % (snap["requests"], snap["failures"], snap["timeouts"],
                 snap["events_published"], snap["uptime_seconds"]))
    return 0


if __name__ == "__main__":
    sys.exit(main())
