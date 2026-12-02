# coding: utf-8
"""The pipe -> ZMQ bridge must be transparent, not a second protocol.

Everything these tests assert is a property the *transport layer* already
guarantees locally, which the bridge must not lose by sitting in the middle:

  * ``timeout_seconds`` reaches the strategy unchanged, so #303's
    "refuse instead of running an expired order" still fires
  * the caller's timeout expires on the client side (``TransportTimeout``),
    not as an ``ok: false`` reply -- otherwise the SDK's
    ``get_request_outcome`` follow-up never runs
  * ``ok: false`` stays a normal reply (a business failure is not a transport
    failure)
  * eight concurrent callers still share ONE pipe connection (#431)
  * events published on the events pipe arrive at the remote subscriber
    unchanged

The QMT side is faked with the same ``NamedPipeTransport`` /
``PipeQuotePushChannel`` the strategy uses, so both ends of the wire are
production code. The bridge itself runs in-process: what breaks here is
decision logic, not process wiring, and an in-process bridge keeps a failing
assertion attached to a traceback instead of to a log file.
"""

import os
import socket
import sys
import threading
import time
import unittest
import warnings

warnings.simplefilter("ignore", ResourceWarning)

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
TOOLS = os.path.join(ROOT, "tools")
SRC = os.path.join(ROOT, "src")
for path in (TOOLS, SRC):
    if path not in sys.path:
        sys.path.insert(0, path)

try:
    import zmq  # noqa: F401
    _ZMQ_ERROR = None
except Exception as exc:  # noqa: BLE001
    _ZMQ_ERROR = str(exc)

from bigqmt_signal_trader.quote_push_channel import ZmqQuotePushChannel
from bigqmt_signal_trader.redis_rpc import TYPED_PAYLOAD_FLAG
from bigqmt_signal_trader.transports.base import TransportTimeout
from bigqmt_signal_trader.transports.pipe_push_channel import (
    PipeQuotePushChannel,
    pipe_events_path,
)
from bigqmt_signal_trader.transports.pipe_transport import NamedPipeTransport
from bigqmt_signal_trader.transports.zmq_transport import ZmqTransport
import pipe_zmq_bridge as bridge_module


ACCOUNT = "8888"
PIPE_NAME = "bigqmt_bridge_test"


def free_port_pair():
    """An (rpc, rpc+1) port pair that is free right now."""
    for _attempt in range(50):
        sock = socket.socket()
        try:
            sock.bind(("127.0.0.1", 0))
            base = sock.getsockname()[1]
        finally:
            sock.close()
        if base + 1 > 65535:
            continue
        probe = socket.socket()
        try:
            probe.bind(("127.0.0.1", base + 1))
            return base
        except OSError:
            continue
        finally:
            probe.close()
    raise AssertionError("no free port pair found")


class _FakeQmt(object):
    """The QMT side: one pipe server, one events publisher, production classes."""

    def __init__(self, handler=None, publish_events=False):
        self.seen = []
        self.handler = handler or self.default_handler
        self.server = NamedPipeTransport(
            account_id=ACCOUNT, pipe_name=PIPE_NAME)
        self.server.start_receiving(self._on_request)
        self.publisher = None
        if publish_events:
            self.publisher = PipeQuotePushChannel(
                bind_address=pipe_events_path(PIPE_NAME, ACCOUNT))
            self.publisher.start_publisher()

    def _on_request(self, request):
        self.seen.append(dict(request))
        return self.handler(request)

    @staticmethod
    def default_handler(request):
        return {
            "schema_version": 1,
            "request_id": request.get("request_id"),
            "account_id": request.get("account_id"),
            "method": request.get("method"),
            "ok": True,
            "data": {"echo": request.get("params"),
                     "timeout_seconds": request.get("timeout_seconds")},
            "handled_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        }

    def stop(self):
        for closer in (self.publisher.stop if self.publisher else None,
                       self.server.stop):
            if closer is None:
                continue
            try:
                closer()
            except Exception:
                pass
        self.publisher = None


class _Harness(unittest.TestCase):
    handler = None
    publish_events = False
    events = True

    @classmethod
    def setUpClass(cls):
        # A caller that gives up (the timeout tests) leaves the *fake* QMT
        # writing into a pipe the client already closed (err=232). That is the
        # production behaviour of an abandoned request, not a fault in what is
        # under test, so it must not print a traceback per run.
        cls._old_hook = threading.excepthook

        def hook(args):
            if getattr(args.thread, "name", "").startswith("bigqmt-pipe-conn"):
                return
            cls._old_hook(args)

        threading.excepthook = hook

    @classmethod
    def tearDownClass(cls):
        threading.excepthook = cls._old_hook

    def setUp(self):
        self.port = free_port_pair()
        self.bind = "tcp://127.0.0.1:%d" % self.port
        self.push_bind = "tcp://127.0.0.1:%d" % (self.port + 1)
        self.qmt = None
        self.bridge = None
        self.client = None
        self.subscriber = None

    def tearDown(self):
        for closer in (
            lambda: self.subscriber and self.subscriber.stop(),
            lambda: self.client and self.client.stop(),
            lambda: self.bridge and self.bridge.stop(),
            lambda: self.qmt and self.qmt.stop(),
        ):
            try:
                closer()
            except Exception:
                pass
        self.subscriber = self.client = self.bridge = self.qmt = None

    def start_qmt(self, **kwargs):
        kwargs.setdefault("handler", self.handler)
        kwargs.setdefault("publish_events", self.publish_events)
        self.qmt = _FakeQmt(**kwargs)
        time.sleep(0.2)          # let the accept thread create the instance
        return self.qmt

    def start_bridge(self, **kwargs):
        kwargs.setdefault("events", self.events)
        self.bridge = bridge_module.Bridge(
            account_id=ACCOUNT,
            pipe_name=PIPE_NAME,
            bind=self.bind,
            push_bind=self.push_bind,
            pipe_connect_timeout=2.0,
            **kwargs
        ).start()
        return self.bridge

    def start_client(self, timeout_seconds=10.0):
        self.client = ZmqTransport(
            connect_address=self.bind, account_id=ACCOUNT)
        return self.client

    def call(self, method, params=None, request_id="rid-1", timeout_seconds=5.0):
        request = {
            "schema_version": 1,
            "request_id": request_id,
            "account_id": ACCOUNT,
            "method": method,
            "params": params or {},
            "timeout_seconds": float(timeout_seconds),
        }
        return self.client.send_request(request, timeout_seconds + 5.0)


@unittest.skipUnless(os.name == "nt", "named pipes are Windows-only")
@unittest.skipUnless(_ZMQ_ERROR is None, "pyzmq not installed: %s" % (_ZMQ_ERROR,))
class BridgeRoundTripTest(_Harness):
    def setUp(self):
        _Harness.setUp(self)
        self.start_qmt()
        self.start_bridge()
        self.start_client()

    def test_a_call_round_trips_and_keeps_its_request_id(self):
        response = self.call("ping", {"a": 1}, request_id="abc123")
        self.assertTrue(response.get("ok"), response)
        self.assertEqual("abc123", response.get("request_id"))
        self.assertEqual({"a": 1}, response["data"]["echo"])

    def test_timeout_seconds_reaches_the_strategy_unchanged(self):
        self.call("ping", timeout_seconds=7.5)
        self.assertEqual(7.5, self.qmt.seen[-1]["timeout_seconds"])

    def test_the_bridge_waits_past_the_callers_timeout(self):
        """The caller must expire first, or #303's follow-up never runs."""
        seen_timeouts = []
        real_send = self.bridge.pipe.send_request

        def spy(request, timeout_seconds):
            seen_timeouts.append(timeout_seconds)
            return real_send(request, timeout_seconds)

        self.bridge.pipe.send_request = spy
        self.call("ping", timeout_seconds=3.0)

        self.assertEqual(1, len(seen_timeouts))
        self.assertAlmostEqual(3.0 + self.bridge.grace_seconds,
                               seen_timeouts[0], places=6)

    def test_the_transport_flag_is_not_forwarded_to_the_pipe(self):
        self.call("ping")
        self.assertNotIn(TYPED_PAYLOAD_FLAG, self.qmt.seen[-1])

    def test_a_business_failure_is_a_normal_reply(self):
        def handler(request):
            return {"schema_version": 1,
                    "request_id": request.get("request_id"),
                    "method": request.get("method"),
                    "ok": False, "data": None,
                    "error": "no such method"}
        self.qmt.handler = handler
        response = self.call("nope")
        self.assertFalse(response.get("ok"))
        self.assertIn("no such method", response.get("error", ""))
        self.assertNotIn("bridge_error", response)

    def test_concurrent_callers_share_one_pipe_connection(self):
        errors = []

        def one(index):
            try:
                response = self.call("ping", {"n": index},
                                     request_id="rid-%d" % index)
                if not response.get("ok"):
                    errors.append(response)
            except Exception as exc:  # noqa: BLE001
                errors.append(repr(exc))

        threads = [threading.Thread(target=one, args=(i,)) for i in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(30)

        self.assertEqual([], errors)
        self.assertEqual(8, len(self.qmt.seen))
        # One handle per thread, created lazily: the ROUTER thread is the only
        # thread that ever calls send_request, so there is exactly one. This is
        # the invariant that keeps #431 (PIPE_UNLIMITED_INSTANCES exhaustion)
        # structurally impossible here.
        self.assertEqual(1, len(self.bridge.pipe._client_threads))

    def test_the_caller_times_out_itself_while_the_strategy_is_still_busy(self):
        def slow(request):
            time.sleep(2.0)
            return _FakeQmt.default_handler(request)
        self.qmt.handler = slow
        started = time.time()
        with self.assertRaises(TransportTimeout):
            self.call("slow", timeout_seconds=0.4)
        elapsed = time.time() - started
        self.assertLess(elapsed, 1.8,
                        "the caller must expire on its own timeout (%ss)" % elapsed)


@unittest.skipUnless(os.name == "nt", "named pipes are Windows-only")
@unittest.skipUnless(_ZMQ_ERROR is None, "pyzmq not installed: %s" % (_ZMQ_ERROR,))
class BridgeFailureTest(_Harness):
    def test_an_absent_pipe_becomes_an_error_envelope_not_a_hang(self):
        # No fake QMT at all: nothing is listening on the pipe.
        self.start_bridge(pipe_connect_timeout=0.3)
        self.start_client()
        started = time.time()
        response = self.call("ping", timeout_seconds=10.0)
        elapsed = time.time() - started
        self.assertFalse(response.get("ok"))
        self.assertEqual("TransportError", response.get("bridge_error"))
        self.assertIn("TransportError", response.get("error", ""))
        self.assertLess(elapsed, 5.0, "connect timeout was not honoured")

    def test_the_bridge_recovers_once_the_strategy_starts(self):
        self.start_bridge(pipe_connect_timeout=0.3)
        self.start_client()
        self.assertFalse(self.call("ping").get("ok"))
        self.start_qmt()
        # The first attempt after QMT appears may still lose the race with the
        # accept thread; retry, then require success.
        for _attempt in range(5):
            response = self.call("ping", timeout_seconds=3.0)
            if response.get("ok"):
                break
            time.sleep(0.3)
        self.assertTrue(response.get("ok"), response)


@unittest.skipUnless(os.name == "nt", "named pipes are Windows-only")
@unittest.skipUnless(_ZMQ_ERROR is None, "pyzmq not installed: %s" % (_ZMQ_ERROR,))
class BridgeEventRelayTest(_Harness):
    publish_events = True

    def test_events_reach_the_remote_subscriber_unchanged(self):
        self.start_qmt()
        self.start_bridge()
        received = []

        def on_msg(topic, data):
            received.append((topic, data))

        self.subscriber = ZmqQuotePushChannel(connect_address=self.push_bind)
        self.subscriber.start_subscriber([], on_msg)

        topic = "order"
        payload = {"order_id": 42, "stock_code": "000001.SZ"}
        deadline = time.time() + 10.0
        # PUB/SUB slow joiner and the pipe subscriber's own connect loop: keep
        # publishing until one frame arrives, instead of guessing a sleep.
        while time.time() < deadline and not received:
            if self.qmt.publisher.publisher_subscriber_count() > 0:
                self.qmt.publisher.publish(topic, payload)
            time.sleep(0.1)

        self.assertTrue(received, "no event arrived within 10s")
        self.assertEqual(topic, received[0][0])
        self.assertEqual(payload, received[0][1])

    def test_no_events_relay_when_disabled(self):
        self.events = False
        self.start_qmt()
        self.start_bridge()
        self.assertIsNone(self.bridge._push_out)
        self.assertEqual("", self.bridge.snapshot()["push_bind"])


class BridgeEndpointTest(unittest.TestCase):
    """Platform-independent: the address arithmetic the SDK's clients rely on."""

    def test_push_endpoint_is_the_rpc_port_plus_one(self):
        self.assertEqual(
            "tcp://10.0.0.5:15564",
            bridge_module.derive_push_bind("tcp://10.0.0.5:15563"))

    def test_it_rejects_endpoints_it_cannot_do_arithmetic_on(self):
        for bad in ("ipc:///tmp/x", "10.0.0.5:15563", "tcp://host", "tcp://h:abc"):
            with self.assertRaises(ValueError):
                bridge_module.derive_push_bind(bad)

    def test_loopback_detection(self):
        self.assertTrue(bridge_module.is_loopback("tcp://127.0.0.1:1"))
        self.assertFalse(bridge_module.is_loopback("tcp://10.0.0.5:1"))
        self.assertFalse(bridge_module.is_loopback("nonsense"))

    def test_an_empty_account_id_is_refused(self):
        with self.assertRaises(ValueError):
            bridge_module.Bridge(account_id="", bind="tcp://127.0.0.1:1")

    def test_snapshot_names_the_pipes_and_the_bind(self):
        bridge = bridge_module.Bridge(
            account_id=ACCOUNT, pipe_name=PIPE_NAME,
            bind="tcp://10.0.0.5:15563")
        snap = bridge.snapshot()
        self.assertTrue(snap["rpc_pipe"].endswith("bigqmt_bridge_test_8888"))
        self.assertTrue(snap["events_pipe"].endswith(
            "bigqmt_bridge_test_events_8888"))
        self.assertEqual("tcp://10.0.0.5:15564", snap["push_bind"])


if __name__ == "__main__":
    unittest.main(verbosity=2, warnings="ignore")
