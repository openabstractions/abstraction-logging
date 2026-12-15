"""conformance/faults/sink-outage/oversized-record.json through the Python
ServiceHandler [LOG-S12; architect ruling 2026-11-24 generated-only 4(b)], and
the writer's message cut [LOG-R8, ruling 4(c)].

A record the transport refuses before sending is counted failed and leaves the
queue, and both ordinary records around it arrive.
"""
import contextlib
import io
import json
import logging
import threading
import time
import unittest
from pathlib import Path

import abstraction.logging as rec
from abstraction.logging.handler import DEFAULT_MAX_MESSAGE_BYTES, ServiceHandler, to_record

FIXTURE = Path(__file__).resolve().parents[3] / "conformance" / "faults" / "sink-outage" / "oversized-record.json"

try:
    from abstraction.ipc import FrameError, TOO_LARGE
except ImportError:  # abstraction.ipc is not on the path
    FrameError = None


class RefusingSink:
    """Refuses one message as the framed transport refuses a frame over its
    limit, before sending, and records every other write."""

    def __init__(self, refuse):
        self.refuse = refuse
        self.delivered = []
        self.rebinds = 0
        self.lock = threading.Lock()

    def write(self, record):
        with self.lock:
            if record.msg == self.refuse:
                raise FrameError(TOO_LARGE, "request larger than one frame; nothing was sent")
            self.delivered.append(record)

    def rebind(self):
        with self.lock:
            self.rebinds += 1
            return self


def eventually(test, what, condition, timeout=10.0):
    limit = time.monotonic() + timeout
    while not condition():
        if time.monotonic() > limit:
            test.fail("timed out waiting for " + what)
        time.sleep(0.001)


def counts(c):
    return dict(accepted=c.accepted, dropped=c.dropped, written=c.written, failed=c.failed,
                abandoned=c.abandoned, queued=c.queued, failing=c.failing)


@unittest.skipUnless(FIXTURE.is_file(), "conformance/faults/sink-outage is not beside this package")
@unittest.skipIf(FrameError is None, "abstraction.ipc is not importable")
class OversizedRecordFixtureTests(unittest.TestCase):
    def run_fixture(self, reporter):
        f = json.loads(FIXTURE.read_text(encoding="utf-8"))
        options = f["options"]
        sink = RefusingSink(f["refuse"])
        transitions = []
        callbacks = {}
        if not reporter:
            callbacks = dict(on_failure=lambda error, c: transitions.append("failure"),
                             on_overflow=lambda c: transitions.append("overflow"),
                             on_recovery=lambda c: transitions.append("recovery"))
        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr):
            handler = ServiceHandler(sink, program=options["program"], capacity=options["capacity"],
                                     initial_backoff=options["initial_backoff_ms"] / 1000.0,
                                     max_backoff=options["max_backoff_ms"] / 1000.0, rebind=sink.rebind, **callbacks)
            self.addCleanup(handler.close, 1.0)
            log = logging.getLogger("oversized-record.%s" % reporter)
            log.propagate = False
            log.setLevel(logging.INFO)
            log.addHandler(handler)
            self.addCleanup(log.removeHandler, handler)
            final = None
            for index, step in enumerate(f["steps"]):
                if "log" in step:
                    for message in step["log"]:
                        log.info(message)
                elif step.get("await") == "settled":
                    def settled():
                        c = handler.counts()
                        return c.queued == 0 and c.written + c.failed + c.abandoned == c.accepted
                    eventually(self, "settled", settled)
                elif step.get("close"):
                    final = handler.close(5.0)
                else:
                    self.fail("step %d is unknown: %r" % (index, step))
        expect = f["expect"]
        self.assertEqual(counts(final), expect["counts"])
        self.assertIn("FrameError", final.last_error)
        self.assertEqual([r.msg for r in sink.delivered], expect["delivered"])
        self.assertEqual(sink.rebinds, expect["rebinds"])
        if reporter:
            self.assertEqual(stderr.getvalue().splitlines(), expect["reporter"])
        else:
            self.assertEqual(stderr.getvalue(), "")
            self.assertEqual(transitions, expect["transitions"])

    def test_callbacks(self):
        self.run_fixture(reporter=False)

    def test_default_reporter(self):
        self.run_fixture(reporter=True)


class RefusedRecordTests(unittest.TestCase):
    def test_a_record_the_codec_refuses_leaves_the_queue(self):
        delivered = []

        class Sink:
            def write(self, record):
                if record.msg == "bad":
                    raise rec.Refusal("bad_string", 0)
                delivered.append(record.msg)

        handler = ServiceHandler(Sink(), on_failure=lambda error, c: self.fail("a refused record reported a failure"))
        log = logging.getLogger("refused-record")
        log.propagate = False
        log.addHandler(handler)
        self.addCleanup(log.removeHandler, handler)
        for message in ("one", "bad", "two"):
            log.warning(message)
        final = handler.close(5.0)
        self.assertEqual((final.written, final.failed, final.failing), (2, 1, False))
        self.assertEqual(delivered, ["one", "two"])


class MessageCutTests(unittest.TestCase):
    def test_the_cut_is_the_generated_constant(self):
        self.assertEqual(DEFAULT_MAX_MESSAGE_BYTES, rec.MAX_MESSAGE_BYTES)

    def test_a_long_message_is_cut_on_a_character_boundary_and_marked(self):
        limit = rec.MAX_MESSAGE_BYTES
        message = "a" * (limit - 1) + "€" + "z" * (20 * 1024 - limit - 2)
        record = logging.LogRecord("cut", logging.INFO, __file__, 1, message, None, None)
        converted = to_record(record)
        self.assertEqual(converted.msg, "a" * (limit - 1))
        self.assertEqual(converted.attrs["logging.truncated"], "true")
        exact = to_record(logging.LogRecord("cut", logging.INFO, __file__, 1, "b" * limit, None, None))
        self.assertEqual(len(exact.msg.encode("utf-8")), limit)
        self.assertNotIn("logging.truncated", exact.attrs)


if __name__ == "__main__":
    unittest.main()
