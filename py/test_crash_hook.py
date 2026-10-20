"""The generated install_crash_hook [LOG-S18].

The hook reports an uncaught exception through the generated
CrashReporterClient as one Crash, each text cut to its declared length on a
character boundary, and then runs the hook installed before it.
"""
import json
import os
import subprocess
import sys
import tempfile
import textwrap
import threading
import unittest

import abstraction.logging as rec

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "tests"))
from personfolders import setUpModule, tearDownModule  # noqa: E402,F401 (per-user folders in a stand-in)

CRASH = "abstraction.logging/crash@1"
REPLY = json.dumps({"version": 1, "service": CRASH, "method": "Report", "ok": True, "payload": {"value": "recorded"}}).encode()


class Transport:
    def __init__(self, fail=None):
        self.frames, self.fail = [], fail

    def exchange_frame(self, frame):
        if self.fail is not None:
            raise self.fail
        self.frames.append(json.loads(frame))
        return REPLY

    def crashes(self):
        for frame in self.frames:
            assert (frame["service"], frame["method"]) == (CRASH, "Report"), frame
        return [frame["arguments"]["crash"] for frame in self.frames]


def force_crash(message):
    raise ValueError(message)


class CrashHookTests(unittest.TestCase):
    def setUp(self):
        hooks = sys.excepthook, threading.excepthook

        def restore():
            sys.excepthook, threading.excepthook = hooks
        self.addCleanup(restore)
        self.earlier = []
        sys.excepthook = lambda *info: self.earlier.append(info)
        threading.excepthook = lambda args: self.earlier.append(args)

    def raise_into_hook(self, error):
        try:
            raise error
        except BaseException:
            info = sys.exc_info()
        sys.excepthook(*info)
        return info

    def test_reports_the_exception_then_runs_the_earlier_hook(self):
        transport = Transport()
        rec.install_crash_hook(rec.CrashReporterClient(transport), program="crash-test é")
        try:
            force_crash("bad ☃")
        except ValueError:
            info = sys.exc_info()
        sys.excepthook(*info)
        [crash] = transport.crashes()
        self.assertEqual(crash["kind"], "exception")
        self.assertEqual(crash["value"], "ValueError: bad ☃")
        self.assertEqual(crash["program"], "crash-test é")
        self.assertNotIn("thread", crash)
        self.assertTrue(crash["stack"].startswith("Traceback (most recent call last):\n"), crash["stack"])
        self.assertIn("in force_crash\n", crash["stack"])
        self.assertTrue(crash["stack"].endswith("ValueError: bad ☃\n"), crash["stack"])
        self.assertEqual(self.earlier, [info])

    def test_a_qualified_type_names_its_module(self):
        transport = Transport()
        rec.install_crash_hook(rec.CrashReporterClient(transport))
        self.raise_into_hook(json.JSONDecodeError("broken", "{", 0))
        [crash] = transport.crashes()
        self.assertEqual(crash["value"], "json.decoder.JSONDecodeError: broken: line 1 column 1 (char 0)")
        self.assertNotIn("program", crash)

    def test_interrupt_and_exit_go_straight_to_the_earlier_hook(self):
        transport = Transport()
        rec.install_crash_hook(rec.CrashReporterClient(transport))
        for error in (KeyboardInterrupt(), SystemExit(3)):
            self.raise_into_hook(error)
        self.assertEqual(transport.frames, [])
        self.assertEqual([type(info[1]) for info in self.earlier], [KeyboardInterrupt, SystemExit])

    def test_a_failed_report_still_runs_the_earlier_hook(self):
        for fail in (OSError("runtime gone"), rec.ServiceError("caller_unavailable")):
            self.earlier.clear()
            rec.install_crash_hook(rec.CrashReporterClient(Transport(fail=fail)))
            info = self.raise_into_hook(RuntimeError("lost"))
            self.assertEqual(self.earlier, [info])

    def test_each_text_is_cut_to_its_bound_on_a_character_boundary(self):
        transport = Transport()
        rec.install_crash_hook(rec.CrashReporterClient(transport), program="☃" * 300)
        self.raise_into_hook(ValueError("é" * 300000))
        [crash] = transport.crashes()
        for field, limit in (("stack", 262144), ("value", 16384), ("program", 256)):
            encoded = crash[field].encode("utf-8")
            self.assertLessEqual(len(encoded), limit, field)
            self.assertGreater(len(encoded), limit - 4, field)
        self.assertEqual(crash["program"], "☃" * 85)
        self.assertTrue(crash["value"].startswith("ValueError: éé"))

    def test_a_thread_reports_its_name(self):
        transport = Transport()
        rec.install_crash_hook(rec.CrashReporterClient(transport), program="threads")
        worker = threading.Thread(target=force_crash, args=("in a thread",), name="indexer-1")
        worker.start()
        worker.join()
        [crash] = transport.crashes()
        self.assertEqual((crash["thread"], crash["value"]), ("indexer-1", "ValueError: in a thread"))
        self.assertEqual([args.thread.name for args in self.earlier], ["indexer-1"])

    def test_install_refuses_a_client_without_report(self):
        with self.assertRaises(TypeError):
            rec.install_crash_hook(object())
        with self.assertRaises(TypeError):
            rec.install_crash_hook(rec.CrashReporterClient(Transport()), program=b"bytes")

    def test_an_uncaught_exception_is_reported_and_the_process_ends_as_python_would(self):
        script = textwrap.dedent("""
            import json, sys
            import abstraction.logging as rec
            class Transport:
                def exchange_frame(self, frame):
                    with open(sys.argv[1], "wb") as out:
                        out.write(frame)
                    return %r
            rec.install_crash_hook(rec.CrashReporterClient(Transport()), program="child")
            def force_crash():
                raise RuntimeError("forced crash from python")
            force_crash()
        """) % REPLY
        here = os.path.dirname(os.path.abspath(__file__))
        folder = tempfile.TemporaryDirectory(prefix="crash-hook-")
        self.addCleanup(folder.cleanup)
        frame_path = os.path.join(folder.name, "frame.json")
        env = dict(os.environ, PYTHONPATH=os.pathsep.join([here] + sys.path))
        result = subprocess.run([sys.executable, "-B", "-c", script, frame_path], env=env,
                                capture_output=True, text=True, timeout=60)
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("RuntimeError: forced crash from python", result.stderr)
        self.assertIn("in force_crash", result.stderr)
        with open(frame_path, "rb") as frame:
            crash = json.loads(frame.read())["arguments"]["crash"]
        self.assertEqual((crash["kind"], crash["value"], crash["program"]),
                         ("exception", "RuntimeError: forced crash from python", "child"))
        self.assertIn("in force_crash", crash["stack"])


if __name__ == "__main__":
    unittest.main()
