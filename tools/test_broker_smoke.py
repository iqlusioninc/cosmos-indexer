"""Process lifetime at a replica handoff, without needing TCP or JetStream."""
import select
import subprocess
import sys
import unittest

from broker_smoke import stop


@unittest.skipUnless(sys.platform == "linux", "Linux process groups")
class Handoff(unittest.TestCase):
    def test_stop_waits_for_replica_after_bridge_exits(self):
        # Same process group as a bridge and its child. Keep both as our
        # children so even an unreaped zombie is covered, without orphans.
        code = """
import signal, time
def terminate(*args):
    time.sleep(.15)
    print('released', flush=True)
    raise SystemExit
signal.signal(signal.SIGTERM, terminate)
print('ready', flush=True)
signal.pause()
"""
        with subprocess.Popen(["sleep", "30"], process_group=0) as bridge:
            try:
                with subprocess.Popen([sys.executable, "-c", code], process_group=bridge.pid,
                                      stdout=subprocess.PIPE) as replica:
                    try:
                        self.assertTrue(select.select([replica.stdout], [], [], 5)[0])
                        self.assertEqual(replica.stdout.readline(), b"ready\n")
                        stop(bridge)
                        self.assertIsNotNone(replica.poll(), "replica still holds its listener")
                        self.assertEqual(replica.stdout.readline(), b"released\n")
                        stop(bridge)
                    finally:
                        if replica.poll() is None:
                            replica.kill()
            finally:
                if bridge.poll() is None:
                    bridge.kill()
