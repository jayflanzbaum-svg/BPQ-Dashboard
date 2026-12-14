"""Tests for the Data2G stuck-connect watchdog in dashboard_server.py.
Run: py -3 -m unittest test_stuck_connect -v
The page text is shaped like BPQ32's VARA-driver port page (/Node/Port?5)."""
import unittest
from unittest import mock

import dashboard_server as ds


def page(state, log="09:23 DISCONNECTED\r\n"):
    return ("<html><table><tr><td>Comms State</td><td>Connected to VARA TNC</td></tr>"
            f"<tr><td>TNC State</td><td>{state}</td></tr></table>"
            f"<textarea rows=10 id=textarea >{log}</textarea></html>")


class StuckConnect(unittest.TestCase):
    def setUp(self):
        ds._stuck_state.clear()
        self.m = {"name": "Data2G", "type": "vara", "bpq_port": 5, "stuck_connect_s": 180}
        self.acts, self.alerts = [], []
        self.pg = page("N4SFL-1 Connecting to K5DAT-1")
        p = [mock.patch.object(ds, "_in_maintenance", return_value=False),
             mock.patch.object(ds, "_alerts_paused", return_value=False),
             mock.patch.object(ds, "_stack_stopped", return_value=False),
             mock.patch.object(ds, "_log_modem"), mock.patch.object(ds, "_log_notification"),
             mock.patch.dict(ds._notify_cfg, {"enabled": True})]
        for x in p:
            x.start(); self.addCleanup(x.stop)

    def look(self, t):
        return ds._check_stuck_connect(self.m, now=t, fetch=lambda: self.pg, act=self.acts.append,
                                       alert=lambda *a: self.alerts.append(a), pause=0)

    def test_parse(self):
        self.assertEqual(ds._parse_connecting(self.pg)[1], "K5DAT-1")
        self.assertIsNone(ds._parse_connecting(page("Free"))[1])
        self.assertIsNone(ds._parse_connecting(page("N4SFL-1 Connected to K5DAT-1 Outbound"))[1])
        # the word in the driver log must not count, only the TNC State line
        self.assertIsNone(ds._parse_connecting(page("Free", "10:05 Connecting to K5DAT-1"))[1])

    def test_aborts_and_restarts_after_the_limit(self):
        self.assertIsNone(self.look(1000))
        self.assertIsNone(self.look(1100))
        self.assertEqual(self.look(1181), "abort+restart")
        self.assertEqual(self.acts, ["Abort", "KillRestart"])
        self.assertEqual(len(self.alerts), 1)
        self.assertIn("K5DAT-1", self.alerts[0][0])
        self.assertIsNone(self.look(1300))           # once per stuck attempt
        self.assertEqual(len(self.acts), 2)

    def test_a_talking_modem_is_left_alone(self):
        self.look(1000)
        self.pg = page("N4SFL-1 Connecting to K5DAT-1", "09:23 x\r\n10:06 CONNECT K5DAT-1 retry 2\r\n")
        self.assertIsNone(self.look(1170))           # log moved at 1170: the clock restarts
        self.assertIsNone(self.look(1300))
        self.assertEqual(self.look(1351), "abort+restart")

    def test_normal_failure_resets(self):
        self.look(1000)
        self.pg = page("Free")
        self.look(1060)
        self.pg = page("N4SFL-1 Connecting to K5DAT-1")
        self.assertIsNone(self.look(1200))           # a new attempt starts its own clock
        self.assertIsNone(self.look(1300))
        self.assertEqual(self.look(1381), "abort+restart")

    def test_second_stuck_attempt_soon_after_only_aborts(self):
        self.look(1000); self.look(1181)
        self.pg = page("N4SFL-1 Connecting to N3MEL-2")
        self.look(1240)
        self.assertEqual(self.look(1421), "abort")   # restarted < 10 min ago: no restart loop
        self.assertEqual(self.acts, ["Abort", "KillRestart", "Abort"])

    def test_off_without_setting_and_in_maintenance(self):
        self.m["stuck_connect_s"] = 0
        self.assertIsNone(self.look(1000)); self.assertIsNone(self.look(9000))
        self.m["stuck_connect_s"] = 180
        with mock.patch.object(ds, "_stack_stopped", return_value=True):
            self.look(1000)
            self.assertIsNone(self.look(2000))
        self.assertEqual(self.acts, [])


if __name__ == "__main__":
    unittest.main()
