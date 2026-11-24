"""Tests for live_console.py. Run: py -3 -m unittest test_live_console -v

The sample text below is copied from the real node on 2026-11-22: BPQ32's
driver-page command log for VARA HF, VARAHF.log lines, an AGW monitor frame
shape, the MeshCore bridge log, and the Mail status page.
"""
import calendar
import time
import unittest
from unittest import mock

import live_console as lc

DRIVER_PAGE = (
    "<html><body><table><tr><td width=110px>Comms State</td><td>Connected to VARA TNC</td></tr>"
    "<tr><td>TNC State</td><td>Free</td></tr><tr><td>Mode</td><td>500</td></tr>"
    "<tr><td>Channel State</td><td>Clear</td></tr><tr><td>S/N</td><td>-1.9</td></tr>"
    "<tr><td>Traffic</td><td>Sent 211 RXed 77 Queued 0</td></tr></table>"
    "<textarea rows=10 id=textarea >00:46 UNENCRYPTED LINK\r\n00:46 CONNECTED K1AJD-7 N4SFL-1 500\r\n"
    "00:46 LINK REGISTERED\r\n00:48 DISCONNECTED\r\n00:51 CONNECTED N4SFL-1 KK4DIV-1 500\r\n"
    "05:32 ENCRYPTION DISABLED<cr>\r\n</textarea>"
    "<table><tr><td width=90px>HAMLIB</td><td width=90px>3.596</td><td width=90px>USB/2400</td>"
    "<td width=90px>S</td><td width=90px> </td></tr></table></body></html>")

MAIL_PAGE = (
    "<form><select size=10 name=call><option value=7>Idle      \n\n</option>"
    "<option value=8>K1AJD-7   N4SFL-1  8  0  120  45</option></select><br>"
    "Msgs&nbsp;&nbsp;&nbsp; <input readonly=readonly value=859 size=3><br>"
    "Sysop Msgs <input readonly=readonly value=9 size=3><br>"
    "Held Msgs&nbsp; <input readonly=readonly value=1 size=3><br></form>")


class PageParsing(unittest.TestCase):
    def test_port_page(self):
        p = lc.parse_port_page(DRIVER_PAGE)
        self.assertEqual(p["status"]["S/N"], "-1.9")
        self.assertEqual(p["status"]["Channel State"], "Clear")
        self.assertEqual(lc.parse_traffic(p["status"]["Traffic"]), (211, 77, 0))
        self.assertEqual(p["log"][-1], "05:32 ENCRYPTION DISABLED")      # <cr> stripped
        self.assertEqual(p["rig"][:3], ["HAMLIB", "3.596", "USB/2400"])

    def test_empty_values_after_restart(self):
        page = DRIVER_PAGE.replace("-1.9", "").replace("Sent 211 RXed 77 Queued 0", "")
        p = lc.parse_port_page(page)
        self.assertIsNone(lc.parse_float(p["status"]["S/N"]))
        self.assertIsNone(lc.parse_traffic(p["status"]["Traffic"]))

    def test_mail_page(self):
        m = lc.parse_mail_status(MAIL_PAGE)
        self.assertEqual(m["counters"], {"Msgs": 859, "Sysop Msgs": 9, "Held Msgs": 1})
        self.assertEqual(len(m["sessions"]), 1)
        self.assertIn("K1AJD-7", m["sessions"][0])

    def test_classify_driver_line(self):
        self.assertEqual(lc.classify_driver_line("CONNECTED KD4WLE N4SFL-1 500"),
                         ("connected", {"caller": "KD4WLE", "called": "N4SFL-1", "bw": "500"}))
        self.assertEqual(lc.classify_driver_line("DISCONNECTED")[0], "disconnected")
        self.assertEqual(lc.classify_driver_line("PENDING")[0], "pending")
        self.assertEqual(lc.classify_driver_line("CANCELPENDING")[0], "cancelpending")
        self.assertEqual(lc.classify_driver_line("LINK REGISTERED")[0], "noise")
        self.assertEqual(lc.classify_driver_line("BUSY ON")[0], "other")


class LogRolling(unittest.TestCase):
    def test_new_lines(self):
        self.assertEqual(lc.new_lines(["a", "b", "c"], ["b", "c", "d"]), ["d"])   # window slid
        self.assertEqual(lc.new_lines(["a", "b"], ["a", "b"]), [])
        self.assertEqual(lc.new_lines([], ["x"]), ["x"])
        self.assertEqual(lc.new_lines(["a", "b"], ["a", "b", "c"]), ["c"])
        self.assertEqual(lc.new_lines(["a", "b"], ["x", "y"]), ["x", "y"])         # cleared, rewritten

    def test_driver_epochs_cross_midnight(self):
        now = calendar.timegm((2026, 11, 22, 0, 10, 0))
        got = lc.driver_log_epochs(["23:58 A", "00:02 B", "00:05 C"], now)
        self.assertEqual([x[1] for x in got], ["A", "B", "C"])
        self.assertEqual(time.gmtime(got[0][0])[2:5], (21, 23, 58))     # yesterday
        self.assertEqual(time.gmtime(got[2][0])[2:5], (22, 0, 5))


class VaraLog(unittest.TestCase):
    def test_lines(self):
        k = lambda s: lc.parse_vara_log_line(s)[1]
        self.assertEqual(k("2026-11-22 02:11:52    Incoming connection..."), "incoming")
        r = lc.parse_vara_log_line("2026-11-22 01:52:34    Connecting to WC9P... 15/15")
        self.assertEqual((r[1], r[2]), ("calling", {"peer": "WC9P", "attempt": 15, "of": 15}))
        r = lc.parse_vara_log_line("2026-11-22 02:12:04    WC9P connected  VARA HF v4.9.0")
        self.assertEqual((r[1], r[2]["peer"]), ("connected", "WC9P"))
        r = lc.parse_vara_log_line("2026-11-22 02:15:17    WC9P Average S/N: -5.3 dB")
        self.assertEqual((r[1], r[2]["sn"]), ("avg_sn", -5.3))
        r = lc.parse_vara_log_line("2026-11-22 02:15:17    Disconnected      TX: 150 Bytes (Max: 18 bps)   "
                                   "RX: 77 Bytes (Max: 88 bps)   Session Time: 03:13")
        self.assertEqual(r[2], {"tx": 150, "max_tx_bps": 18, "rx": 77, "max_rx_bps": 88, "dur": "03:13"})
        self.assertEqual(k("2026-11-21 21:01:11    MISSING SOUNDCARD"), "warn")
        self.assertIsNone(lc.parse_vara_log_line(""))
        self.assertIsNone(lc.parse_vara_log_line("garbage"))


class VaraFmFormat(unittest.TestCase):
    """VARA FM words its log differently from VARA HF (seen 2026-11-13)."""

    def test_fm_lines(self):
        r = lc.parse_vara_log_line("2026-11-13 02:12:49    N8FLA connected S/N: 20.6 dB")
        self.assertEqual((r[1], r[2]["peer"]), ("connected", "N8FLA"))
        r = lc.parse_vara_log_line("2026-11-13 02:23:18    N8FLA disconnected (Timeout)      TX: 19698 Bytes "
                                   "(Max: 7087 bps)   RX: 177 Bytes (Max: 566 bps)   Session Time: 10:29")
        self.assertEqual(r[1], "disconnected")
        self.assertEqual((r[2]["peer"], r[2]["reason"], r[2]["tx"], r[2]["dur"]), ("N8FLA", "Timeout", 19698, "10:29"))
        r = lc.parse_vara_log_line("2026-09-22 23:38:23    W2AK disconnected      TX: 138 Bytes "
                                   "(Max: 566 bps)   RX: 328 Bytes (Max: 566 bps)   Session Time: 00:59")
        self.assertEqual((r[2]["reason"], r[2]["rx"]), ("", 328))
        self.assertEqual(lc.parse_vara_log_line("2026-11-22 05:26:55    WARNING: VARA is not connected to "
                                                "any App via TCP Port 8302")[1], "warn")

    def test_fm_session_ends(self):
        st, c = make_vara()
        lc.apply_vara_lines(c, ["2026-11-13 02:12:49    N8FLA connected S/N: 20.6 dB",
                                "2026-11-13 02:23:18    N8FLA disconnected (Timeout)      TX: 5 Bytes "
                                "(Max: 9 bps)   RX: 6 Bytes (Max: 9 bps)   Session Time: 10:29"], True)
        self.assertEqual(c.state, "idle")
        self.assertEqual(c.last_session["dur"], "10:29")

    def test_modem_closed_ends_call(self):
        st, c = make_vara()
        lc.apply_vara_lines(c, ["2026-11-13 02:12:49    N8FLA connected S/N: 20.6 dB"], False)
        self.assertEqual(c.state, "connected")
        lc.apply_vara_lines(c, ["2026-11-13 02:30:00    VARA FM closed"], False)
        self.assertEqual(c.state, "idle")


class ReplaySettling(unittest.TestCase):
    def test_open_call_at_end_of_history_needs_confirmation(self):
        st, c = make_vara()
        lc.apply_vara_lines(c, ["2026-11-13 02:12:49    N8FLA connected S/N: 20.6 dB"], True)
        self.assertEqual(c.state, "connected")                 # not yet judged
        c.verify_against_driver("Free", 5000.0)                # BPQ says nothing attached
        self.assertEqual(c.state, "idle")
        self.assertTrue(c.last_session["unseen_end"])

    def test_confirmed_live_call_is_kept(self):
        st, c = make_vara()
        lc.apply_vara_lines(c, ["2026-11-13 02:12:49    N8FLA connected S/N: 20.6 dB"], True)
        c.verify_against_driver("In use by N8FLA", 5000.0)
        self.assertEqual(c.state, "connected")

    def test_history_of_a_ring_does_not_ring(self):
        st, c = make_vara()
        lc.apply_vara_lines(c, ["2026-11-22 02:11:52    Incoming connection..."], True)
        self.assertEqual(c.state, "idle")


CHAT_IDLE = ("<table><tbody><tr><th>User</th></tr>"
             "<tr><td onclick= SelectRow(1) id=cell_1>Idle</td><td>&nbsp;&nbsp;</td><td>&nbsp;&nbsp;</td>"
             "<td>&nbsp;&nbsp;</td><td>&nbsp;&nbsp;</td></tr>"
             "<tr><td onclick= SelectRow(2) id=cell_2>Idle</td><td>&nbsp;&nbsp;</td><td>&nbsp;&nbsp;</td>"
             "<td>&nbsp;&nbsp;</td><td>&nbsp;&nbsp;</td></tr></tbody></table>")


USERS_PAGE = ("<h2 align=center>Sessions</h2><table align=center border=2 cellpadding=2 bgcolor=white>"
              "<tr><td>TNC Uplink Port 7/1(N8FLA-12)</td><td><--></td><td>Attached to Port 2/0</td></tr></body></html>")


NET_WX = ("  Proto  Local Address          Foreign Address        State           PID\n"
          "  TCP    127.0.0.1:63051        0.0.0.0:0              LISTENING       61760\n"
          "  TCP    127.0.0.1:56896        127.0.0.1:63051        ESTABLISHED     88200\n"
          "  TCP    127.0.0.1:63051        127.0.0.1:56896        ESTABLISHED     61760\n"
          "  TCP    127.0.0.1:53296        127.0.0.1:53297        ESTABLISHED     61760\n"
          "  TCP    127.0.0.1:63050        0.0.0.0:0              LISTENING       28176\n"
          "  TCP    192.168.1.151:53290    108.181.153.45:1883    ESTABLISHED     28176\n")


class AppActivity(unittest.TestCase):
    """2026-11-22: WX looked 'in use' because the MeshCore bridge, acting for a
    mesh guest, held a session to its port."""

    def test_sockets(self):
        d = lc.app_sockets(NET_WX, [63050, 63051, 7373])
        self.assertEqual(d[63051]["clients"], [88200])            # the client's own socket line
        self.assertEqual(d[63051]["listen_pid"], 61760)
        self.assertEqual(d[63051]["outbound"], [])                # its own loopback pair does not count
        self.assertEqual((d[63050]["clients"], d[63050]["outbound"]), ([], [1883]))
        self.assertEqual(d[7373], {"listen_pid": None, "clients": [], "outbound": []})
        self.assertEqual(lc.count_sessions(NET_WX, [63051, 63050]), {63051: 1, 63050: 0})

    def test_classify_and_doing(self):
        self.assertEqual(lc.classify_client("python.exe", '"python.exe"  bpq_meshcore.py'), "mesh")
        self.assertEqual(lc.classify_client("bpq32.exe", ""), "bpq")
        self.assertEqual(lc.classify_client("firefox.exe", "x"), "firefox.exe")
        self.assertEqual(lc.doing_from_outbound([1883]), "Receiving a live data feed")
        self.assertEqual(lc.doing_from_outbound([443]), "Fetching data online")
        self.assertEqual(lc.doing_from_outbound([]), "")

    def test_mesh_who_prefers_recent_and_maps_callsigns(self):
        st = lc.State()
        now = 10_000.0
        st.mesh_active = {"GUEST5E7579": now - 20, "N8FLA-TDeck2": now - 400, "old": now - 5000}
        st.mesh_calls = {"N8FLA-TDeck2": "N8FLA"}
        self.assertEqual(st.mesh_who(now, 1), ["Guest"])
        self.assertEqual(st.mesh_who(now, 5), ["Guest", "N8FLA"])     # "old" ended long ago

    def test_app_view_shows_who_or_doing(self):
        st = lc.State()
        st.apps = [{"name": "WX", "health": "", "busy_script": "daily_grib.py",
                    "busy_text": "Building the daily forecast file"},
                   {"name": "SPOTS", "health": ""}]
        st.app_sessions = {"WX": 1}
        st.app_who = {"WX": ["GUEST5E7579 (MeshCore)"]}
        st.app_doing = {"SPOTS": "Receiving a live data feed"}
        st.scripts_text = "py daily_grib.py"
        wx, spots = st.app_view({})
        self.assertEqual((wx["sessions"], wx["who"], wx["doing"]), (1, ["GUEST5E7579 (MeshCore)"], ""))
        self.assertEqual(spots["doing"], "Receiving a live data feed")
        st.app_sessions = {}
        self.assertEqual(st.app_view({})[0]["doing"], "Building the daily forecast file")

    def test_log_history_fills_a_card_when_today_has_no_file(self):
        import os, tempfile
        with tempfile.TemporaryDirectory() as d:
            yday = time.strftime("%y%m%d", time.gmtime(time.time() - 86400))
            with open(os.path.join(d, f"log_{yday}_CHAT.txt"), "w") as f:
                f.write(f"{yday} 20:58:58 <N8FLA     /b\n{yday} 20:59:37 |N8FLA     Chat User N8FLA Disconnected\n")
            st = lc.State()
            card = lc.Card("t-chat", "Chat", "tail")
            fol = lc.LogFollower(st, card, os.path.join(d, "log_{utc}_CHAT.txt"), lc.handle_app_log)
            fol.step()                                    # today's file does not exist
            self.assertEqual([e["text"] for e in card.feed], ["from N8FLA: /b", "Chat User N8FLA Disconnected"])
            self.assertTrue(fol.src.ok)


class MailQueueAndLogs(unittest.TestCase):
    def test_token_and_partner_list(self):
        page = '<td><a href=/Mail/FWD?M000039EF1D00>Forwarding</a></td>'
        self.assertEqual(lc.mail_token(page), "M000039EF1D00")
        self.assertEqual(lc.mail_token("<html>no links</html>"), "")
        self.assertEqual(lc.parse_fwd_list("K1AJD|KD4WLE|KK4DIV|N4SFL|N5MDT|RMS|WB4MOZ|WC9P|</body></html>"),
                         ["K1AJD", "KD4WLE", "KK4DIV", "N4SFL", "N5MDT", "RMS", "WB4MOZ", "WC9P"])

    def test_queued_counts(self):
        one = "<h3> Forwarding Config for K1AJD - 1 Messages Queued </h3><table>TO AT TIMES"
        two = "Forwarding Config for N5MDT - 2 Messages Queued"
        none = "Forwarding Config for WC9P - 0 Messages Queued"
        self.assertEqual(lc.parse_fwd_queued(one), ("K1AJD", 1))
        self.assertEqual(lc.parse_fwd_queued(two), ("N5MDT", 2))
        self.assertEqual(lc.parse_fwd_queued(none), ("WC9P", 0))
        self.assertIsNone(lc.parse_fwd_queued("Please enter Callsign and Password"))

    def test_queue_reaches_the_page(self):
        st = lc.State()
        st.mail_queue = [{"call": "N5MDT", "n": 2}, {"call": "K1AJD", "n": 1}]
        self.assertEqual(st.snapshot()["mail"]["queue"], st.mail_queue)

    def test_missing_daily_log_is_not_a_fault(self):
        # 2026-11-22: BPQChat writes no log until someone chats, so no file for today
        # is a quiet day. It once turned the Chat box red.
        import os, tempfile
        with tempfile.TemporaryDirectory() as d:
            st = lc.State()
            card = lc.Card("t-chat", "Chat", "tail")
            f = lc.LogFollower(st, card, os.path.join(d, "log_{utc}_CHAT.txt"), lc.handle_app_log)
            f.step()
            self.assertTrue(f.src.ok)
            self.assertTrue(card.snap(time.time(), {})["up"])
            gone = lc.LogFollower(st, card, os.path.join(d, "no-such-folder", "log_{utc}.txt"), lc.handle_app_log)
            with self.assertRaises(FileNotFoundError):         # a missing FOLDER is a real fault
                gone.step()


class InterlockAndScan(unittest.TestCase):
    """2026-11-22: GrayBAT held Network 105; BPQ showed an attached session on port 2,
    TNC State Interlocked on VARA HF and Data2G, and no S in the rig row."""

    def test_sessions_table(self):
        got = lc.parse_node_sessions(USERS_PAGE)
        self.assertEqual(got, [{"left": "TNC Uplink Port 7/1(N8FLA-12)", "right": "Attached to Port 2/0",
                                "who": "N8FLA-12", "attached": 2}])
        self.assertEqual(lc.parse_node_sessions("<html>no table</html>"), [])
        self.assertEqual(lc.parse_node_sessions("<h2>Sessions</h2><table></table>"), [])

    def _state(self):
        st = lc.State()
        st.radios = [{"name": "FT-991A", "ports": [2, 3, 5], "cat": True, "scan": "bpq"}]
        for n, name, kind in ((2, "HF packet", "packet"), (3, "VARA HF", "vara"), (5, "Data2G", "vara")):
            c = lc.Card(f"p{n}", name, kind)
            c.port = n
            st.cards[c.id] = c
        st.cat["FT-991A"] = {"freq": "14.105", "mode": "LSB", "bw": "2400", "t": time.time()}
        st.rig = {"freq": "14.105", "mode": "LSB/2400", "flag": "S", "t": time.time()}
        return st

    def test_scanning_normally(self):
        r = self._state().snapshot()["radios"][0]
        self.assertEqual((r["state"], r["scan"]), ("up", "on"))

    def test_scan_stopped_by_a_packet_hold(self):
        st = self._state()
        st.rig["flag"] = ""                                   # scan flag gone
        st.cards["p2"].held_by = "N8FLA-12"
        st.cards["p3"].interlocked = st.cards["p5"].interlocked = True
        snap = st.snapshot()
        r = snap["radios"][0]
        self.assertEqual((r["state"], r["scan"]), ("stopped", "stopped"))
        self.assertEqual(r["holds"], ["HF packet: held by N8FLA-12"])
        by = {c["id"]: c for c in snap["cards"]}
        self.assertEqual((by["p2"]["held_by"], by["p3"]["interlocked"]), ("N8FLA-12", True))

    def test_packet_port_is_interlocked_while_another_port_holds_a_session(self):
        # 2026-11-24: a BBS session stuck on VARA HF (port 3) held the radio; BPQ showed
        # Interlocked on ports 2 and 5, the console only on port 5.
        st = self._state()
        st.cards["p3"].held_by = "SFLBBS:N4SFL-1"
        with st.lock:
            st.derive_packet_interlock(time.time())
        self.assertTrue(st.cards["p2"].interlocked)
        self.assertFalse(st.cards["p3"].interlocked)           # VARA ports read their own page
        st.cards["p3"].held_by = ""
        with st.lock:
            st.derive_packet_interlock(time.time())
        self.assertFalse(st.cards["p2"].interlocked)

    def test_held_port_that_just_dialled_is_forwarding_not_stuck(self):
        # 2026-11-24: VARA logs only attempts 1 and 15 of each call, so between them the
        # BBS forwarder's port looked idle but held. It is retrying, not stuck.
        st = self._state()
        c = st.cards["p3"]
        c.held_by = "SFLBBS:N4SFL-1"
        now = time.time()
        c.on_calling(now - 60, "KK4DIV-1", 15, 15)
        c.on_disconnect(now - 55)                       # the attempt set ended
        self.assertEqual(c.snap(now)["retry"]["peer"], "KK4DIV-1")
        self.assertIsNone(c.snap(now + 200)["retry"])   # nothing dialled for a while: suspicious
        c.held_by = ""
        self.assertIsNone(c.snap(now)["retry"])         # not held: just idle

    def test_scan_flag_unknown_when_rig_row_is_stale(self):
        st = self._state()
        st.rig["flag"], st.rig["t"] = "", time.time() - 60
        self.assertIsNone(st.snapshot()["radios"][0]["scan"])

    def test_vara_call_is_live_not_stopped(self):
        st = self._state()
        st.rig["flag"] = ""                                   # scan stops during any call
        st.cards["p3"].on_connect(time.time(), "WC9P", "in")
        self.assertEqual(st.snapshot()["radios"][0]["state"], "live")

    def test_unlock_is_remembered(self):
        c = lc.Card("p3", "VARA HF", "vara")
        c.interlocked, c.unlocked_t = True, None
        inter = False                                         # same rule as BpqPoller.poll_port
        if c.interlocked and not inter:
            c.unlocked_t = 123.0
        c.interlocked = inter
        self.assertEqual(c.snap(200.0)["unlocked_t"], 123.0)


class ChatAndMesh(unittest.TestCase):
    def test_chat_idle_and_connected(self):
        self.assertEqual(lc.parse_chat_status(CHAT_IDLE), {"sessions": []})
        busy = CHAT_IDLE.replace(">Idle</td><td>&nbsp;&nbsp;</td><td>&nbsp;&nbsp;</td><td>&nbsp;&nbsp;</td>",
                                 ">N8FLA</td><td>N8FLA</td><td>3</td><td>General</td>", 1)
        got = lc.parse_chat_status(busy)["sessions"]
        self.assertEqual(len(got), 1)
        self.assertTrue(got[0].startswith("N8FLA") and "General" in got[0])

    def test_chat_user_through_the_node_counts_as_connected(self):
        # Live capture 2026-11-23 21:44: a MeshCore guest in chat leaves every stream
        # 'Idle' and appears only in the users table.
        page = (CHAT_IDLE + '<div id="users"><table><tbody><tr><th>Callsign</th></tr>'
                '<tr><td>N8FLA</td><td>SFLCHT</td><td>Jason</td><td>General</td><td>12</td>'
                '<td>Delray Beach,FL</td></tr>'
                '<tr><td>K1ABC</td><td>OTHER</td><td>Al</td><td>General</td><td>3</td><td>Far, ST</td></tr>'
                '</tbody></table></div><div id="links"></div>')
        self.assertEqual(lc.parse_chat_status(page, "SFLCHT"), {"sessions": ["N8FLA General"]})
        self.assertEqual(len(lc.parse_chat_status(page)["sessions"]), 2)      # no local node set: everyone
        self.assertEqual(lc.parse_chat_status(CHAT_IDLE, "SFLCHT"), {"sessions": []})

    def test_mesh_messages(self):
        out = {"t": 1.0, "dir": "out", "kind": "dm", "peer": "05df63593866", "name": "N8FLA-TDeck2",
               "ch": None, "text": "*Connected to Live Spots*\nBAND/SPOTS\n80m/154", "acked": True}
        cls, text = lc.mesh_message_line(out)
        self.assertEqual(cls, "tx")
        self.assertEqual(text, "→ N8FLA-TDeck2: *Connected to Live Spots* ⏎ BAND/SPOTS ⏎ 80m/154")
        self.assertIn("(no ack)", lc.mesh_message_line(dict(out, acked=False))[1])
        cls, text = lc.mesh_message_line({"dir": "in", "peer": "abcdef0123", "text": "spots", "ch": 1})
        self.assertEqual((cls, text), ("rx", "← ch1 abcdef01: spots"))
        self.assertIsNone(lc.mesh_message_line({"no": "text"}))
        self.assertIsNone(lc.mesh_message_line("junk"))

    def test_card_order(self):
        st = lc.State()
        for cid, order in (("a", 5), ("b", 1), ("c", 3)):
            c = lc.Card(cid, cid, "vara")
            c.order = order
            st.cards[cid] = c
        self.assertEqual([c["id"] for c in st.snapshot()["cards"]], ["b", "c", "a"])


class RadioAndApps(unittest.TestCase):
    def test_format_dial(self):
        # Values read from the real FT-991A on 2026-11-22.
        self.assertEqual(lc.format_dial("14105000"), "14.105")
        self.assertEqual(lc.format_dial("14106500"), "14.1065")
        self.assertEqual(lc.format_dial("7104000"), "7.104")
        self.assertEqual(lc.format_dial("3596000"), "3.596")
        self.assertEqual(lc.format_dial("10147000"), "10.147")
        self.assertEqual(lc.format_dial("145650000"), "145.650")
        self.assertIsNone(lc.format_dial("RPRT -1"))

    def test_band_of_names_the_band_the_radio_was_on(self):
        # Dials the FT-991A really scans on HF packet (seen 2026-11-23).
        self.assertEqual(lc.band_of("7.104"), "40M")
        self.assertEqual(lc.band_of("14.105"), "20M")
        self.assertEqual(lc.band_of("14.1065"), "20M")
        self.assertEqual(lc.band_of("3.596"), "80M")
        self.assertEqual(lc.band_of("10.147"), "30M")
        self.assertEqual(lc.band_of("145.650"), "2M")
        self.assertEqual(lc.band_of("12.5"), "")
        self.assertEqual(lc.band_of(None), "")

    def test_settle_skips_the_in_between_value(self):
        s = lc.Settle(1.3)
        shown = []
        # 14.1036 held 1.0 s, then 14.105 held 4.4 s, read every 0.5 s (as seen on the real radio).
        reads = [("14.1036", t / 10) for t in range(0, 10, 5)] + [("14.105", t / 10) for t in range(10, 55, 5)]
        for key, t in reads:
            if s.update(key, t):
                shown.append(key)
        self.assertNotIn("14.1036", shown)
        self.assertEqual(shown[0], "14.105")

    def test_bbs_log_lines(self):
        t, cls, text = lc.parse_bpq_app_log_line("261122 05:41:27 >K1AJD-7   FC EM 720_N3FUD 1400 611")
        self.assertEqual((cls, text), ("tx", "to K1AJD-7: FC EM 720_N3FUD 1400 611"))
        self.assertEqual(time.gmtime(t)[:6], (2026, 11, 22, 5, 41, 27))
        self.assertEqual(lc.parse_bpq_app_log_line("261122 05:41:52 <K1AJD-7   FS -")[1], "rx")
        r = lc.parse_bpq_app_log_line("261122 05:42:03 |K1AJD-7   K1AJD-7 Disconnected")
        self.assertEqual((r[1], r[2]), ("", "K1AJD-7 Disconnected"))
        self.assertEqual(lc.parse_bpq_app_log_line("261122 05:00:00 |N8FLA     N8FLA Connected")[1], "ok")
        self.assertEqual(lc.parse_bpq_app_log_line("261122 05:31:58 !          Program Starting")[1], "warn")
        self.assertIsNone(lc.parse_bpq_app_log_line("261121 20:59:37 ?N8FLA     topic_leave user"))
        self.assertIsNone(lc.parse_bpq_app_log_line("junk"))

    def test_connect_log(self):
        day = lc.connect_log_day("ConnectLog_261122.log")
        self.assertEqual(time.gmtime(day)[:3], (2026, 11, 22))
        t, caller, called, mode = lc.parse_connect_line("05:38:16 Call from K1AJD-7 to N4SFL-1 Mode VARA", day)
        self.assertEqual((caller, called, mode), ("K1AJD-7", "N4SFL-1", "VARA"))
        self.assertEqual(t - day, 5 * 3600 + 38 * 60 + 16)
        self.assertIsNone(lc.parse_connect_line("garbage", day))

    def test_count_sessions(self):
        net = ("  Proto  Local Address          Foreign Address        State           PID\n"
               "  TCP    127.0.0.1:7373         0.0.0.0:0              LISTENING       1\n"
               "  TCP    127.0.0.1:7373         127.0.0.1:50000        ESTABLISHED     1\n"
               "  TCP    127.0.0.1:50000        127.0.0.1:7373         ESTABLISHED     2\n"
               "  TCP    127.0.0.1:63050        127.0.0.1:50100        ESTABLISHED     3\n"
               "  TCP    127.0.0.1:63050        127.0.0.1:50101        ESTABLISHED     3\n")
        self.assertEqual(lc.count_sessions(net, [7373, 63050, 7374]), {7373: 1, 63050: 2, 7374: 0})

    def test_radio_view(self):
        st = lc.State()
        st.radios = [{"name": "FT-991A", "ports": [3], "cat": True},
                     {"name": "FT-2980", "ports": [4], "freq": "145.650", "mode": "FM", "note": "n"}]
        c3, c4 = lc.Card("p3", "VARA HF", "vara"), lc.Card("p4", "VARA FM", "vara")
        c3.port, c4.port = 3, 4
        c3.health_label, c4.health_label = "VARA HF", "VARA FM"
        st.cards = {"p3": c3, "p4": c4}
        st.health = {"VARA HF": {"ok": True}, "VARA FM": {"ok": False}}
        st.cat["FT-991A"] = {"freq": "14.105", "mode": "LSB", "bw": "2400", "t": time.time()}
        snap = st.snapshot()
        hf, fm = snap["radios"]
        self.assertEqual((hf["freq"], hf["mode"], hf["src"], hf["state"]), ("14.105", "LSB", "radio", "up"))
        self.assertEqual((fm["freq"], fm["src"], fm["state"]), ("145.650", "config", "down"))
        self.assertIn("VARA FM is not running", fm["why"][0])
        c3.on_connect(time.time(), "WC9P", "in")
        self.assertEqual(st.snapshot()["radios"][0]["state"], "live")
        c3.on_disconnect(time.time())
        c3.on_incoming(time.time())
        self.assertEqual(st.snapshot()["radios"][0]["state"], "ring")
        st.cat["FT-991A"]["t"] -= 60                      # CAT went quiet
        self.assertEqual(st.snapshot()["radios"][0]["state"], "down")

    def test_find_window(self):
        wins = [(1, "Chrome_WidgetWin_1", "N4SFL-8 live console - Edge"),
                (2, "ThunderRT6FormDC", "BPQ VARA HF - VARA HF v4.9.0   N4SFL"),
                (3, "ThunderRT6FormDC", "BPQ VARA FM RMS 145.650 - VARA FM v4.4.0"),
                (4, "CASCADIA_HOSTING_WINDOW_CLASS", "DIREWOLF"),
                (5, "CASCADIA_HOSTING_WINDOW_CLASS", "C:\\Data2G\\data2g-host.exe")]
        self.assertEqual(lc.find_window("BPQ VARA HF", wins)[0], 2)
        self.assertEqual(lc.find_window("BPQ VARA FM", wins)[0], 3)
        self.assertIsNone(lc.find_window("live console", wins))          # never our own tab
        self.assertEqual(lc.find_window("", wins, ["DIREWOLF", "HAMLIB"], "CASCADIA_HOSTING_WINDOW_CLASS")[0], 4)
        self.assertIsNone(lc.find_window("nothing here", wins))

    def test_window_link_restores_a_window_hidden_in_the_tray(self):
        # BPQChat hides its window in the notification area when minimised, so it is
        # not in the visible list; the Chat link must still bring it back.
        calls = []

        class FakeUser32:
            def ShowWindow(self, h, how): calls.append(("show", h, how))

        with mock.patch.object(lc, "list_windows", return_value=[(1, "x", "something else")]), \
             mock.patch.object(lc, "find_hidden_window", return_value=(77, "G8BPQ Chat Server Version 6")), \
             mock.patch.object(lc, "_user32", return_value=(None, None, FakeUser32())), \
             mock.patch.object(lc, "raise_window", return_value=True) as rw:
            ok, msg = lc.focus_action("window:Chat Server", None)
        self.assertTrue(ok)
        self.assertIn("restored", msg)
        self.assertEqual(calls, [("show", 77, 9)])
        rw.assert_called_once_with(77)
        with mock.patch.object(lc, "list_windows", return_value=[]), \
             mock.patch.object(lc, "find_hidden_window", return_value=None):
            ok, msg = lc.focus_action("window:Chat Server", None)
        self.assertFalse(ok)


class AgwFrames(unittest.TestCase):
    def test_header_roundtrip(self):
        raw = lc.agw_header("m")
        self.assertEqual(len(raw), 36)
        self.assertEqual(lc.parse_agw_header(raw), (0, "m", "", "", 0))

    def test_monitor_text(self):
        f = lc.parse_agw_monitor(b" 1:Fm K4PKT-1 To PB Via WIDE1-1 <UI pid=F0 Len=12 >[04:37:56]\rhello there\r\0")
        self.assertEqual((f["src"], f["dst"], f["via"]), ("K4PKT-1", "PB", "WIDE1-1"))
        self.assertEqual(f["payload"], "hello there")
        f = lc.parse_agw_monitor(b" 2:Fm WB4MOZ-3 To N4SFL-8 <SABM P>[12:00:01]\r")
        self.assertEqual((f["src"], f["dst"], f["via"], f["payload"]), ("WB4MOZ-3", "N4SFL-8", "", ""))
        self.assertEqual(lc.parse_agw_monitor(b"not a frame")["payload"], "not a frame")


class Mesh(unittest.TestCase):
    def test_lines(self):
        r = lc.parse_meshcore_line("2026-11-21 23:28:01,734 INFO [N8FLA GAT Mobile] <- 'Offgridai' via b730619cceb0")
        self.assertEqual(r[1], "rx")
        r = lc.parse_meshcore_line("2026-11-21 23:28:07,336 INFO [N8FLA GAT Mobile] node session open as N8FLA")
        self.assertEqual(r[3], ("open", "N8FLA GAT Mobile", "N8FLA"))
        r = lc.parse_meshcore_line("2026-11-21 23:38:20,340 INFO [N8FLA GAT Mobile] idle 600s, closing")
        self.assertEqual(r[3], ("close", "N8FLA GAT Mobile"))
        r = lc.parse_meshcore_line("2026-11-21 23:04:39,510 ERROR DM to b73 not acknowledged: 'x'")
        self.assertEqual(r[1], "err")
        self.assertIsNone(lc.parse_meshcore_line("Traceback (most recent call last):"))


class TailCapped(unittest.TestCase):
    def test_new_lines_arrive_after_the_program_trims_its_log(self):
        import tempfile, os
        d = tempfile.mkdtemp()
        p = os.path.join(d, "cap.log")
        NL = chr(10)
        lines = ["line %04d some text here" % i for i in range(60)]
        open(p, "w", newline="").write(NL.join(lines) + NL)
        tl = lc.Tail(p)
        first, _ = tl.read()
        self.assertEqual(first[-1], lines[-1])
        # The program drops the 5 oldest lines and appends 5 new ones: same size.
        new = ["line %04d some text here" % i for i in range(60, 65)]
        open(p, "w", newline="").write(NL.join(lines[5:] + new) + NL)
        self.assertEqual(os.path.getsize(p), sum(len(x) + 1 for x in lines))
        got, _ = tl.read()
        self.assertEqual(got, new)
        self.assertEqual(tl.read()[0], [])
        with open(p, "a", newline="") as f:             # ordinary append still works
            f.write("tail one" + NL)
        self.assertEqual(tl.read()[0], ["tail one"])


class PortChecks(unittest.TestCase):
    NETSTAT = chr(10).join([
        "  TCP    0.0.0.0:8000           0.0.0.0:0              LISTENING       43848",
        "  TCP    127.0.0.1:8300         127.0.0.1:54893        ESTABLISHED     40876",
        "  TCP    127.0.0.1:54893        127.0.0.1:8300         ESTABLISHED     89892",
        "  TCP    10.0.0.5:5000          52.1.1.1:443           ESTABLISHED     1"])

    def test_listening_or_connected_to_a_local_client(self):
        ports = lc.listening_ports(self.NETSTAT)
        self.assertIn(8000, ports)
        self.assertIn(8300, ports)       # VARA: connected, no longer listening
        self.assertNotIn(5000, ports)    # an outside connection is not a service
        self.assertNotIn(8302, ports)

    def test_running_but_silent_program_is_reported_down(self):
        card = lc.Card("p3", "VARA HF", "vara")
        card.health_label = "VARA HF"
        why = card.down_reasons({"VARA HF": False}, {"VARA HF": "VARA HF is running but not answering on port 8300"})
        self.assertEqual(why, ["VARA HF is running but not answering on port 8300"])
        self.assertEqual(card.down_reasons({"VARA HF": False}), ["VARA HF is not running"])


class MeshUsers(unittest.TestCase):
    LOG = [
        "2026-11-22 20:41:13,016 INFO [GUEST5E7579] <- 'HI ' via 5e75790a941a (guest)",
        "2026-11-22 20:41:41,127 INFO [GUEST5E7579] app RPTSRCH open as GUEST5E7579",
        "2026-11-22 20:45:24,980 INFO [N8FLA-TDeck2] <- 'Hi' via 05df63593866",
        "2026-11-22 20:45:30,515 INFO [N8FLA-TDeck2] node session open as N8FLA",
        "2026-11-22 20:45:42,762 INFO [GUEST5E7579] -> 121 chars (5e75790a941a)",
    ]

    def follower(self):
        st = lc.State()
        card = lc.Card("t-meshcore-bridge", "MeshCore bridge", "tail")
        st.cards[card.id] = card
        f = lc.MeshFollower(st, card, "nonexistent.log")
        for ln in self.LOG:
            f.apply(ln)
        return st, card

    def test_guest_and_callsign_shown_and_card_goes_live(self):
        st, card = self.follower()
        now = lc.parse_meshcore_line(self.LOG[-1])[0] + 5
        users = st.mesh_users(now)
        self.assertEqual(sorted(u["label"] for u in users), ["Guest", "N8FLA"])
        self.assertEqual(sum(u["guest"] for u in users), 1)
        snap = card.snap(now)
        self.assertEqual(snap["state"], "connected")
        self.assertEqual(len(snap["mesh_users"]), 2)

    def test_idle_close_and_timeout_end_the_session(self):
        st, card = self.follower()
        f = lc.MeshFollower(st, card, "nonexistent.log")
        f.apply("2026-11-22 20:46:00,000 INFO [dm:5e75790a941a] idle 600s, closing")
        now = lc.parse_meshcore_line(self.LOG[-1])[0] + 5
        self.assertEqual([u["label"] for u in st.mesh_users(now)], ["N8FLA"])
        later = now + lc.MESH_IDLE_S + 1
        self.assertEqual(st.mesh_users(later), [])
        snap = card.snap(later)
        self.assertEqual(snap["state"], "idle")
        self.assertEqual(snap["last_session"]["peer"], "N8FLA")


def make_vara():
    st = lc.State()
    st.own_base = "N4SFL"
    c = lc.Card("p3", "VARA HF", "vara")
    c.port = 3
    st.cards["p3"] = c
    return st, c


class CallStateMachine(unittest.TestCase):
    def test_incoming_then_connected_then_done(self):
        st, c = make_vara()
        lc.apply_vara_lines(c, ["2026-11-22 02:11:52    Incoming connection..."], False)
        self.assertEqual(c.state, "incoming")
        lc.apply_vara_lines(c, ["2026-11-22 02:12:04    WC9P connected  VARA HF v4.9.0"], False)
        self.assertEqual((c.state, c.session["peer"], c.session["direction"]), ("connected", "WC9P", "in"))
        # BPQ's own record of the same call must not start a second session.
        lc.apply_driver_lines(st, c, [(1e9, "CONNECTED WC9P N4SFL-1 500")], False)
        self.assertEqual(c.session["bw"], "500")
        self.assertEqual(c.session["peer"], "WC9P")
        lc.apply_vara_lines(c, ["2026-11-22 02:15:17    WC9P Average S/N: -5.3 dB",
                                "2026-11-22 02:15:17    Disconnected      TX: 150 Bytes (Max: 18 bps)   "
                                "RX: 77 Bytes (Max: 88 bps)   Session Time: 03:13"], False)
        self.assertEqual(c.state, "idle")
        self.assertEqual((c.last_session["peer"], c.last_session["dur"], c.last_session["avg_sn"]),
                         ("WC9P", "03:13", -5.3))
        self.assertEqual((c.last_session["tx"], c.last_session["rx"]), (150, 77))

    def test_outgoing_call(self):
        st, c = make_vara()
        lc.apply_vara_lines(c, ["2026-11-22 01:52:24    Connecting to WC9P... 11/15",
                                "2026-11-22 01:52:26    Connecting to WC9P... 12/15"], False)
        self.assertEqual((c.state, c.calling["attempt"]), ("calling", 12))
        self.assertEqual(sum(1 for e in c.feed if e["text"].startswith("Calling")), 1)   # one updating line
        lc.apply_driver_lines(st, c, [(1e9, "CONNECTED N4SFL-1 WC9P 500")], False)
        self.assertEqual((c.state, c.session["peer"], c.session["direction"]), ("connected", "WC9P", "out"))

    def test_driver_only_card_like_data2g(self):
        st, c = make_vara()                     # no VARA log: driver lines drive the state
        lc.apply_driver_lines(st, c, [(1000.0, "PENDING")], False)
        self.assertEqual(c.state, "incoming")
        lc.apply_driver_lines(st, c, [(1001.0, "CONNECTED N3MEL-2 N4SFL-8 500")], False)
        self.assertEqual((c.state, c.session["peer"]), ("connected", "N3MEL-2"))
        lc.apply_driver_lines(st, c, [(1060.0, "DISCONNECTED")], False)
        self.assertEqual((c.state, c.last_session["peer"]), ("idle", "N3MEL-2"))

    def test_cancelpending_clears_incoming(self):
        st, c = make_vara()
        lc.apply_driver_lines(st, c, [(1000.0, "PENDING"), (1004.0, "CANCELPENDING")], False)
        self.assertEqual(c.state, "idle")

    def test_replay_does_not_ring(self):
        st, c = make_vara()
        lc.apply_driver_lines(st, c, [(1000.0, "PENDING")], True)       # history, not live
        self.assertEqual(c.state, "idle")

    def test_incoming_expires(self):
        st, c = make_vara()
        c.on_incoming(1000.0)
        c.expire(1000.0 + lc.INCOMING_EXPIRY + 1)
        self.assertEqual(c.state, "idle")

    def test_throughput_and_hist(self):
        st, c = make_vara()
        c.on_connect(1000.0, "WC9P", "in")
        c.traffic, c.sn = (0, 0, 0), 4.0
        c.sample(1000.0)
        c.traffic = (500, 500, 0)
        c.sample(1004.0)                        # 1000 bytes over 4 s = 2000 bps
        self.assertEqual(c.rate_bps, 2000)
        self.assertEqual(len(c.hist), 2)
        c.on_disconnect(1010.0)
        self.assertEqual(c.rate_bps, 0)

    def test_disconnect_without_session_is_safe(self):
        st, c = make_vara()
        c.on_disconnect(1000.0, {"tx": 1, "rx": 2, "dur": "00:01"})
        self.assertEqual(c.state, "idle")

    def test_snapshot_is_json(self):
        import json
        st, c = make_vara()
        c.on_connect(1000.0, "WC9P", "in")
        json.dumps(st.snapshot())


class TailFollow(unittest.TestCase):
    def test_tail(self):
        import os, tempfile
        with tempfile.TemporaryDirectory() as d:
            p = os.path.join(d, "x.log")
            with open(p, "wb") as f:
                f.write(b"one\ntwo\n")
            t = lc.Tail(p)
            self.assertEqual(t.read(), (["one", "two"], True))
            with open(p, "ab") as f:
                f.write(b"thr")
            self.assertEqual(t.read()[0], [])                # partial line held back
            with open(p, "ab") as f:
                f.write(b"ee\nfour\n")
            self.assertEqual(t.read()[0], ["three", "four"])
            with open(p, "wb") as f:
                f.write(b"new\n")                            # truncated / rotated
            self.assertEqual(t.read()[0], ["new"])


class PacketHistory(unittest.TestCase):
    """2026-11-22: the packet boxes emptied on every restart of the console."""

    def test_feed_survives_a_restart(self):
        import os, tempfile
        with tempfile.TemporaryDirectory() as d:
            p = os.path.join(d, "feed_p1.jsonl")
            a = lc.Card("p1", "VHF packet", "packet")
            a.history = lc.FeedHistory(p)
            now = time.time()
            a.add_feed(now - 120, "rx", "K1AJD > APRS  hello")
            a.add_feed(now - 60, "tx", "N4SFL-8 > BEACON  id")
            b = lc.Card("p1", "VHF packet", "packet")          # the restarted console
            b.history = lc.FeedHistory(p)
            b.feed.extend(b.history.load())
            self.assertEqual([e["text"] for e in b.feed], ["K1AJD > APRS  hello", "N4SFL-8 > BEACON  id"])
            self.assertEqual(len(b.snap(now)["feed"]), 2)
            b.add_feed(now, "rx", "third")
            with open(p, encoding="utf-8") as f:
                self.assertEqual(len(f.readlines()), 3)         # loading did not write the old ones twice

    def test_old_and_broken_lines_are_dropped(self):
        import json, os, tempfile
        with tempfile.TemporaryDirectory() as d:
            p = os.path.join(d, "f.jsonl")
            now = time.time()
            with open(p, "w", encoding="utf-8") as f:
                f.write(json.dumps({"t": now - 9 * 86400, "cls": "rx", "text": "too old"}) + "\n")
                f.write(json.dumps({"t": now - 5, "cls": "rx", "text": "fresh"}) + "\n")
                f.write('{"t": 1, "cl')                          # half-written last line
            h = lc.FeedHistory(p)
            self.assertEqual([e["text"] for e in h.load(now)], ["fresh"])
            with open(p, encoding="utf-8") as f:
                self.assertEqual(len(f.readlines()), 1)          # trimmed on disk too

    def test_only_the_last_300_are_kept(self):
        import os, tempfile
        with tempfile.TemporaryDirectory() as d:
            h = lc.FeedHistory(os.path.join(d, "f.jsonl"), keep=3)
            now = time.time()
            for i in range(5):
                h.save({"t": now - 10 + i, "cls": "rx", "text": f"f{i}"})
            self.assertEqual([e["text"] for e in h.load(now)], ["f2", "f3", "f4"])

    def test_unwritable_folder_does_not_raise(self):
        h = lc.FeedHistory("Z:\\no such drive\\f.jsonl")
        h.save({"t": time.time(), "cls": "", "text": "x"})       # logged, not raised
        self.assertEqual(h.load(), [])


class BeaconLabel(unittest.TestCase):
    BEACONS = {"N8FLA-12": "GrayBAT Beacon"}

    def at(self, hms):
        day = lc.connect_log_day("ConnectLog_261122.log")
        h, m, s = (int(x) for x in hms.split(":"))
        return day + h * 3600 + m * 60 + s

    def test_on_the_half_hour_to_the_second(self):
        for hms in ("06:00:00", "06:30:00", "14:30:00", "23:00:00"):
            self.assertEqual(lc.beacon_label(self.at(hms), "N8FLA-12", self.BEACONS), "GrayBAT Beacon", hms)

    def test_a_person_with_the_same_call_is_not_a_beacon(self):
        # Real manual logins from the ConnectLog of 2026-11-22.
        for hms in ("12:46:59", "16:09:14", "13:22:44", "14:29:59", "14:30:01"):
            self.assertEqual(lc.beacon_label(self.at(hms), "N8FLA-12", self.BEACONS), "", hms)

    def test_other_callsigns_are_never_a_beacon(self):
        self.assertEqual(lc.beacon_label(self.at("06:00:00"), "K1AJD-7", self.BEACONS), "")
        self.assertEqual(lc.beacon_label(self.at("06:00:00"), "n8fla-12", self.BEACONS), "GrayBAT Beacon")
        self.assertEqual(lc.beacon_label(self.at("06:00:00"), "N8FLA-12", {}), "")

    def test_connections_feed_shows_the_label(self):
        import types
        st = lc.State()
        st.beacons = self.BEACONS
        st.call_names = {"N4SFL-8": "Node"}
        card = lc.Card("t-connections", "Connections", "tail")
        fol = types.SimpleNamespace(state=st, card=card, cur=__import__("pathlib").Path("ConnectLog_261122.log"))
        lc.handle_connect_log(fol, "06:30:00 Call from N8FLA-12 to N4SFL-8 Mode TELNET", False)
        self.assertNotIn("Node", st.app_last)               # a beacon is not someone using the node
        lc.handle_connect_log(fol, "06:34:12 Call from N8FLA-12 to N4SFL-8 Mode TELNET", False)
        self.assertEqual([e["text"] for e in card.feed],
                         ["GrayBAT Beacon", "N8FLA-12 \u2192 Node (TELNET)"])
        self.assertEqual(st.app_last["Node"]["who"], "N8FLA-12")


class LateVaraLog(unittest.TestCase):
    """2026-11-22 22:48: a live call to N5MDT-4 while the VARA HF box still showed
    'Disconnected' as its newest line. VARA writes its log in batches (the
    connect lines of 22:43 only appeared after the call ended at 22:46)."""

    def setup_card(self):
        st = lc.State()
        st.own_base = "N4SFL"
        card = lc.Card("p3", "VARA HF", "vara")
        card.has_vara_log = True
        return st, card

    def texts(self, card):
        return [e["text"] for e in card.feed]

    def test_live_connect_shows_before_vara_writes_its_log(self):
        st, card = self.setup_card()
        now = time.time()
        card.add_feed(now - 300, "", "Disconnected: sent 0 B, received 0 B, 00:00")      # the call before
        lc.apply_driver_lines(st, card, [(now, "CONNECTED N4SFL-1 N5MDT-4 500")], replay=False)
        self.assertEqual(card.state, "connected")
        self.assertEqual(self.texts(card)[-1], "Connected to N5MDT-4 (500)")

    def test_varas_own_lines_replace_the_stand_in_and_fall_in_time_order(self):
        st, card = self.setup_card()
        base = calendar.timegm((2026, 11, 23, 3, 48, 0))
        card.add_feed(base - 60, "", "Disconnected: sent 0 B, received 0 B, 00:00")
        lc.apply_driver_lines(st, card, [(base + 20, "CONNECTED N4SFL-1 N5MDT-4 500")], replay=False)
        # VARA flushes its log when the call ends: calls, connect, then disconnect.
        lc.apply_vara_lines(card, [
            "2026-11-23 03:47:52    Connecting to N5MDT-4... 2/15",
            "2026-11-23 03:48:09    Connecting to N5MDT-4... 8/15",
            "2026-11-23 03:48:17    Connected to N5MDT-4  VARA HF v4.9.0",
        ], replay=False)
        t = self.texts(card)
        self.assertEqual(sum("Connected to N5MDT-4" in x for x in t), 0)    # stand-in replaced, not doubled
        self.assertEqual(sum("N5MDT-4 connected" in x for x in t), 1)
        self.assertEqual(t[-1], "N5MDT-4 connected (VARA HF v4.9.0)")       # newest last
        self.assertEqual([e["t"] for e in card.feed], sorted(e["t"] for e in card.feed))
        self.assertEqual(card.state, "connected")

    def test_stand_in_for_the_disconnect_is_replaced_too(self):
        st, card = self.setup_card()
        base = calendar.timegm((2026, 11, 23, 3, 49, 0))
        lc.apply_driver_lines(st, card, [(base - 90, "CONNECTED N4SFL-1 N5MDT-4 500")], replay=False)
        lc.apply_driver_lines(st, card, [(base, "DISCONNECTED")], replay=False)
        self.assertIn("Disconnected from N5MDT-4", self.texts(card)[-1])
        lc.apply_vara_lines(card, [
            "2026-11-23 03:49:56    Disconnected      TX: 108 Bytes (Max: 61 bps)   RX: 72 Bytes (Max: 41 bps)   Session Time: 01:39"],
            replay=False)
        self.assertEqual(sum(x.startswith("Disconnected") for x in self.texts(card)), 1)
        self.assertIn("sent 108 B", self.texts(card)[-1])

    def test_replay_adds_no_stand_ins(self):
        st, card = self.setup_card()
        lc.apply_driver_lines(st, card, [(time.time() - 600, "CONNECTED K1AJD-7 N4SFL-1 500")], replay=True)
        self.assertEqual(len(card.feed), 0)

    def test_out_of_order_line_is_filed_by_time_and_a_full_feed_stays_bounded(self):
        c = lc.Card("x", "x", "tail")
        for t in (10, 20, 30):
            c.add_feed(t, "", f"at {t}")
        c.add_feed(25, "", "late 25")
        self.assertEqual([e["text"] for e in c.feed], ["at 10", "at 20", "late 25", "at 30"])
        small = lc.Card("y", "y", "tail")
        small.feed = __import__("collections").deque(maxlen=3)
        for t in (10, 20, 30):
            small.add_feed(t, "", f"at {t}")
        small.add_feed(5, "", "ancient")                      # older than everything kept: dropped
        small.add_feed(25, "", "late 25")
        self.assertEqual([e["text"] for e in small.feed], ["at 20", "late 25", "at 30"])


class GatewayFilter(unittest.TestCase):
    def test_what_counts_as_gateway(self):
        dm_in = {"kind": "dm", "dir": "in", "text": "x"}
        dm_out = {"kind": "dm", "dir": "out", "text": "x"}
        chat_ch2 = {"kind": "chan", "dir": "in", "ch": 2, "text": "Ping"}
        chat_ch0 = {"kind": "chan", "dir": "in", "ch": 0, "text": "gm"}
        bridge_ch1 = {"kind": "chan", "dir": "out", "ch": 1, "via": "bridge", "text": "Welcome"}
        user_ch1 = {"kind": "chan", "dir": "in", "ch": 1, "name": "N8FLA-TDeck2", "text": "BBS"}
        self.assertTrue(lc.mesh_is_gateway(dm_in, 1) and lc.mesh_is_gateway(dm_out, 1))
        self.assertFalse(lc.mesh_is_gateway(chat_ch2, 1))
        self.assertFalse(lc.mesh_is_gateway(chat_ch0, 1))
        self.assertTrue(lc.mesh_is_gateway(bridge_ch1, 1))
        self.assertTrue(lc.mesh_is_gateway(user_ch1, 1))
        self.assertFalse(lc.mesh_is_gateway(bridge_ch1, None))   # no gateway channel configured

    def test_flag_reaches_the_page_only_when_false(self):
        c = lc.Card("t-m", "MeshCore bridge", "tail")
        c.add_feed(1.0, "rx", "\u2190 ch2 Suteny0r-GAT: Ping", gw=False)
        c.add_feed(2.0, "tx", "\u2192 N8FLA-TDeck2: hi", gw=True)
        c.add_feed(3.0, "err", "DM to x not acknowledged")
        feed = c.snap(5.0)["feed"]
        self.assertEqual([f.get("gw") for f in feed], [False, None, None])


class MailForward(unittest.TestCase):
    DETAILS = "<h3>Forwarding Config for {c} - {n} Messages Queued</h3>"

    def fake_post(self, log, details_for=None):
        def post(url, body, timeout=4):
            log.append((url.split("/Mail/")[1].split("?")[0], body))
            if "FwdDetails" in url:
                c = (details_for or {}).get(body, body)
                return self.DETAILS.format(c=c, n=1)
            return "<html>ok</html>"
        return post

    def test_selects_the_partner_then_starts(self):
        log = []
        ok, msg = lc.start_forwarding("http://x", "M1", "K1AJD", self.fake_post(log))
        self.assertTrue(ok)
        self.assertEqual(log, [("FwdDetails", "K1AJD"), ("FWDSave", "StartForward")])

    def test_wrong_partner_in_the_reply_starts_nothing(self):
        log = []
        ok, msg = lc.start_forwarding("http://x", "M1", "K1AJD", self.fake_post(log, {"K1AJD": "WC9P"}))
        self.assertFalse(ok)
        self.assertEqual([x[0] for x in log], ["FwdDetails"])        # never pressed Start

    def state(self):
        st = lc.State()
        st.mail_queue = [{"call": "N5MDT", "n": 2}, {"call": "K1AJD", "n": 1}]
        st.mail_tok, st.bpq_url = "M1", "http://x"
        return st

    def test_one_station(self):
        st, log = self.state(), []
        ok, msg, started, failed = st.forward_mail("k1ajd", self.fake_post(log))
        self.assertEqual((ok, started, failed), (True, ["K1AJD"], []))
        self.assertEqual(log, [("FwdDetails", "K1AJD"), ("FWDSave", "StartForward")])

    def test_all_stations_with_mail(self):
        st, log = self.state(), []
        ok, msg, started, failed = st.forward_mail(None, self.fake_post(log))
        self.assertEqual(started, ["N5MDT", "K1AJD"])
        self.assertEqual([b for u, b in log if u == "FwdDetails"], ["N5MDT", "K1AJD"])
        self.assertEqual(sum(1 for u, b in log if u == "FWDSave"), 2)

    def test_a_station_without_mail_is_refused(self):
        st, log = self.state(), []
        ok, msg, started, failed = st.forward_mail("WC9P", self.fake_post(log))
        self.assertFalse(ok)
        self.assertEqual(log, [])                                    # nothing was sent to BPQMail
        st.mail_queue = []
        self.assertFalse(st.forward_mail(None, self.fake_post(log))[0])

    def test_one_failure_does_not_stop_the_rest(self):
        st = self.state()
        def post(url, body, timeout=4):
            if "FwdDetails" in url and body == "N5MDT":
                raise OSError("timed out")
            return self.DETAILS.format(c=body, n=1) if "FwdDetails" in url else "ok"
        ok, msg, started, failed = st.forward_mail(None, post)
        self.assertEqual((ok, started, failed), (False, ["K1AJD"], ["N5MDT"]))

    def test_no_token_yet(self):
        st = self.state()
        st.mail_tok = ""
        self.assertFalse(st.forward_mail("K1AJD", self.fake_post([]))[0])


class Popovers(unittest.TestCase):
    ORIGINS = ("http://127.0.0.1:5998", "http://localhost:5998")

    def test_frame_headers(self):
        self.assertTrue(lc.frame_allowed({}, self.ORIGINS))                       # Dashboard, GrayBAT: no header
        self.assertFalse(lc.frame_allowed({"X-Frame-Options": "DENY"}, self.ORIGINS))
        self.assertFalse(lc.frame_allowed({"X-Frame-Options": "SAMEORIGIN"}, self.ORIGINS))
        self.assertFalse(lc.frame_allowed({"Content-Security-Policy": "frame-ancestors 'none'"}, self.ORIGINS))
        csp = "frame-ancestors http://127.0.0.1:5998 http://localhost:5998"
        self.assertTrue(lc.frame_allowed({"Content-Security-Policy": csp}, self.ORIGINS))
        only_one = {"Content-Security-Policy": "frame-ancestors http://127.0.0.1:5998"}
        self.assertFalse(lc.frame_allowed(only_one, self.ORIGINS))                # page also opened as localhost

    def test_console_line_colours(self):
        self.assertEqual(lc.classify_console_line("Bad config record RADIO 1"), "warn")
        self.assertEqual(lc.classify_console_line("Port description too long - Truncated"), "warn")
        self.assertEqual(lc.classify_console_line("Connected to VARA TNC Port 3"), "ok")
        self.assertEqual(lc.classify_console_line("Initialising Port 04     VARA Host 127.0.0.1 8302"), "rx")
        self.assertEqual(lc.classify_console_line("Copyright (C) 2001-2025 John Wiseman G8BPQ"), "")

    def test_output_log_lines(self):
        rows = lc.parse_output_lines(["2026-11-22 23:00:01\t[MQTT] Connected rc=0\n", "\n",
                                      "plain line with no stamp\n"])
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0]["text"], "[MQTT] Connected rc=0")
        self.assertEqual(time.strftime("%H:%M:%S", time.localtime(rows[0]["t"])), "23:00:01")
        self.assertIsNone(rows[1]["t"])

    def test_output_log_missing_and_tail(self):
        import tempfile
        from pathlib import Path
        with tempfile.TemporaryDirectory() as d:
            rows, note = lc.read_app_output(Path(d) / "nope.log")
            self.assertEqual(rows, [])
            self.assertIn("No output copy yet", note)
            p = Path(d) / "a.log"
            p.write_text("".join(f"2026-11-22 23:00:{i % 60:02d}\tline {i}\n" for i in range(400)), encoding="utf-8")
            rows, note = lc.read_app_output(p, max_lines=5)
            self.assertEqual([r["text"] for r in rows], [f"line {i}" for i in range(395, 400)])

    def test_log_names_follow_app_names(self):
        import os
        from unittest import mock
        with mock.patch.dict(os.environ, {"LOCALAPPDATA": r"C:\x"}):
            self.assertEqual(lc.app_log_path("Repeater search").name, "repeater-search.log")   # tee_run.py name
            self.assertEqual(lc.app_log_path("OffgridAI").name, "offgridai.log")

    def test_clicks_open_a_popover_only_when_it_can(self):
        st = lc.State()
        st.focus_links = {"GrayBAT": "url:http://127.0.0.1:8082", "OpenAI app": "wt:OPENAI",
                          "MeshCore bridge": "wt:MESHCORE", "Mail": "window:Mail Server"}
        st.popovers = {"GrayBAT": "frame:http://127.0.0.1:8082", "OpenAI app": "app:OpenAI",
                       "MeshCore bridge": "frame:http://127.0.0.1:8091", "BPQ32": "console"}
        st.frame_ok = {"http://127.0.0.1:8082": True, "http://127.0.0.1:8091": False}
        go = st.go_view()
        self.assertEqual(go["GrayBAT"]["pop"], {"type": "frame", "src": "http://127.0.0.1:8082"})
        self.assertEqual(go["OpenAI app"]["pop"], {"type": "app"})
        self.assertNotIn("pop", go["MeshCore bridge"])         # bridge page refuses framing: old click kept
        self.assertNotIn("pop", go["Mail"])
        self.assertNotIn("BPQ32", go)                          # no [links] entry, so no popover
        self.assertIsNone(st.panel("Mail"))

    EVENTS = [
        {"t": 1, "sid": "", "ev": "start", "pid": 10},
        {"t": 100, "sid": "10-1", "ev": "open"},
        {"t": 100, "sid": "10-1", "ev": "in", "text": "N8FLA\r\n"},
        {"t": 100, "sid": "10-1", "ev": "who", "who": "N8FLA"},
        {"t": 101, "sid": "10-1", "ev": "out", "text": "Weather...\r\n> "},
        {"t": 105, "sid": "10-1", "ev": "in", "text": "48hr\r\n"},
        {"t": 110, "sid": "10-2", "ev": "open"},
        {"t": 110, "sid": "10-2", "ev": "in", "text": "K1AJD\r\n"},
        {"t": 110, "sid": "10-2", "ev": "who", "who": "K1AJD"},
        {"t": 120, "sid": "10-2", "ev": "close"},
    ]

    def test_sessions_live_first_callsign_line_dropped(self):
        s = lc.build_sessions(self.EVENTS, now=130, live_count=1)
        self.assertEqual([x["sid"] for x in s], ["10-1", "10-2"])         # live first, then ended
        self.assertIsNone(s[0]["end"])
        self.assertEqual(s[1]["end"], 120)
        self.assertEqual([m["text"] for m in s[0]["msgs"]], ["Weather...\r\n> ", "48hr\r\n"])   # callsign not a command
        self.assertEqual(s[0]["n_in"], 1)

    def test_session_ends_when_app_restarted_or_nothing_connected(self):
        restarted = self.EVENTS + [{"t": 200, "sid": "", "ev": "start", "pid": 11}]
        self.assertEqual({x["sid"]: x["end"] is not None for x in lc.build_sessions(restarted, 210, 1)},
                         {"10-1": True, "10-2": True})                    # new process: old call cannot be open
        quiet = lc.build_sessions(self.EVENTS, now=500, live_count=0)       # BPQ shows no connection, 30 s silent
        self.assertTrue(all(x["end"] is not None for x in quiet))
        still = lc.build_sessions(self.EVENTS, now=500, live_count=1)       # a connection is open: keep it live
        self.assertIsNone(still[0]["end"])

    def test_messages_for_display(self):
        out = lc.shape_messages([{"t": 1, "d": "out", "text": "a\r\nb\r> "}, {"t": 2, "d": "in", "text": "wx\r\n"},
                                 {"t": 3, "d": "in", "text": "\r\n"}])
        self.assertEqual([m["text"] for m in out], ["a\nb\n> ", "wx"])    # CR/CRLF -> newline; empty input dropped

    def test_conversation_log_read(self):
        import tempfile
        from pathlib import Path
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / "wx.jsonl"
            p.write_text('{"t": 1, "sid": "1-1", "ev": "open"}\nnot json\n{"t": 2, "sid": "1-1", "ev": "in", "text": "x"}\n{"t": 3, "si',
                         encoding="utf-8")
            events, err = lc.read_session_events(p)
            self.assertEqual([e["ev"] for e in events], ["open", "in"])    # junk and a half-written last line skipped
            self.assertEqual(lc.read_session_events(Path(d) / "none.jsonl"), ([], ""))

    def test_panel_lists_users_and_picks_conversation(self):
        import json, os, tempfile
        from unittest import mock
        with tempfile.TemporaryDirectory() as d, mock.patch.dict(os.environ, {"LOCALAPPDATA": d}):
            p = lc.session_log_path("WX")
            p.parent.mkdir(parents=True)
            p.write_text("".join(json.dumps(e) + "\n" for e in self.EVENTS), encoding="utf-8")
            st = lc.State()
            st.apps = [{"name": "WX", "call": "N4SFL-18", "port": 63051, "health": "", "link": "WX app"}]
            st.popovers = {"WX app": "app:WX"}
            st.app_sessions = {"WX": 1}
            data = st.panel("WX app")
            self.assertEqual([s["who"] for s in data["sessions"]], ["N8FLA", "K1AJD"])
            self.assertEqual(data["sel"], "10-1")                          # first live user
            self.assertEqual(data["msgs"][-1]["text"], "48hr")
            other = st.panel("WX app", "10-2")
            self.assertEqual(other["sel"], "10-2")
            self.assertEqual(other["msgs"], [])

    def test_app_panel(self):
        st = lc.State()
        st.apps = [{"name": "OpenAI", "call": "N4SFL-16", "port": 7373, "health": "", "link": "OpenAI app"}]
        st.popovers = {"OpenAI app": "app:OpenAI"}
        conn = lc.Card("t-connections", "Connections", "tail")
        conn.role = "connections"
        conn.add_feed(100.0, "rx", "N8FLA \u2192 OpenAI (telnet)")
        conn.add_feed(101.0, "rx", "N8FLA \u2192 WX (telnet)")
        conn.add_feed(102.0, "ok", "OpenAI session opened by N8FLA (node)")
        st.cards[conn.id] = conn
        p = st.panel("OpenAI app")
        self.assertEqual([e["text"] for e in p["activity"]],
                         ["N8FLA \u2192 OpenAI (telnet)", "OpenAI session opened by N8FLA (node)"])
        self.assertEqual(p["port"], 7373)
        self.assertEqual(p["app"]["call"], "N4SFL-16")


if __name__ == "__main__":
    unittest.main()


class RestartIcon(unittest.TestCase):
    """The restart icon: only configured items, never a command built from the page."""

    def setUp(self):
        import configparser
        self.cfg = configparser.ConfigParser(interpolation=None)
        self.cfg.optionxform = str
        self.cfg.read_dict({"scripts": {"SPOTS app": "bpq_spots.py"},
                            "processes": {"Direwolf": "direwolf.exe", "Mail": "BPQMail.exe"},
                            "restart": {"SPOTS app": "spots", "Direwolf": "direwolf"}})
        lc.RESTARTABLE.clear()
        lc.RESTARTABLE.update({"SPOTS app": "spots", "Direwolf": "direwolf"})
        lc._restart_last.clear()

    def tearDown(self):
        lc.RESTARTABLE.clear()
        lc._restart_last.clear()

    def test_unlisted_item_is_refused(self):
        ok, msg = lc.restart_item("Mail", self.cfg)
        self.assertFalse(ok)
        ok, msg = lc.restart_item("anything; calc.exe", self.cfg)
        self.assertFalse(ok)

    def test_repeat_within_gap_is_refused(self):
        lc._restart_last["SPOTS app"] = time.time()
        ok, msg = lc.restart_item("SPOTS app", self.cfg)
        self.assertFalse(ok)
        self.assertIn("moment ago", msg)

    def test_card_and_app_carry_the_label(self):
        c = lc.Card("p1", "VHF packet", "packet")
        c.health_label = "Direwolf"
        self.assertEqual(c.snap(time.time())["rs"], "Direwolf")
        c.health_label = "Mail"
        self.assertEqual(c.snap(time.time())["rs"], "")

    def test_tab_scripts_loop_on_the_flag(self):
        from pathlib import Path
        launch = Path(__file__).resolve().parents[1] / "BPQ-Node" / "Launch"
        for key in lc.RESTARTABLE.values():
            text = (launch / ("tab_%s.bat" % key)).read_text(encoding="utf-8")
            self.assertIn(":RUNAPP", text)
            self.assertIn(str(lc.restart_flag_dir() / (key + ".flag")).lower(), text.lower())   # script and console agree on the path


class CallerFromFirstLine(unittest.TestCase):
    """BPQ sends the caller's call as the first line to an app; apps that do not log a
    'who' event (OffgridAI, OpenAI) still get the call as the session's name."""

    EV = [
        {"t": 1, "sid": "9-1", "ev": "open"},
        {"t": 1, "sid": "9-1", "ev": "out", "text": "Welcome to OFFGRIDAI.\r\n"},
        {"t": 2, "sid": "9-1", "ev": "in", "text": "K1HRS\r"},
        {"t": 2, "sid": "9-1", "ev": "in", "text": "\n"},
        {"t": 3, "sid": "9-1", "ev": "in", "text": "3\r"},
        {"t": 4, "sid": "9-1", "ev": "close"},
    ]

    def test_first_line_names_the_session_and_is_not_a_command(self):
        s = lc.build_sessions(self.EV, 10)[0]
        self.assertEqual(s["who"], "K1HRS")
        self.assertEqual([m["text"] for m in s["msgs"] if m["d"] == "in" and m["text"].strip()], ["3\r"])

    def test_ordinary_first_line_is_left_alone(self):
        ev = [dict(e) for e in self.EV]
        ev[2]["text"] = "how long should a halfway be\r"
        s = lc.build_sessions(ev, 10)[0]
        self.assertEqual(s["who"], "")

    def test_who_event_wins(self):
        ev = self.EV[:2] + [{"t": 2, "sid": "9-1", "ev": "who", "who": "N8FLA"}] + self.EV[2:]
        s = lc.build_sessions(ev, 10)[0]
        self.assertEqual(s["who"], "N8FLA")

    def test_tap_who_lists_only_live_sessions_of_that_app(self):
        import tempfile, os
        from pathlib import Path
        ev = [{"t": 1, "sid": "9-1", "ev": "open"}, {"t": 2, "sid": "9-1", "ev": "in", "text": "K1HRS\r"},
              {"t": 3, "sid": "9-1", "ev": "close"},
              {"t": 5, "sid": "9-2", "ev": "open"}, {"t": 6, "sid": "9-2", "ev": "in", "text": "N8FLA\r"}]
        with tempfile.TemporaryDirectory() as d:
            old = os.environ.get("LOCALAPPDATA")
            os.environ["LOCALAPPDATA"] = d
            try:
                path = lc.session_log_path("OffgridAI")
                path.parent.mkdir(parents=True)
                import json
                path.write_text("\n".join(json.dumps(e) for e in ev), encoding="utf-8")
                self.assertEqual(lc.NetWatcher.tap_who("OffgridAI", 1, 7), ["N8FLA"])
            finally:
                if old is None:
                    del os.environ["LOCALAPPDATA"]
                else:
                    os.environ["LOCALAPPDATA"] = old


class PacketInterlock(unittest.TestCase):
    """The Soundmodem (packet) box shows Interlocked while another port on the radio is in a call."""

    def make(self):
        st = lc.State()
        st.radios.append({"name": "FT-991A", "ports": [2, 3, 5]})
        vara = lc.Card("p3", "VARA HF", "vara"); vara.port = 3
        pkt = lc.Card("p2", "HF packet 300 bd", "packet"); pkt.port = 2
        other = lc.Card("p1", "VHF packet", "packet"); other.port = 1     # another radio
        for c in (vara, pkt, other):
            st.cards[c.id] = c
        return st, vara, pkt, other

    def test_packet_port_locks_while_vara_is_in_a_call(self):
        st, vara, pkt, other = self.make()
        st.derive_packet_interlock(100)
        self.assertFalse(pkt.interlocked)
        vara.state = "connected"
        st.derive_packet_interlock(101)
        self.assertTrue(pkt.interlocked)
        self.assertFalse(other.interlocked)               # VHF port is on another radio
        self.assertFalse(vara.interlocked)                # VARA reads its own from BPQ32
        vara.state = "idle"
        st.derive_packet_interlock(130)
        self.assertFalse(pkt.interlocked)
        self.assertEqual(pkt.unlocked_t, 130)              # shows the crossed-out lock for a while

    def test_ringing_counts_too(self):
        st, vara, pkt, other = self.make()
        vara.state = "incoming"
        st.derive_packet_interlock(5)
        self.assertTrue(pkt.interlocked)
