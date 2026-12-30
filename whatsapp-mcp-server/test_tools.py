"""Tool-level tests: the MCP tools are thin wrappers, so these check error
folding and the few places the server reshapes bridge output."""

import time
import unittest
from unittest import mock

from starlette.testclient import TestClient

import main
from whatsapp_client import BridgeError


class ErrorFoldingTests(unittest.TestCase):
    def test_send_message_bridge_error_becomes_failure_dict(self):
        with mock.patch.object(main.wa, "send_message", side_effect=BridgeError("not connected", status=503)):
            out = main.send_message("1", "hi", "m0")
        self.assertEqual(out, {"success": False, "message": "not connected"})

    def test_send_message_passes_bridge_result_through(self):
        with mock.patch.object(main.wa, "send_message", return_value={"success": True, "message": "sent"}):
            self.assertEqual(main.send_message("1", "hi", "m0"), {"success": True, "message": "sent"})

    def test_mark_chat_read_error_keeps_shape(self):
        with mock.patch.object(main.wa, "mark_chat_read", side_effect=BridgeError("boom")):
            out = main.mark_chat_read("c@s.whatsapp.net")
        self.assertEqual(out, {"success": False, "message": "boom", "marked_count": 0, "receipt_sent": False})

    def test_start_typing_passes_the_duration_through(self):
        with mock.patch.object(main.wa, "start_typing", return_value={"success": True}) as st:
            main.start_typing("c@s.whatsapp.net", 120)
        st.assert_called_once_with("c@s.whatsapp.net", 120)

    def test_start_typing_default_duration_is_the_bridges(self):
        with mock.patch.object(main.wa, "start_typing", return_value={"success": True}) as st:
            main.start_typing("c@s.whatsapp.net")
        st.assert_called_once_with("c@s.whatsapp.net", None)

    def test_create_group_passes_through(self):
        with mock.patch.object(main.wa, "create_group", return_value={"success": True}) as cg:
            main.create_group("Dinner", ["1"], "Friday")
        cg.assert_called_once_with("Dinner", ["1"], "Friday")

    def test_create_group_needs_name_and_participants(self):
        self.assertFalse(main.create_group("", ["1"])["success"])
        self.assertFalse(main.create_group("G", [])["success"])

    def test_create_group_folds_errors(self):
        with mock.patch.object(main.wa, "create_group", side_effect=BridgeError("name too long", status=400)):
            self.assertEqual(main.create_group("G", ["1"]), {"success": False, "message": "name too long"})

    def test_typing_needs_a_chat(self):
        self.assertFalse(main.start_typing("")["success"])
        self.assertFalse(main.stop_typing("")["success"])

    def test_stop_typing_folds_errors(self):
        with mock.patch.object(main.wa, "stop_typing", side_effect=BridgeError("not connected", status=503)):
            self.assertEqual(main.stop_typing("c@s.whatsapp.net"),
                             {"success": False, "message": "not connected"})

    def test_unsubscribe_404(self):
        with mock.patch.object(main.wa, "delete_webhook", side_effect=BridgeError("nf", status=404)):
            self.assertIn("not found", main.unsubscribe_chat(7)["message"])

    def test_send_audio_sets_voice_note(self):
        with mock.patch.object(main.wa, "send_file", return_value={"success": True, "message": "ok"}) as sf:
            main.send_audio_message("1", "/tmp/x.mp3")
        sf.assert_called_once_with("1", path="/tmp/x.mp3", voice_note=True, block=False)

    def test_sends_queue_by_default(self):
        with mock.patch.object(main.wa, "send_message", return_value={"success": True, "queued": True}) as sm:
            main.send_message("1", "hi", "m0")
        sm.assert_called_once_with("1", "hi", block=False, latest_message_id="m0")
        with mock.patch.object(main.wa, "send_file", return_value={"success": True, "message": "ok"}) as sf:
            main.send_file("1", "/tmp/x.jpg")
        sf.assert_called_once_with("1", path="/tmp/x.jpg", block=False)

    def test_idempotency_key_reaches_the_bridge(self):
        with mock.patch.object(main.wa, "send_message",
                               return_value={"success": True, "duplicate": True, "id": "snd-1"}) as sm:
            out = main.send_message("1", "hi", "m0", idempotency_key="reply-1")
        sm.assert_called_once_with("1", "hi", block=False, latest_message_id="m0", idempotency_key="reply-1")
        self.assertTrue(out["duplicate"])
        with mock.patch.object(main.wa, "send_message", return_value={"success": True, "id": "snd-2"}) as sm:
            main.send_messages([{"recipient": "1", "message": "a", "latest_message_id": "m0", "idempotency_key": "k"}])
        sm.assert_called_once_with("1", "a", latest_message_id="m0", idempotency_key="k")

    def test_block_reaches_the_bridge(self):
        with mock.patch.object(main.wa, "send_message", return_value={"success": True, "message": "sent"}) as sm:
            main.send_message("1", "hi", "m0", block=True)
        sm.assert_called_once_with("1", "hi", block=True, latest_message_id="m0")

    def test_get_send_status_folds_errors(self):
        with mock.patch.object(main.wa, "send_status", return_value={"id": "snd-1", "state": "sent"}):
            self.assertEqual(main.get_send_status("snd-1")["state"], "sent")
        with mock.patch.object(main.wa, "send_status", side_effect=BridgeError("nf", status=404)):
            self.assertFalse(main.get_send_status("snd-1")["success"])
        self.assertFalse(main.get_send_status("")["success"])

    def test_send_poll_validates_then_queues(self):
        with mock.patch.object(main.wa, "send_poll", return_value={"success": True, "queued": True, "id": "snd-1"}) as sp:
            out = main.send_poll("g@g.us", " Lunch? ", ["Pizza", " Sushi", ""], selectable_count=0)
        self.assertTrue(out["queued"])
        sp.assert_called_once_with("g@g.us", "Lunch?", ["Pizza", "Sushi"], selectable_count=0, block=False)
        with mock.patch.object(main.wa, "send_poll") as sp:
            self.assertFalse(main.send_poll("g@g.us", "q", ["only"])["success"])
            self.assertFalse(main.send_poll("g@g.us", "q", ["a", "a"])["success"])
            self.assertFalse(main.send_poll("g@g.us", "", ["a", "b"])["success"])
            sp.assert_not_called()
        with mock.patch.object(main.wa, "send_poll", side_effect=BridgeError("queue full", status=503)):
            self.assertEqual(main.send_poll("g@g.us", "q", ["a", "b"]), {"success": False, "message": "queue full"})

    def test_get_poll_results_folds_missing_and_errors(self):
        poll = {"message_id": "p1", "question": "Lunch?", "total_voters": 1}
        with mock.patch.object(main.wa, "get_poll", return_value=poll):
            self.assertEqual(main.get_poll_results("g@g.us", "p1"), poll)
        with mock.patch.object(main.wa, "get_poll", return_value=None):
            self.assertFalse(main.get_poll_results("g@g.us", "p1")["success"])
        with mock.patch.object(main.wa, "get_poll", side_effect=BridgeError("down")):
            self.assertEqual(main.get_poll_results("g@g.us", "p1")["message"], "down")
        self.assertFalse(main.get_poll_results("", "p1")["success"])

    def test_get_reachout_timelock_folds_errors(self):
        with mock.patch.object(main.wa, "reachout_timelock", return_value={"active": True}):
            self.assertTrue(main.get_reachout_timelock()["active"])
        with mock.patch.object(main.wa, "reachout_timelock", side_effect=BridgeError("unreachable")):
            self.assertFalse(main.get_reachout_timelock()["success"])


class ReshapeTests(unittest.TestCase):
    def test_last_interaction_formats_transcript(self):
        msg = {"id": "m1", "chat_jid": "c@s.whatsapp.net", "chat_name": "Carol", "sender_name": "Carol",
               "timestamp": "2026-09-09T10:00:00Z", "content": "", "media_type": "audio",
               "transcript": "hello there"}
        with mock.patch.object(main.wa, "get_last_interaction", return_value=msg):
            out = main.get_last_interaction("c@s.whatsapp.net")
        self.assertIn("[voice note] hello there", out)
        self.assertIn("From: Carol", out)

    def test_last_interaction_formats_poll(self):
        msg = {"id": "p1", "chat_jid": "g@g.us", "chat_name": "Team", "sender_name": "Alice",
               "timestamp": "2026-09-14T10:00:00Z", "content": "Lunch?", "media_type": "poll",
               "poll": {"question": "Lunch?", "options": ["Pizza", "Sushi"], "selectable_count": 1,
                        "results": [{"option": "Pizza", "votes": 2, "voters": ["Alice", "Bob"]},
                                    {"option": "Sushi", "votes": 0, "voters": []}], "total_voters": 2}}
        with mock.patch.object(main.wa, "get_last_interaction", return_value=msg):
            out = main.get_last_interaction("g@g.us")
        self.assertIn("[poll] Lunch? — options: Pizza / Sushi — Pizza 2, Sushi 0 (2 voters)", out)

    def test_last_interaction_formats_reply(self):
        msg = {"id": "r1", "chat_jid": "c@s.whatsapp.net", "chat_name": "Carol", "sender_name": "Carol",
               "timestamp": "2026-10-23T10:00:00Z", "content": "yes please",
               "reply_to": {"id": "q1", "sender": "4477", "sender_name": "Me", "content": "Bus at 2:30?"}}
        with mock.patch.object(main.wa, "get_last_interaction", return_value=msg):
            out = main.get_last_interaction("c@s.whatsapp.net")
        self.assertIn('(replying to Me [q1]: "Bus at 2:30?") yes please', out)

    def test_last_interaction_none(self):
        with mock.patch.object(main.wa, "get_last_interaction", return_value=None):
            self.assertIsNone(main.get_last_interaction("x"))

    def test_subscription_never_leaks_token(self):
        with mock.patch.object(main.wa, "create_webhook", return_value={"id": 1, "bearer_token": "SECRET", "bearer_token_hint": "CRET"}):
            out = main.subscribe_chat("*", "https://x")
        self.assertNotIn("bearer_token", out["subscription"])
        self.assertEqual(out["subscription"]["bearer_token_hint"], "CRET")

    def test_download_media_shapes(self):
        with mock.patch.object(main.wa, "download_media", return_value={"success": True, "path": "/data/store/x"}):
            self.assertEqual(main.download_media("m", "c")["file_path"], "/data/store/x")
        with mock.patch.object(main.wa, "download_media", side_effect=BridgeError("nope")):
            self.assertFalse(main.download_media("m", "c")["success"])


class MediaLinkTests(unittest.TestCase):
    """media_link issues a URL; the /media route serves it over real HTTP."""

    def setUp(self):
        patcher = mock.patch.object(main, "MEDIA_PUBLIC_URL", "https://wa.example")
        patcher.start()
        self.addCleanup(patcher.stop)
        self.http = TestClient(main.mcp.streamable_http_app())

    def _link(self, **kw):
        with mock.patch.object(main.wa, "download_media",
                               return_value={"success": True, "filename": "image.jpg", "path": "/data/store/x"}):
            return main.media_link("m1", "447700900000:24@s.whatsapp.net", **kw)

    def test_link_fetches_the_bytes(self):
        out = self._link()
        self.assertTrue(out["success"])
        self.assertTrue(out["url"].startswith("https://wa.example/media/"))
        self.assertEqual(out["filename"], "image.jpg")
        path = out["url"][len("https://wa.example"):]
        with mock.patch.object(main.wa, "get_media", return_value=(b"\xff\xd8jpeg", "image/jpeg")) as gm:
            resp = self.http.get(path)
        gm.assert_called_once_with("447700900000:24@s.whatsapp.net", "m1")
        self.assertEqual(resp.status_code, 200)
        self.assertEqual(resp.content, b"\xff\xd8jpeg")
        self.assertEqual(resp.headers["content-type"], "image/jpeg")

    def test_tampered_token_is_refused(self):
        token = self._link()["url"].rsplit("/", 1)[1]
        body, sig = token.split(".")
        forged = main._b64(b'{"c":"other@s.whatsapp.net","m":"m9","e":9999999999}')
        for bad in (f"{forged}.{sig}", f"{body}.{sig[:-2]}AA", "garbage", body):
            with mock.patch.object(main.wa, "get_media") as gm:
                self.assertEqual(self.http.get(f"/media/{bad}").status_code, 403, bad)
            gm.assert_not_called()

    def test_expired_token_is_refused(self):
        token = main.make_media_token("c", "m", int(time.time()) - 1)
        with mock.patch.object(main.wa, "get_media") as gm:
            self.assertEqual(self.http.get(f"/media/{token}").status_code, 403)
        gm.assert_not_called()

    def test_ttl_is_capped(self):
        out = self._link(ttl_seconds=10**9)
        claims = main.read_media_token(out["url"].rsplit("/", 1)[1])
        self.assertLessEqual(claims["e"], time.time() + main.MEDIA_LINK_MAX_TTL + 1)

    def test_unknown_message_fails_at_link_time(self):
        with mock.patch.object(main.wa, "download_media", side_effect=BridgeError("failed to find message", status=404)):
            out = main.media_link("m1", "447700900000@s.whatsapp.net")
        self.assertFalse(out["success"])
        self.assertIn("failed to find message", out["message"])

    def test_media_gone_from_bridge_is_404(self):
        token = main.make_media_token("c", "m", int(time.time()) + 60)
        with mock.patch.object(main.wa, "get_media", side_effect=BridgeError("not found", status=404)):
            self.assertEqual(self.http.get(f"/media/{token}").status_code, 404)

    def test_disabled_without_public_url(self):
        with mock.patch.object(main, "MEDIA_PUBLIC_URL", ""):
            self.assertFalse(main.media_link("m", "c")["success"])


class MediaUploadTests(unittest.TestCase):
    """media_upload_link issues a URL; PUT /media/upload/<token> fills it."""

    TOKEN = "t" * 32

    def setUp(self):
        patcher = mock.patch.object(main, "MEDIA_PUBLIC_URL", "https://wa.example")
        patcher.start()
        self.addCleanup(patcher.stop)
        self.http = TestClient(main.mcp.streamable_http_app())

    def _put(self, body, token=TOKEN, max_bytes=100, put_error=None):
        received = []

        def put_upload(tok, data):
            received.append((tok, data.read()))
            if put_error:
                raise put_error
            return {"success": True, "media_id": "med-1"}

        with mock.patch.object(main.wa, "check_upload", return_value={"max_bytes": max_bytes}), \
             mock.patch.object(main.wa, "put_upload", side_effect=put_upload):
            return self.http.put(f"/media/upload/{token}", content=body), received

    def test_link_then_put(self):
        slot = {"media_id": "med-1", "upload_token": self.TOKEN, "expires_at": "2026-12-29T10:15:00Z", "max_bytes": 100}
        with mock.patch.object(main.wa, "create_upload", return_value=slot) as cu:
            out = main.media_upload_link("photo.jpg", "image/jpeg")
        cu.assert_called_once_with("photo.jpg", "image/jpeg", 900)
        self.assertEqual(out["upload_url"], f"https://wa.example/media/upload/{self.TOKEN}")
        self.assertEqual((out["media_id"], out["expires_at"]), ("med-1", "2026-12-29T10:15:00Z"))
        self.assertNotIn("upload_token", out)
        resp, received = self._put(b"\xff\xd8jpeg")
        self.assertEqual(resp.status_code, 201)
        self.assertEqual(received, [(self.TOKEN, b"\xff\xd8jpeg")])

    def test_bad_token_never_reaches_put(self):
        with mock.patch.object(main.wa, "check_upload", side_effect=BridgeError("invalid or expired", status=404)), \
             mock.patch.object(main.wa, "put_upload") as pu:
            self.assertEqual(self.http.put(f"/media/upload/{self.TOKEN}", content=b"x").status_code, 404)
        pu.assert_not_called()
        with mock.patch.object(main.wa, "check_upload") as cu:
            for bad in ("short", "..%2F..%2Fstatus%2Faaaaaaaaaaaa", "a" * 20 + "?x".replace("?", "%3F")):
                self.assertEqual(self.http.put(f"/media/upload/{bad}", content=b"x").status_code, 404, bad)
        cu.assert_not_called()

    def test_size_limit_with_and_without_a_length(self):
        for body in (b"x" * 101, iter([b"x" * 60, b"x" * 60])):
            resp, received = self._put(body)
            self.assertEqual(resp.status_code, 413)
            self.assertEqual(received, [])

    def test_bridge_refusal_keeps_its_status(self):
        resp, _ = self._put(b"<html>", put_error=BridgeError("looks like text/html", status=415))
        self.assertEqual(resp.status_code, 415)
        self.assertIn("text/html", resp.json()["error"])

    def test_disabled_without_public_url(self):
        with mock.patch.object(main, "MEDIA_PUBLIC_URL", ""), mock.patch.object(main.wa, "create_upload") as cu:
            self.assertFalse(main.media_upload_link("a.jpg", "image/jpeg")["success"])
        cu.assert_not_called()


class MediaSourceTests(unittest.TestCase):
    """send_file and send_audio_message take a path, a media_id or base64."""

    def test_media_id(self):
        with mock.patch.object(main.wa, "send_file", return_value={"success": True}) as sf:
            main.send_file("1", media_id="med-1")
            main.send_audio_message("1", media_id="med-2", block=True)
        self.assertEqual(sf.call_args_list, [mock.call("1", media_id="med-1", block=False),
                                             mock.call("1", media_id="med-2", block=True, voice_note=True)])

    def test_base64(self):
        with mock.patch.object(main.wa, "send_file", return_value={"success": True}) as sf:
            main.send_file("1", content_base64="aGVs\nbG8=", filename="a.txt")
        self.assertEqual(sf.call_args.kwargs["data"].read(), b"hello")
        self.assertEqual(sf.call_args.kwargs["filename"], "a.txt")

    def test_bad_sources_are_refused(self):
        over = main.base64.b64encode(b"x" * (main.INLINE_MAX_BYTES + 1)).decode()
        with mock.patch.object(main.wa, "send_file") as sf:
            for kwargs in ({}, {"media_path": "/x", "media_id": "med-1"}, {"content_base64": "aGk="},
                           {"content_base64": "not base64!", "filename": "a"}, {"content_base64": over, "filename": "a"}):
                self.assertFalse(main.send_file("1", **kwargs)["success"], list(kwargs))
            self.assertFalse(main.send_file("", media_id="med-1")["success"])
        sf.assert_not_called()


class BatchSendTests(unittest.TestCase):
    """send_messages queues each message through the ordinary send path."""

    def test_queues_each_message_in_order(self):
        replies = [{"success": True, "queued": True, "id": "snd-1"},
                   {"success": True, "queued": True, "id": "snd-2"}]
        with mock.patch.object(main.wa, "send_message", side_effect=replies) as sm:
            out = main.send_messages([
                {"recipient": "1", "message": "first", "latest_message_id": "m0"},
                {"recipient": "2@g.us", "message": "second", "latest_message_id": "m0"},
            ])
        self.assertEqual([c.args for c in sm.call_args_list], [("1", "first"), ("2@g.us", "second")])
        self.assertTrue(out["success"])
        self.assertEqual(out["queued"], 2)
        self.assertEqual([r["id"] for r in out["results"]], ["snd-1", "snd-2"])

    def test_a_bad_entry_queues_nothing(self):
        with mock.patch.object(main.wa, "send_message") as sm:
            empty_text = main.send_messages([{"recipient": "1", "message": "hi", "latest_message_id": "m0"},
                                             {"recipient": "2", "message": "", "latest_message_id": "m0"}])
            no_recipient = main.send_messages([{"recipient": "", "message": "hi", "latest_message_id": "m0"}])
            malformed = main.send_messages([{"recipient": "1"}])
            empty_batch = main.send_messages([])
        sm.assert_not_called()
        for out in (empty_text, no_recipient, malformed, empty_batch):
            self.assertFalse(out["success"])
            self.assertEqual(out["queued"], 0)

    def test_submission_stops_at_the_first_failure(self):
        replies = [{"success": True, "queued": True, "id": "snd-1"},
                   BridgeError("Send queue is full", status=503)]
        with mock.patch.object(main.wa, "send_message", side_effect=replies) as sm:
            out = main.send_messages([{"recipient": "1", "message": "a", "latest_message_id": "m0"},
                                      {"recipient": "1", "message": "b", "latest_message_id": "m0"},
                                      {"recipient": "1", "message": "c", "latest_message_id": "m0"}])
        self.assertEqual(sm.call_count, 2)  # the third is never submitted
        self.assertFalse(out["success"])
        self.assertEqual(out["queued"], 1)
        self.assertEqual([r["success"] for r in out["results"]], [True, False, False])
        self.assertIn("queue is full", out["results"][2]["message"])

    def test_accepts_parsed_models(self):
        with mock.patch.object(main.wa, "send_message", return_value={"success": True, "id": "snd-1"}) as sm:
            out = main.send_messages([main.OutgoingMessage(recipient="1", message="hi", latest_message_id="m0")])
        sm.assert_called_once_with("1", "hi", latest_message_id="m0")
        self.assertTrue(out["success"])

class FreshnessTests(unittest.TestCase):
    """Replies name the newest message they were written against."""

    def test_list_messages_reports_latest_ids(self):
        msgs = [{"id": "a", "chat_jid": "1@s.whatsapp.net"}, {"id": "b", "chat_jid": "2@g.us"}]
        chats = {"1@s.whatsapp.net": {"last_message_id": "a9"}, "2@g.us": {"last_message_id": "b9"}}
        with mock.patch.object(main.wa, "list_messages", side_effect=[msgs, []]), \
             mock.patch.object(main.wa, "get_chat", side_effect=lambda j, **_: chats.get(j)):
            out = main.list_messages(query="x")
            empty = main.list_messages(chat_jid="3@s.whatsapp.net")
        self.assertEqual(out["messages"], msgs)
        self.assertEqual(out["latest_message_ids"], {"1@s.whatsapp.net": "a9", "2@g.us": "b9"})
        self.assertEqual(empty["latest_message_ids"], {"3@s.whatsapp.net": None})

    def test_null_latest_means_empty_chat(self):
        with mock.patch.object(main.wa, "send_message", return_value={"success": True}) as sm:
            main.send_message("1", "hi", None)
            main.send_messages([{"recipient": "1", "message": "hi", "latest_message_id": None}])
        self.assertEqual([c.kwargs["latest_message_id"] for c in sm.call_args_list], ["", ""])

    def test_stale_refusal_is_flagged(self):
        err = BridgeError("Not sent: 1 new message(s) ... Call list_messages", status=409)
        with mock.patch.object(main.wa, "send_message", side_effect=err):
            one = main.send_message("1", "hi", "m0")
        with mock.patch.object(main.wa, "send_message", side_effect=[{"success": True, "id": "s1"}, err]) as sm:
            batch = main.send_messages([{"recipient": "1", "message": "a", "latest_message_id": "m0"},
                                        {"recipient": "2", "message": "b", "latest_message_id": "m0"},
                                        {"recipient": "2", "message": "c", "latest_message_id": "m0"}])
        self.assertFalse(one["success"])
        self.assertTrue(one["stale"])
        self.assertIn("list_messages", one["message"])
        self.assertTrue(batch["stale"])
        self.assertEqual(sm.call_count, 2)
        self.assertTrue(batch["results"][1]["stale"])


if __name__ == "__main__":
    unittest.main()


class NewContactWarningTests(unittest.TestCase):
    """A first contact is held far longer than usual; the agent is told so."""

    def test_single_send_to_a_first_contact_warns(self):
        reply = {"success": True, "queued": True, "id": "snd-1", "new_contact": True,
                 "ahead": 2, "estimated_wait_seconds": 3600}
        with mock.patch.object(main.wa, "send_message", return_value=reply):
            out = main.send_message("447700900000", "hi", "m0")
        self.assertTrue(out["new_contact"])
        self.assertIn("never been messaged", out["warning"])
        self.assertIn("about 1.0 h", out["warning"])
        self.assertIn("Tell the user", out["warning"])

    def test_ordinary_send_has_no_warning(self):
        with mock.patch.object(main.wa, "send_message", return_value={"success": True, "queued": True, "id": "snd-1"}):
            out = main.send_message("447700900000", "hi", "m0")
        self.assertNotIn("warning", out)

    def test_media_sends_warn_too(self):
        reply = {"success": True, "queued": True, "id": "snd-1", "new_contact": True, "estimated_wait_seconds": 90}
        with mock.patch.object(main.wa, "send_file", return_value=reply):
            self.assertIn("about 2 min", main.send_file("1", "/tmp/x.jpg")["warning"])
            self.assertIn("warning", main.send_audio_message("1", "/tmp/x.ogg"))

    def test_batch_counts_first_contacts_and_estimates_completion(self):
        replies = [{"success": True, "queued": True, "id": "snd-1", "estimated_wait_seconds": 30},
                   {"success": True, "queued": True, "id": "snd-2", "new_contact": True,
                    "ahead": 0, "estimated_wait_seconds": 60},
                   {"success": True, "queued": True, "id": "snd-3", "new_contact": True,
                    "ahead": 1, "estimated_wait_seconds": 1860}]
        with mock.patch.object(main.wa, "send_message", side_effect=replies):
            out = main.send_messages([{"recipient": "1", "message": "a", "latest_message_id": "m0"},
                                      {"recipient": "2", "message": "b", "latest_message_id": "m0"},
                                      {"recipient": "3", "message": "c", "latest_message_id": "m0"}])
        self.assertTrue(out["success"])
        self.assertEqual(out["new_contacts"], 2)
        self.assertEqual(out["estimated_completion_seconds"], 1860)
        self.assertIn("2 of the 3 queued", out["warning"])
        self.assertIn("about 31 min", out["warning"])
        self.assertNotIn("new_contact", out["results"][0])
        self.assertTrue(out["results"][2]["new_contact"])
        self.assertEqual(out["results"][2]["estimated_wait_seconds"], 1860)

    def test_batch_of_established_chats_has_no_warning(self):
        replies = [{"success": True, "queued": True, "id": "snd-1", "estimated_wait_seconds": 0},
                   {"success": True, "queued": True, "id": "snd-2", "ahead": 1, "estimated_wait_seconds": 30}]
        with mock.patch.object(main.wa, "send_message", side_effect=replies):
            out = main.send_messages([{"recipient": "1", "message": "a", "latest_message_id": "m0"}, {"recipient": "1", "message": "b", "latest_message_id": "m0"}])
        self.assertEqual(out["new_contacts"], 0)
        self.assertEqual(out["estimated_completion_seconds"], 30)
        self.assertNotIn("warning", out)
