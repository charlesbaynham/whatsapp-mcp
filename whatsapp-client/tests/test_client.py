import io
import json
import unittest

import httpx

from whatsapp_client import BridgeError, BridgeUnavailable, WhatsAppClient, parse_bridge_url
from whatsapp_client.client import REQUEST_TIMEOUT, _parse_sse


class ParseBridgeURLTests(unittest.TestCase):
    def test_unix(self):
        self.assertEqual(parse_bridge_url("unix:/run/whatsapp/bridge.sock"), ("http://whatsapp", "/run/whatsapp/bridge.sock"))

    def test_http_with_api_suffix(self):
        self.assertEqual(parse_bridge_url("http://127.0.0.1:8080/api"), ("http://127.0.0.1:8080", None))
        self.assertEqual(parse_bridge_url("http://localhost:8080/"), ("http://localhost:8080", None))

    def test_rejects_garbage(self):
        with self.assertRaises(ValueError):
            parse_bridge_url("unix:")
        with self.assertRaises(ValueError):
            parse_bridge_url("localhost:8080")


class Recorder:
    def __init__(self, responder):
        self.requests = []
        self.responder = responder

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        return self.responder(request)


def make_client(responder):
    rec = Recorder(responder)
    return WhatsAppClient("http://bridge", transport=httpx.MockTransport(rec)), rec


class RequestShapeTests(unittest.TestCase):
    def test_list_chats_params(self):
        client, rec = make_client(lambda r: httpx.Response(200, json=[]))
        client.list_chats(query="bob", limit=5, unread_only=True, include_last_message=False)
        req = rec.requests[0]
        self.assertEqual(req.url.path, "/api/chats")
        self.assertEqual(dict(req.url.params), {
            "query": "bob", "limit": "5", "page": "0", "include_last_message": "false",
            "sort_by": "last_active", "unread_only": "true"})

    def test_upload_then_send_by_media_id(self):
        client, rec = make_client(lambda r: httpx.Response(202 if r.url.path == "/api/send" else 201, json={"ok": True}))
        client.create_upload("a.jpg", "image/jpeg", 60)
        client.put_upload("tok", io.BytesIO(b"bytes"))
        client.send_file("1", media_id="med-1", voice_note=True)
        create, put, send = rec.requests
        self.assertEqual(json.loads(create.content), {"filename": "a.jpg", "mime_type": "image/jpeg", "ttl_seconds": 60})
        self.assertEqual((put.method, put.url.path, put.read()), ("PUT", "/api/uploads/tok", b"bytes"))
        self.assertEqual(put.headers["content-length"], "5")
        self.assertEqual(json.loads(send.content), {
            "recipient": "1", "message": "", "media_id": "med-1", "voice_note": True, "block": False})

    def test_start_typing_body(self):
        client, rec = make_client(lambda r: httpx.Response(200, json={"success": True}))
        client.start_typing("c@s.whatsapp.net", 90)
        req = rec.requests[0]
        self.assertEqual(req.url.path, "/api/typing")
        self.assertEqual(json.loads(req.content), {
            "chat_jid": "c@s.whatsapp.net", "state": "composing", "duration_seconds": 90})

    def test_start_typing_without_a_duration_leaves_it_to_the_bridge(self):
        client, rec = make_client(lambda r: httpx.Response(200, json={"success": True}))
        client.start_typing("c@s.whatsapp.net")
        self.assertEqual(json.loads(rec.requests[0].content), {
            "chat_jid": "c@s.whatsapp.net", "state": "composing"})

    def test_create_group_body(self):
        client, rec = make_client(lambda r: httpx.Response(200, json={"success": True}))
        client.create_group("Dinner", ["447700900001"], description="Friday")
        req = rec.requests[0]
        self.assertEqual((req.method, req.url.path), ("POST", "/api/groups"))
        self.assertEqual(json.loads(req.content), {
            "name": "Dinner", "participants": ["447700900001"], "description": "Friday"})

    def test_stop_typing_body(self):
        client, rec = make_client(lambda r: httpx.Response(200, json={"success": True}))
        client.stop_typing("c@s.whatsapp.net")
        self.assertEqual(json.loads(rec.requests[0].content), {
            "chat_jid": "c@s.whatsapp.net", "state": "paused"})

    def test_get_chat_404_is_none(self):
        client, _ = make_client(lambda r: httpx.Response(404, json={"error": "nope"}))
        self.assertIsNone(client.get_chat("x@s.whatsapp.net"))

    def test_other_errors_raise_with_message(self):
        client, _ = make_client(lambda r: httpx.Response(503, json={"error": "not connected"}))
        with self.assertRaises(BridgeError) as cm:
            client.send_message("1", "hi")
        self.assertEqual(cm.exception.status, 503)
        self.assertIn("not connected", str(cm.exception))

    def test_transport_error_is_unavailable(self):
        def boom(r):
            raise httpx.ConnectError("refused")
        client, _ = make_client(boom)
        with self.assertRaises(BridgeUnavailable):
            client.status()

    def test_send_message_body(self):
        client, rec = make_client(lambda r: httpx.Response(200, json={"success": True, "message": "ok"}))
        out = client.send_message("447700900000", "hello")
        self.assertEqual(out["success"], True)
        self.assertEqual(json.loads(rec.requests[0].content),
                         {"recipient": "447700900000", "message": "hello", "block": False})

    def test_send_message_idempotency_key(self):
        client, rec = make_client(lambda r: httpx.Response(
            200, json={"success": True, "duplicate": True, "id": "snd-1"}))
        out = client.send_message("447700900000", "hello", idempotency_key="reply-1")
        self.assertTrue(out["duplicate"])
        self.assertEqual(json.loads(rec.requests[0].content)["idempotency_key"], "reply-1")

    def test_send_poll_body(self):
        client, rec = make_client(lambda r: httpx.Response(202, json={"success": True, "queued": True, "id": "snd-1"}))
        out = client.send_poll("g@g.us", "Lunch?", ["Pizza", "Sushi"], selectable_count=0)
        self.assertTrue(out["queued"])
        self.assertEqual(json.loads(rec.requests[0].content), {
            "recipient": "g@g.us", "block": False,
            "poll": {"question": "Lunch?", "options": ["Pizza", "Sushi"], "selectable_count": 0}})

    def test_get_poll_404_is_none(self):
        client, rec = make_client(lambda r: httpx.Response(404, json={"error": "no poll"}))
        self.assertIsNone(client.get_poll("g@g.us", "p1"))
        self.assertEqual(rec.requests[0].url.path, "/api/polls/g@g.us/p1")

    def test_list_polls_params(self):
        client, rec = make_client(lambda r: httpx.Response(200, json=[]))
        client.list_polls(chat_jid="g@g.us", limit=5)
        self.assertEqual(rec.requests[0].url.path, "/api/polls")
        self.assertEqual(dict(rec.requests[0].url.params), {"chat_jid": "g@g.us", "limit": "5", "page": "0"})

    def test_send_file_uploads_data_as_multipart(self):
        client, rec = make_client(lambda r: httpx.Response(200, json={"success": True, "message": "ok"}))
        client.send_file("1", data=io.BytesIO(b"abc"), filename="note.txt", caption="cap", voice_note=True)
        req = rec.requests[0]
        self.assertTrue(req.headers["content-type"].startswith("multipart/form-data"))
        body = req.content
        self.assertIn(b'name="file"; filename="note.txt"', body)
        self.assertIn(b"abc", body)
        self.assertIn(b'name="voice_note"\r\n\r\ntrue', body)
        self.assertIn(b'name="message"\r\n\r\ncap', body)

    def test_send_file_unreadable_path_passes_through(self):
        client, rec = make_client(lambda r: httpx.Response(200, json={"success": True, "message": "ok"}))
        client.send_file("1", path="/data/store/x/does-not-exist.jpg")
        self.assertEqual(json.loads(rec.requests[0].content), {
            "recipient": "1", "message": "", "media_path": "/data/store/x/does-not-exist.jpg",
            "voice_note": False, "block": False})

    def test_webhook_crud_status_codes(self):
        client, rec = make_client(lambda r: httpx.Response(201 if r.method == "POST" else 204, json={"id": 1}))
        self.assertEqual(client.create_webhook(chat_jid="*", url="https://x")["id"], 1)
        self.assertIsNone(client.delete_webhook(1))
        self.assertEqual([r.method for r in rec.requests], ["POST", "DELETE"])

    def test_get_media_returns_bytes_and_type(self):
        client, _ = make_client(lambda r: httpx.Response(200, content=b"OggS", headers={"content-type": "audio/ogg"}))
        data, ctype = client.get_media("c@s.whatsapp.net", "m1")
        self.assertEqual((data, ctype), (b"OggS", "audio/ogg"))


class SSEParserTests(unittest.TestCase):
    def test_parses_frames(self):
        lines = iter([
            ": comment", "id: 7", "event: message.new", 'data: {"a": 1}', "",
            "id: 8", "event: chat.read", 'data: {"b":', 'data: 2}', "",
            "id: x", 'data: {}', "",
        ])
        evs = list(_parse_sse(lines))
        self.assertEqual([(e.id, e.type, e.data) for e in evs], [
            (7, "message.new", {"a": 1}),
            (8, "chat.read", {"b": 2}),
        ])

    def test_payload_and_chat_jid_accessors(self):
        from whatsapp_client import Event
        ev = Event(id=1, type="message.new", data={"chat_jid": "c@s.whatsapp.net", "data": {"content": "x"}})
        self.assertEqual(ev.payload, {"content": "x"})
        self.assertEqual(ev.chat_jid, "c@s.whatsapp.net")
        self.assertEqual(Event(id=1, type="bridge.status", data={}).payload, {})


class EventsStreamTests(unittest.TestCase):
    def test_events_yields_and_resumes_cursor(self):
        calls = []

        def responder(r):
            calls.append(dict(r.url.params))
            if len(calls) == 1:
                body = 'id: 5\nevent: message.new\ndata: {"x":1}\n\nid: 6\nevent: message.new\ndata: {"x":2}\n\n'
                return httpx.Response(200, content=body.encode(), headers={"content-type": "text/event-stream"})
            raise httpx.ConnectError("gone")

        client, _ = make_client(responder)
        seen = []
        gen = client.events(since=4, reconnect_delay=0, on_cursor=seen.append)
        first = next(gen)
        second = next(gen)
        self.assertEqual((first.id, second.id), (5, 6))
        self.assertEqual(seen, [5])  # on_cursor fires after the consumer has taken the event
        self.assertEqual(calls[0]["since"], "4")
        gen.close()


if __name__ == "__main__":
    unittest.main()


class SendQueueTests(unittest.TestCase):
    def test_send_defaults_to_queueing(self):
        client, rec = make_client(lambda r: httpx.Response(
            202, json={"success": True, "queued": True, "id": "snd-1", "message": "Queued as snd-1"}))
        out = client.send_message("447700900000", "hello")
        self.assertEqual(out["id"], "snd-1")
        self.assertTrue(out["queued"])
        self.assertIs(json.loads(rec.requests[0].content)["block"], False)

    def test_block_is_sent_and_waits_longer(self):
        client, rec = make_client(lambda r: httpx.Response(
            200, json={"success": True, "message": "Message sent", "id": "snd-1"}))
        out = client.send_message("447700900000", "hello", block=True)
        self.assertNotIn("queued", out)
        self.assertIs(json.loads(rec.requests[0].content)["block"], True)
        # Blocking waits out the rate limit, so it must not use the short timeout.
        self.assertGreater(rec.requests[0].extensions["timeout"]["read"], REQUEST_TIMEOUT)

    def test_send_file_passes_block_through(self):
        client, rec = make_client(lambda r: httpx.Response(200, json={"success": True, "message": "ok"}))
        client.send_file("1", path="/data/store/x/missing.jpg", block=True)
        self.assertIs(json.loads(rec.requests[0].content)["block"], True)

    def test_send_status_reads_the_outcome(self):
        client, rec = make_client(lambda r: httpx.Response(
            200, json={"id": "snd-1", "state": "failed", "success": False, "message": "no LID found"}))
        out = client.send_status("snd-1")
        self.assertEqual(rec.requests[0].url.path, "/api/send/snd-1")
        self.assertEqual(out["state"], "failed")


class StatusTests(unittest.TestCase):
    def test_reachout_timelock_queries_the_dedicated_endpoint(self):
        client, rec = make_client(lambda r: httpx.Response(
            200, json={"active": True, "enforcement_type": "hard",
                       "ends": "2026-09-14T12:00:00Z", "checked_at": "2026-09-14T11:00:00Z"}))
        out = client.reachout_timelock()
        self.assertEqual(rec.requests[0].url.path, "/api/reachout-timelock")
        self.assertTrue(out["active"])
