package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/types"
)

func TestBareJID(t *testing.T) {
	for in, want := range map[string]string{
		"447700900000:7@s.whatsapp.net":   "447700900000@s.whatsapp.net",
		"447700900000.0:7@s.whatsapp.net": "447700900000@s.whatsapp.net",
		"111:24@lid":                      "111@lid",
		"447700900000@s.whatsapp.net":     "447700900000@s.whatsapp.net",
		"123-456@g.us":                    "123-456@g.us",
		"*":                               "*",
		"":                                "",
		"447700900000":                    "447700900000",
		"nonsense:x@s.whatsapp.net":       "nonsense:x@s.whatsapp.net",
	} {
		if got := bareJID(in); got != want {
			t.Errorf("bareJID(%q) = %q, want %q", in, got, want)
		}
	}
}

// The live cause: a LID-addressed stanza's SenderAlt names the sending device.
func TestCanonicalJIDsDropTheDevice(t *testing.T) {
	ctx := context.Background()
	bare := jid("447700900000", types.DefaultUserServer)
	device := bare
	device.Device = 7
	lid := jid("111", types.HiddenUserServer)

	if got := canonicalChatJID(ctx, nil, types.MessageSource{Chat: lid, Sender: lid, SenderAlt: device}); got != bare {
		t.Errorf("stanza alt: got %v, want %v", got, bare)
	}
	if got := resolveAlt(ctx, fakeAltResolver{alts: map[types.JID]types.JID{lid: device}}, lid, types.JID{}); got != bare {
		t.Errorf("stored mapping: got %v, want %v", got, bare)
	}
	if got := resolveAlt(ctx, nil, device, types.JID{}); got != bare {
		t.Errorf("phone-number JID: got %v, want %v", got, bare)
	}
	if got, err := parseRecipient(device.String()); err != nil || got != bare {
		t.Errorf("parseRecipient: got %v, %v, want %v", got, err, bare)
	}
}

func TestReopeningTheStoreMergesDeviceChats(t *testing.T) {
	const bare, dev7, dev9 = "447700900000@s.whatsapp.net", "447700900000:7@s.whatsapp.net", "447700900000:9@s.whatsapp.net"
	const only = "447700900111:3@s.whatsapp.net" // never had a bare chat
	dir := t.TempDir()
	store, err := NewMessageStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	at := func(min int) time.Time { return time.Date(2026, 12, 29, 10, min, 0, 0, time.UTC) }
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(store.StoreChat(bare, "Alice", at(1)))
	must(store.StoreChat(dev7, "Alice", at(5)))
	must(store.StoreChat(dev9, "Alice", at(3)))
	must(store.StoreChat(only, "Bob", at(2)))
	must(store.SetChatReadMarker(bare, at(4)))
	must(store.SetChatReadMarker(dev9, at(2)))

	msg := func(id, chat string, min int, media string) {
		must(store.StoreMessage(id, chat, "447700900000", id, at(min), false, media, "f.jpg", "", nil, nil, nil, 0))
	}
	msg("m1", bare, 1, "")
	msg("m3", dev9, 3, "")
	msg("m5", dev7, 5, "image")
	msg("dup", bare, 1, "")
	msg("dup", dev7, 1, "")
	msg("b2", only, 2, "")
	must(store.SetReplyTo("m1", bare, &ReplyRef{ID: "m3", ChatJID: dev9}))
	must(store.SetReplyTo("b2", only, &ReplyRef{ID: "m5", ChatJID: dev7}))
	must(store.MarkSentViaAPI("m5", dev7))
	must(store.SetDisappearingTimer(bare, DisappearingTimer{Expiration: 60}, at(1)))
	must(store.SetDisappearingTimer(dev7, DisappearingTimer{Expiration: 90}, at(5)))
	for _, sub := range []WebhookSubscription{
		{ChatJID: bare, URL: "https://a", Enabled: true}, {ChatJID: dev7, URL: "https://a", Enabled: true},
		{ChatJID: dev7, URL: "https://b", Enabled: true},
	} {
		sub.Kind = webhookKindGeneric
		_, err := store.AddWebhookSubscription(sub)
		must(err)
	}

	mediaDir := filepath.Join(dir, "447700900000_7@s.whatsapp.net")
	must(os.MkdirAll(mediaDir, 0o755))
	must(os.WriteFile(filepath.Join(mediaDir, "f.jpg"), []byte("photo"), 0o644))
	store.Close()

	for range 2 { // the second open has nothing left to do
		store, err = NewMessageStore(dir)
		must(err)
		defer store.Close()

		var chats, orphans int
		must(store.db.QueryRow(`SELECT COUNT(*) FROM chats`).Scan(&chats))
		must(store.db.QueryRow(`SELECT COUNT(*) FROM messages WHERE chat_jid LIKE '%:%' OR reply_to_chat_jid LIKE '%:%'`).Scan(&orphans))
		if chats != 2 || orphans != 0 {
			t.Fatalf("%d chats and %d device-suffixed messages, want 2 and 0", chats, orphans)
		}

		msgs, err := store.ListMessages(ListMessagesParams{ChatJID: bare, Limit: 20})
		must(err)
		ids := ""
		for _, m := range msgs {
			ids += m.ID + " "
			if m.ID == "m1" && m.ReplyTo.ChatJID != "" {
				t.Errorf("a quote from the same contact still names another chat: %q", m.ReplyTo.ChatJID)
			}
		}
		if len(msgs) != 4 || msgs[0].ID != "m5" || msgs[1].ID != "m3" {
			t.Errorf("messages = %s", ids)
		}

		unread, err := store.GetUnreadMessages(bare)
		must(err)
		if len(unread) != 1 || unread[0].ID != "m5" {
			t.Errorf("unread = %+v, want only m5", unread)
		}
		chat, _, err := store.GetChat(bare, false)
		must(err)
		if !chat.LastMessageTime.Equal(at(5)) {
			t.Errorf("last_message_time = %v", chat.LastMessageTime)
		}

		var expiration, apiSent, subsA, subsB int
		must(store.db.QueryRow(`SELECT expiration FROM chat_disappearing WHERE chat_jid = ?`, bare).Scan(&expiration))
		must(store.db.QueryRow(`SELECT COUNT(*) FROM api_sent_messages WHERE chat_jid = ? AND id = 'm5'`, bare).Scan(&apiSent))
		must(store.db.QueryRow(`SELECT COUNT(*) FROM webhook_subscriptions WHERE chat_jid = ? AND url = 'https://a'`, bare).Scan(&subsA))
		must(store.db.QueryRow(`SELECT COUNT(*) FROM webhook_subscriptions WHERE chat_jid = ? AND url = 'https://b'`, bare).Scan(&subsB))
		if expiration != 90 || apiSent != 1 || subsA != 1 || subsB != 1 {
			t.Errorf("expiration %d, api_sent %d, subscriptions %d and %d; want 90, 1, 1, 1", expiration, apiSent, subsA, subsB)
		}

		if data, err := os.ReadFile(filepath.Join(dir, bare, "f.jpg")); err != nil || string(data) != "photo" {
			t.Errorf("downloaded media did not follow its chat: %q, %v", data, err)
		}
	}
}

func TestMediaMergeNeverOverwrites(t *testing.T) {
	dir := t.TempDir()
	from, to := filepath.Join(dir, "1_7@s.whatsapp.net"), filepath.Join(dir, "1@s.whatsapp.net")
	for path, data := range map[string]string{from: "device", to: "bare"} {
		os.MkdirAll(path, 0o755)
		os.WriteFile(filepath.Join(path, "f.pdf"), []byte(data), 0o644)
	}
	if err := mergeDeviceMediaDirs(dir); err != nil {
		t.Fatal(err)
	}
	for path, want := range map[string]string{from: "device", to: "bare"} {
		if data, _ := os.ReadFile(filepath.Join(path, "f.pdf")); string(data) != want {
			t.Errorf("%s = %q, want %q", path, data, want)
		}
	}
}
