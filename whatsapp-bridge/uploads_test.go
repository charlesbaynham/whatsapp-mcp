package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const jpegBytes = "\xff\xd8\xff\xe0 a photo"

func mustCreate(t *testing.T, u *uploadStore, ttl time.Duration) uploadSlot {
	t.Helper()
	slot, err := u.create("photo.jpg", "image/jpeg", ttl)
	if err != nil {
		t.Fatal(err)
	}
	return slot
}

func mustReceive(t *testing.T, u *uploadStore, token string) uploadSlot {
	t.Helper()
	slot, _, err := u.receive(token, strings.NewReader(jpegBytes))
	if err != nil {
		t.Fatal(err)
	}
	return slot
}

func wantStatus(t *testing.T, err error, status int) {
	t.Helper()
	if err == nil || uploadStatus(err) != status {
		t.Fatalf("got %v (status %d), want status %d", err, uploadStatus(err), status)
	}
}

func uploadsOnDisk(t *testing.T, u *uploadStore) int {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(u.dir, "*"))
	if err != nil {
		t.Fatal(err)
	}
	return len(files)
}

func TestUploadLinkIsSingleUse(t *testing.T) {
	u := newUploadStore(t.TempDir())
	slot := mustCreate(t, u, 0)
	if _, err := u.claim(slot.mediaID); err == nil {
		t.Fatal("claimed a slot nothing was uploaded to")
	}
	mustReceive(t, u, slot.token)
	_, _, err := u.receive(slot.token, strings.NewReader(jpegBytes))
	wantStatus(t, err, http.StatusConflict)
	wantStatus(t, u.check(slot.token), http.StatusConflict)
	_, _, err = u.receive("guess", strings.NewReader(jpegBytes))
	wantStatus(t, err, http.StatusNotFound)
	_, _, err = u.receive(slot.mediaID, strings.NewReader(jpegBytes)) // the media_id is not an upload credential
	wantStatus(t, err, http.StatusNotFound)
}

func TestFailedTransferCanBeRetried(t *testing.T) {
	u := newUploadStore(t.TempDir())
	u.maxBytes = 64
	slot := mustCreate(t, u, 0)
	for name, c := range map[string]struct {
		body   io.Reader
		status int
	}{
		"truncated": {io.MultiReader(strings.NewReader(jpegBytes), &failingReader{}), http.StatusBadRequest},
		"too large": {strings.NewReader(jpegBytes + strings.Repeat("x", 64)), http.StatusRequestEntityTooLarge},
		"empty":     {strings.NewReader(""), http.StatusBadRequest},
		"not image": {strings.NewReader("<html>proxy error</html>"), http.StatusUnsupportedMediaType},
	} {
		_, _, err := u.receive(slot.token, c.body)
		if err == nil || uploadStatus(err) != c.status {
			t.Errorf("%s: got %v, want status %d", name, err, c.status)
		}
		if n := uploadsOnDisk(t, u); n != 0 {
			t.Errorf("%s: left %d file(s) behind", name, n)
		}
	}
	mustReceive(t, u, slot.token)
}

type failingReader struct{}

func (failingReader) Read([]byte) (int, error) { return 0, errors.New("connection reset") }

func TestUnsentUploadIsDeletedAtExpiry(t *testing.T) {
	u := newUploadStore(t.TempDir())
	slot := mustCreate(t, u, 50*time.Millisecond)
	mustReceive(t, u, slot.token)
	deadline := time.Now().Add(5 * time.Second)
	for uploadsOnDisk(t, u) != 0 {
		if time.Now().After(deadline) {
			t.Fatal("expired upload still on disk")
		}
		time.Sleep(10 * time.Millisecond)
	}
	_, err := u.claim(slot.mediaID)
	wantStatus(t, err, http.StatusNotFound)
	wantStatus(t, u.check(slot.token), http.StatusNotFound)
}

func TestUploadClaimedAcrossExpiry(t *testing.T) {
	for name, settle := range map[string]func(*uploadStore, string){
		"released": (*uploadStore).release, "consumed": (*uploadStore).consume,
	} {
		u := newUploadStore(t.TempDir())
		slot := mustCreate(t, u, 50*time.Millisecond)
		mustReceive(t, u, slot.token)
		if _, err := u.claim(slot.mediaID); err != nil {
			t.Fatal(err)
		}
		time.Sleep(100 * time.Millisecond)
		if uploadsOnDisk(t, u) != 1 {
			t.Fatalf("%s: expiry deleted a file a send was using", name)
		}
		settle(u, slot.mediaID)
		if got, want := uploadsOnDisk(t, u), map[string]int{"released": 0, "consumed": 1}[name]; got != want {
			t.Errorf("%s: %d file(s) on disk, want %d", name, got, want)
		}
	}
}

func TestOutstandingUploadsAreCapped(t *testing.T) {
	u := newUploadStore(t.TempDir())
	for range maxUploadSlots {
		mustCreate(t, u, 0)
	}
	_, err := u.create("photo.jpg", "image/jpeg", 0)
	wantStatus(t, err, http.StatusTooManyRequests)
}

func TestUploadTypes(t *testing.T) {
	for _, c := range []struct{ name, mime, ext string }{
		{"photo.jpg", "image/jpeg", ".jpg"},
		{"photo.JPG", "image/jpg", ".JPG"},
		{"photo", "image/png", ".png"},
		{"note.ogg", "audio/ogg; codecs=opus", ".ogg"},
		{"clip.mp3", "audio/mpeg", ".mp3"},
		{"plan.pdf", "application/pdf", ".pdf"},
		{"sheet.xlsx", "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", ".xlsx"},
		{"old.xls", "application/vnd.ms-excel", ".xls"},
	} {
		if _, ext, err := parseUploadType(c.name, c.mime); err != nil || ext != c.ext {
			t.Errorf("%s as %s: ext %q, %v", c.name, c.mime, ext, err)
		}
	}
	for _, c := range [][2]string{
		{"photo.jpg", "application/pdf"}, {"photo.jpg", "image/png"}, {"x.html", "text/html"}, {"x.svg", "image/svg+xml"},
		{"x.exe", "application/x-msdownload"}, {"x.bin", "application/octet-stream"}, {"photo.jpg", ""},
	} {
		if _, _, err := parseUploadType(c[0], c[1]); err == nil {
			t.Errorf("%s as %s was accepted", c[0], c[1])
		}
	}
}

func jsonSend(body string) *http.Request {
	r := httptest.NewRequest("POST", "/api/send", strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	return r
}

func TestSendByMediaID(t *testing.T) {
	store := t.TempDir()
	u := newUploadStore(store)
	mux := http.NewServeMux()
	registerUploadRoutes(mux, u)
	sent := make(chan SendMessageRequest, 1)
	contents := make(chan string, 1)
	q := newSendQueue(newTestGate(0), func(_ context.Context, req SendMessageRequest) (bool, string) {
		data, _ := os.ReadFile(req.MediaPath)
		sent <- req
		contents <- string(data)
		return true, "sent"
	})
	stale := true
	q.checkFresh = func(SendMessageRequest) (string, error) {
		if stale {
			return "stale", nil
		}
		return "", nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go q.run(ctx)
	mux.HandleFunc("/api/send", sendHandler(q, store, u, alwaysReady, false))

	do := func(r *http.Request) (int, map[string]any) {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		var out map[string]any
		json.Unmarshal(w.Body.Bytes(), &out)
		return w.Code, out
	}
	code, slot := do(httptest.NewRequest("POST", "/api/uploads", strings.NewReader(`{"filename":"photo.jpg","mime_type":"image/jpeg"}`)))
	if code != http.StatusCreated {
		t.Fatalf("create: %d %v", code, slot)
	}
	uploadURL := "/api/uploads/" + slot["upload_token"].(string)
	send := `{"recipient":"447700900000","block":true,"media_id":"` + slot["media_id"].(string) + `"}`

	if code, _ := do(jsonSend(send)); code != http.StatusBadRequest {
		t.Errorf("send before upload: %d, want 400", code)
	}
	if code, _ := do(httptest.NewRequest("GET", uploadURL, nil)); code != http.StatusOK {
		t.Errorf("check: %d", code)
	}
	if code, out := do(httptest.NewRequest("PUT", uploadURL, strings.NewReader(jpegBytes))); code != http.StatusCreated {
		t.Fatalf("put: %d %v", code, out)
	}
	if code, _ := do(jsonSend(send)); code != http.StatusConflict {
		t.Errorf("stale send: %d, want 409", code)
	}
	stale = false // a refused send must leave the media_id usable
	if code, out := do(jsonSend(send)); code != http.StatusOK {
		t.Fatalf("send: %d %v", code, out)
	}
	if req := <-sent; req.uploadName != "photo.jpg" || filepath.Ext(req.MediaPath) != ".jpg" {
		t.Errorf("sent as %q from %q", req.uploadName, req.MediaPath)
	}
	if got := <-contents; got != jpegBytes {
		t.Errorf("sent %q", got)
	}
	if n := uploadsOnDisk(t, u); n != 0 {
		t.Errorf("%d file(s) left after the send", n)
	}
	if code, _ := do(jsonSend(send)); code != http.StatusNotFound {
		t.Errorf("second send: %d, want 404", code)
	}
}

func TestBadMediaPathIsRefusedAtSubmission(t *testing.T) {
	store := t.TempDir()
	os.WriteFile(filepath.Join(store, "ok.jpg"), []byte(jpegBytes), 0o644)
	os.Mkdir(filepath.Join(store, "dir"), 0o755)
	for path, want := range map[string]int{
		"/mnt/user-data/uploads/x.jpg": http.StatusBadRequest,
		filepath.Join(store, "gone"):   http.StatusBadRequest,
		filepath.Join(store, "dir"):    http.StatusBadRequest,
		"/etc/passwd":                  http.StatusBadRequest,
		filepath.Join(store, "ok.jpg"): http.StatusAccepted,
	} {
		body, _ := json.Marshal(map[string]any{"recipient": "447700900000", "media_path": path})
		w, _ := serveSend(t, store, jsonSend(string(body)), func(context.Context, SendMessageRequest) (bool, string) { return true, "sent" })
		if w.Code != want {
			t.Errorf("%s: %d %s, want %d", path, w.Code, w.Body, want)
		}
	}
}
