package main

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// An upload slot lets a caller with no filesystem in common with the bridge
// send a file: it reserves a slot, PUTs the bytes to the slot's token, then
// names the slot's media_id in /api/send. The token only fills the slot; the
// media_id only sends it.
//
// Slots live in memory. Their files are named like any other upload, so the
// startup sweep removes whatever a restart orphans.

const (
	defaultUploadTTL = 15 * time.Minute
	maxUploadTTL     = time.Hour
	maxUploadSlots   = 20
)

type uploadState int

const (
	uploadAwaiting uploadState = iota
	uploadReceiving
	uploadReady
	uploadClaimed // a send is being submitted with it
)

type uploadSlot struct {
	mediaID  string
	token    string
	name     string
	mimeType string
	ext      string
	expires  time.Time
	state    uploadState
	path     string
}

// uploadError is a refusal carrying the HTTP status it should be answered with.
type uploadError struct {
	status int
	msg    string
}

func (e *uploadError) Error() string { return e.msg }

func uploadErrorf(status int, format string, args ...any) error {
	return &uploadError{status, fmt.Sprintf(format, args...)}
}

func uploadStatus(err error) int {
	var ue *uploadError
	if errors.As(err, &ue) {
		return ue.status
	}
	return http.StatusInternalServerError
}

type uploadStore struct {
	dir      string
	maxBytes int64

	mu      sync.Mutex
	byID    map[string]*uploadSlot
	byToken map[string]*uploadSlot
}

func newUploadStore(storeDir string) *uploadStore {
	return &uploadStore{
		dir:      filepath.Join(storeDir, "tmp"),
		maxBytes: maxUploadBytes,
		byID:     map[string]*uploadSlot{},
		byToken:  map[string]*uploadSlot{},
	}
}

func randomToken() string {
	b := make([]byte, 24)
	rand.Read(b) // never fails: crypto/rand aborts the program instead
	return base64.RawURLEncoding.EncodeToString(b)
}

func (u *uploadStore) create(filename, mimeType string, ttl time.Duration) (uploadSlot, error) {
	name, err := sanitizeMediaFilename(filename)
	if err != nil {
		return uploadSlot{}, uploadErrorf(http.StatusBadRequest, "%v", err)
	}
	mimeType, ext, err := parseUploadType(name, mimeType)
	if err != nil {
		return uploadSlot{}, uploadErrorf(http.StatusBadRequest, "%v", err)
	}
	if ttl <= 0 {
		ttl = defaultUploadTTL
	}
	if ttl > maxUploadTTL {
		ttl = maxUploadTTL
	}

	slot := &uploadSlot{
		mediaID: "med-" + randomToken(), token: randomToken(),
		name: name, mimeType: mimeType, ext: ext, expires: time.Now().Add(ttl),
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	if len(u.byID) >= maxUploadSlots {
		return uploadSlot{}, uploadErrorf(http.StatusTooManyRequests, "%d uploads are already outstanding; send them or let them expire", len(u.byID))
	}
	u.byID[slot.mediaID] = slot
	u.byToken[slot.token] = slot
	time.AfterFunc(ttl, func() { u.expire(slot) })
	return *slot, nil
}

// awaiting finds the slot a token may still fill. Callers hold mu.
func (u *uploadStore) awaiting(token string) (*uploadSlot, error) {
	slot, ok := u.byToken[token]
	if !ok || !time.Now().Before(slot.expires) {
		return nil, uploadErrorf(http.StatusNotFound, "invalid or expired upload link")
	}
	if slot.state != uploadAwaiting {
		return nil, uploadErrorf(http.StatusConflict, "this upload link has already been used")
	}
	return slot, nil
}

func (u *uploadStore) check(token string) error {
	u.mu.Lock()
	defer u.mu.Unlock()
	_, err := u.awaiting(token)
	return err
}

// receive fills a slot from body. A failed transfer leaves the slot open for
// another attempt; a successful one uses the token up.
func (u *uploadStore) receive(token string, body io.Reader) (uploadSlot, int64, error) {
	u.mu.Lock()
	slot, err := u.awaiting(token)
	if err != nil {
		u.mu.Unlock()
		return uploadSlot{}, 0, err
	}
	slot.state = uploadReceiving
	u.mu.Unlock()

	path, size, err := u.save(slot, body)

	u.mu.Lock()
	defer u.mu.Unlock()
	if err != nil {
		slot.state = uploadAwaiting
	} else {
		slot.state, slot.path = uploadReady, path
	}
	if u.dropIfExpired(slot) && err == nil {
		err = uploadErrorf(http.StatusGone, "the upload link expired before the transfer finished")
	}
	return *slot, size, err
}

func (u *uploadStore) save(slot *uploadSlot, body io.Reader) (path string, size int64, err error) {
	if err := os.MkdirAll(u.dir, 0o755); err != nil {
		return "", 0, fmt.Errorf("creating tmp dir: %v", err)
	}
	tmp, err := os.CreateTemp(u.dir, "upload-*"+slot.ext)
	if err != nil {
		return "", 0, fmt.Errorf("creating temp file: %v", err)
	}
	defer func() {
		if closeErr := tmp.Close(); err == nil && closeErr != nil {
			err = fmt.Errorf("saving upload: %v", closeErr)
		}
		if err != nil {
			os.Remove(tmp.Name())
		}
	}()

	size, err = io.Copy(tmp, io.LimitReader(body, u.maxBytes+1))
	if err != nil {
		return "", 0, uploadErrorf(http.StatusBadRequest, "receiving upload: %v", err)
	}
	if size > u.maxBytes {
		return "", 0, uploadErrorf(http.StatusRequestEntityTooLarge, "upload is larger than the %d byte limit", u.maxBytes)
	}
	if size == 0 {
		return "", 0, uploadErrorf(http.StatusBadRequest, "upload is empty")
	}
	head := make([]byte, 512)
	n, err := tmp.ReadAt(head, 0)
	if err != nil && err != io.EOF {
		return "", 0, fmt.Errorf("reading upload back: %v", err)
	}
	if sniffed := http.DetectContentType(head[:n]); !contentMatchesType(sniffed, slot.mimeType) {
		return "", 0, uploadErrorf(http.StatusUnsupportedMediaType, "the file looks like %s, not the declared %s", sniffed, slot.mimeType)
	}
	return tmp.Name(), size, nil
}

// claim reserves an uploaded file for one send. The caller must then either
// release it (the send was refused; the media_id stays usable) or consume it
// (the send was queued and now owns the file).
func (u *uploadStore) claim(mediaID string) (uploadSlot, error) {
	u.mu.Lock()
	defer u.mu.Unlock()
	slot, ok := u.byID[mediaID]
	if !ok || !time.Now().Before(slot.expires) {
		return uploadSlot{}, uploadErrorf(http.StatusNotFound, "unknown media_id: it has expired or was already sent")
	}
	switch slot.state {
	case uploadReady:
		slot.state = uploadClaimed
		return *slot, nil
	case uploadClaimed:
		return uploadSlot{}, uploadErrorf(http.StatusConflict, "media_id is already being sent")
	default:
		return uploadSlot{}, uploadErrorf(http.StatusBadRequest, "nothing has been uploaded for this media_id yet: PUT the file to its upload_url first")
	}
}

func (u *uploadStore) release(mediaID string) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if slot, ok := u.byID[mediaID]; ok {
		slot.state = uploadReady
		u.dropIfExpired(slot)
	}
}

func (u *uploadStore) consume(mediaID string) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if slot, ok := u.byID[mediaID]; ok {
		u.forget(slot)
	}
}

// expire runs once, at the slot's deadline. A slot mid-transfer or mid-send is
// left for receive or release to drop.
func (u *uploadStore) expire(slot *uploadSlot) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.byID[slot.mediaID] == slot && slot.state != uploadReceiving && slot.state != uploadClaimed {
		u.dropIfExpired(slot)
	}
}

// dropIfExpired discards a slot past its deadline with its file. Callers hold mu.
func (u *uploadStore) dropIfExpired(slot *uploadSlot) bool {
	if time.Now().Before(slot.expires) {
		return false
	}
	if slot.path != "" {
		os.Remove(slot.path)
	}
	u.forget(slot)
	return true
}

func (u *uploadStore) forget(slot *uploadSlot) {
	delete(u.byID, slot.mediaID)
	delete(u.byToken, slot.token)
}

// CreateUploadRequest is the body of POST /api/uploads.
type CreateUploadRequest struct {
	Filename   string `json:"filename"`
	MimeType   string `json:"mime_type"`
	TTLSeconds int    `json:"ttl_seconds"`
}

func registerUploadRoutes(mux *http.ServeMux, uploads *uploadStore) {
	mux.HandleFunc("POST /api/uploads", func(w http.ResponseWriter, r *http.Request) {
		var req CreateUploadRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeError(w, http.StatusBadRequest, "invalid request format")
			return
		}
		ttl := time.Duration(min(req.TTLSeconds, int(maxUploadTTL/time.Second))) * time.Second
		slot, err := uploads.create(req.Filename, req.MimeType, ttl)
		if err != nil {
			writeError(w, uploadStatus(err), "%v", err)
			return
		}
		writeJSON(w, http.StatusCreated, map[string]any{
			"media_id":     slot.mediaID,
			"upload_token": slot.token,
			"expires_at":   slot.expires.UTC().Format(time.RFC3339),
			"max_bytes":    uploads.maxBytes,
		})
	})

	// Lets the public side refuse a bad token before accepting any bytes.
	mux.HandleFunc("GET /api/uploads/{token}", func(w http.ResponseWriter, r *http.Request) {
		if err := uploads.check(r.PathValue("token")); err != nil {
			writeError(w, uploadStatus(err), "%v", err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"max_bytes": uploads.maxBytes})
	})

	mux.HandleFunc("PUT /api/uploads/{token}", func(w http.ResponseWriter, r *http.Request) {
		slot, size, err := uploads.receive(r.PathValue("token"), r.Body)
		if err != nil {
			writeError(w, uploadStatus(err), "%v", err)
			return
		}
		fmt.Printf("Received upload of %d bytes (%s)\n", size, slot.mimeType)
		writeJSON(w, http.StatusCreated, map[string]any{
			"success":    true,
			"media_id":   slot.mediaID,
			"bytes":      size,
			"expires_at": slot.expires.UTC().Format(time.RFC3339),
		})
	})
}
