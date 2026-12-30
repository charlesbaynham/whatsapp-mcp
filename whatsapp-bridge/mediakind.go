package main

import (
	"fmt"
	"mime"
	"path/filepath"
	"strings"

	"go.mau.fi/whatsmeow"
)

// mediaKind is how WhatsApp is told to present a file.
type mediaKind struct {
	media whatsmeow.MediaType
	mime  string
}

// mediaKinds is keyed by file extension; anything else goes as a document.
var mediaKinds = map[string]mediaKind{
	"jpg":  {whatsmeow.MediaImage, "image/jpeg"},
	"jpeg": {whatsmeow.MediaImage, "image/jpeg"},
	"png":  {whatsmeow.MediaImage, "image/png"},
	"gif":  {whatsmeow.MediaImage, "image/gif"},
	"webp": {whatsmeow.MediaImage, "image/webp"},
	"ogg":  {whatsmeow.MediaAudio, "audio/ogg; codecs=opus"},
	"mp4":  {whatsmeow.MediaVideo, "video/mp4"},
	"avi":  {whatsmeow.MediaVideo, "video/avi"},
	"mov":  {whatsmeow.MediaVideo, "video/quicktime"},
}

func mediaKindForPath(path string) mediaKind {
	if kind, ok := mediaKinds[lowerExt(path)]; ok {
		return kind
	}
	return mediaKind{whatsmeow.MediaDocument, "application/octet-stream"}
}

func lowerExt(path string) string {
	return strings.TrimPrefix(strings.ToLower(filepath.Ext(path)), ".")
}

// extensionForMIME gives a declared type an extension when the filename has
// none that mediaKinds knows.
var extensionForMIME = map[string]string{
	"image/jpeg": ".jpg", "image/png": ".png", "image/gif": ".gif", "image/webp": ".webp",
	"audio/ogg": ".ogg", "video/mp4": ".mp4", "video/quicktime": ".mov",
}

// uploadMIMETypes are the accepted types beyond image/*, audio/* and video/*;
// an entry ending in "." is a prefix.
var uploadMIMETypes = []string{
	"application/pdf", "application/zip", "application/json", "application/rtf",
	"application/epub+zip", "application/msword", "application/gpx+xml",
	"application/vnd.ms-", "application/vnd.openxmlformats-officedocument.", "application/vnd.oasis.opendocument.",
	"text/plain", "text/csv", "text/markdown", "text/calendar", "text/vcard",
}

func uploadMIMEAllowed(mimeType string) bool {
	switch topLevelType(mimeType) {
	case "image":
		return mimeType != "image/svg+xml" // a document that can carry script
	case "audio", "video":
		return true
	}
	for _, allowed := range uploadMIMETypes {
		if mimeType == allowed || (strings.HasSuffix(allowed, ".") || strings.HasSuffix(allowed, "-")) && strings.HasPrefix(mimeType, allowed) {
			return true
		}
	}
	return false
}

func topLevelType(mimeType string) string {
	top, _, _ := strings.Cut(mimeType, "/")
	return top
}

// parseUploadType checks a declared MIME type against the allowlist and the
// filename, and returns it normalised with the extension to store the file
// under, which is what later decides how it is sent.
func parseUploadType(filename, declared string) (mimeType, ext string, err error) {
	mimeType, _, err = mime.ParseMediaType(declared)
	if err != nil {
		return "", "", fmt.Errorf("invalid mime_type %q", declared)
	}
	if mimeType == "image/jpg" {
		mimeType = "image/jpeg"
	}
	if !uploadMIMEAllowed(mimeType) {
		return "", "", fmt.Errorf("mime_type %q is not accepted: use an image, audio, video, PDF, Office, zip or plain-text type", mimeType)
	}
	if kind, known := mediaKinds[lowerExt(filename)]; known {
		implied, _, _ := mime.ParseMediaType(kind.mime)
		if topLevelType(implied) != topLevelType(mimeType) || (kind.media == whatsmeow.MediaImage && implied != mimeType) {
			return "", "", fmt.Errorf("filename %q does not match mime_type %q", filename, mimeType)
		}
		return mimeType, filepath.Ext(filename), nil
	}
	if ext, ok := extensionForMIME[mimeType]; ok {
		return mimeType, ext, nil
	}
	return mimeType, filepath.Ext(filename), nil
}

// contentMatchesType compares a file's sniffed type with the declared one,
// strictly for the formats sniffing identifies reliably. For the rest it only
// catches text (an error page, say) uploaded as media.
func contentMatchesType(sniffed, declared string) bool {
	sniffed, _, _ = mime.ParseMediaType(sniffed)
	switch declared {
	case "image/jpeg", "image/png", "image/gif", "image/webp", "application/pdf":
		return sniffed == declared
	}
	switch topLevelType(declared) {
	case "image", "audio", "video":
		return topLevelType(sniffed) != "text"
	}
	return true
}
