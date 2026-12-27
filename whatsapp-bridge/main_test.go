package main

import (
	"bytes"
	"compress/zlib"
	"context"
	"database/sql"
	"encoding/base64"
	"net"
	"strings"
	"testing"

	"go.mau.fi/whatsmeow"
	waCommon "go.mau.fi/whatsmeow/proto/waCommon"
	waE2E "go.mau.fi/whatsmeow/proto/waE2E"
	waHistorySync "go.mau.fi/whatsmeow/proto/waHistorySync"
	waWeb "go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/proto"
)

func TestExtractAgyPrompt(t *testing.T) {
	cases := []struct {
		input      string
		wantPrompt string
		wantOK     bool
	}{
		{"!agy summarize this chat", "summarize this chat", true},
		{"  !AGY\nwhat happened today?  ", "what happened today?", true},
		{"!agy", "", false},
		{"!agy   ", "", false},
		{"!agyother foo", "", false},
		{"hello !agy foo", "", false},
		{"", "", false},
	}

	for _, tc := range cases {
		gotPrompt, gotOK := extractAgyPrompt(tc.input)
		if gotOK != tc.wantOK || gotPrompt != tc.wantPrompt {
			t.Errorf("extractAgyPrompt(%q) = (%q, %v), want (%q, %v)", tc.input, gotPrompt, gotOK, tc.wantPrompt, tc.wantOK)
		}
	}
}

func TestParseGroupHistoryBundle(t *testing.T) {
	chatJID := "120363000000000000@g.us"
	syncType := waHistorySync.HistorySync_RECENT
	msgText := "hello from history bundle"
	msgID := "MSG123"
	hs := &waHistorySync.HistorySync{
		SyncType: &syncType,
		Conversations: []*waHistorySync.Conversation{
			{
				ID: &chatJID,
				Messages: []*waHistorySync.HistorySyncMsg{
					{
						Message: &waWeb.WebMessageInfo{
							Key: &waCommon.MessageKey{
								RemoteJID: &chatJID,
								ID:        &msgID,
							},
							Message: &waE2E.Message{
								Conversation: &msgText,
							},
						},
					},
				},
			},
		},
	}
	rawHS, err := proto.Marshal(hs)
	if err != nil {
		t.Fatalf("proto.Marshal(HistorySync): %v", err)
	}
	var compressed bytes.Buffer
	zw := zlib.NewWriter(&compressed)
	if _, err := zw.Write(rawHS); err != nil {
		t.Fatalf("zlib write: %v", err)
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("zlib close: %v", err)
	}

	got, err := parseGroupHistoryBundle(compressed.Bytes(), chatJID)
	if err != nil {
		t.Fatalf("parseGroupHistoryBundle(zlib HistorySync) error = %v", err)
	}
	if len(got.GetConversations()) != 1 || got.GetConversations()[0].GetID() != chatJID {
		t.Fatalf("unexpected conversations: %+v", got.GetConversations())
	}

	// Also verify uncompressed single-Conversation payload fallback
	rawConv, err := proto.Marshal(hs.Conversations[0])
	if err != nil {
		t.Fatalf("proto.Marshal(Conversation): %v", err)
	}
	gotConv, err := parseGroupHistoryBundle(rawConv, chatJID)
	if err != nil {
		t.Fatalf("parseGroupHistoryBundle(raw Conversation) error = %v", err)
	}
	if len(gotConv.GetConversations()) != 1 || gotConv.GetConversations()[0].GetID() != chatJID {
		t.Fatalf("unexpected fallback conversations: %+v", gotConv.GetConversations())
	}
}

func TestDecodeMediaBase64(t *testing.T) {
	pngBytes := []byte{0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A, 0x00, 0x00, 0x00, 0x0D}
	encoded := base64.StdEncoding.EncodeToString(pngBytes)

	// Raw base64 with embedded newline
	got, mimeType, err := decodeMediaBase64(encoded[:4] + "\n" + encoded[4:])
	if err != nil {
		t.Fatalf("raw decode failed: %v", err)
	}
	if !bytes.Equal(got, pngBytes) {
		t.Fatalf("raw decode mismatch: got %x want %x", got, pngBytes)
	}
	if mimeType != "" {
		t.Fatalf("expected empty mime for raw base64, got %q", mimeType)
	}

	// Data URI with MIME type
	got, mimeType, err = decodeMediaBase64("data:image/jpg;base64," + encoded)
	if err != nil {
		t.Fatalf("data URI decode failed: %v", err)
	}
	if !bytes.Equal(got, pngBytes) {
		t.Fatalf("data URI decode mismatch")
	}
	if mimeType != "image/jpeg" {
		t.Fatalf("expected normalized image/jpeg, got %q", mimeType)
	}

	// Missing base64 token in data URI
	if _, _, err := decodeMediaBase64("data:image/png,abc"); err == nil {
		t.Fatalf("expected error for non-base64 data URI")
	}

	// Invalid base64
	if _, _, err := decodeMediaBase64("!!!not-base64!!!"); err == nil {
		t.Fatalf("expected error for invalid base64")
	}
}

func TestClassifyMedia(t *testing.T) {
	pngHeader := []byte{0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A, 0, 0, 0, 0}
	jpegHeader := []byte{0xFF, 0xD8, 0xFF, 0xE0, 0x00, 0x10, 'J', 'F', 'I', 'F', 0, 1}
	webpHeader := []byte{'R', 'I', 'F', 'F', 0x24, 0, 0, 0, 'W', 'E', 'B', 'P', 'V', 'P', '8', ' '}

	cases := []struct {
		name         string
		data         []byte
		filename     string
		explicitMime string
		wantType     whatsmeow.MediaType
		wantMime     string
	}{
		{"png magic no filename", pngHeader, "", "", whatsmeow.MediaImage, "image/png"},
		{"jpeg magic no ext", jpegHeader, "avatar", "", whatsmeow.MediaImage, "image/jpeg"},
		{"webp magic no ext", webpHeader, "", "", whatsmeow.MediaImage, "image/webp"},
		{"explicit jpeg mime overrides unknown ext", []byte("xyz"), "blob.bin", "image/jpeg", whatsmeow.MediaImage, "image/jpeg"},
		{"ogg filename", []byte("OggS"), "voice.ogg", "", whatsmeow.MediaAudio, "audio/ogg; codecs=opus"},
		{"mp4 filename", []byte{0, 0, 0, 0}, "clip.mp4", "", whatsmeow.MediaVideo, "video/mp4"},
		{"pdf document", []byte("%PDF-1.7"), "doc.pdf", "", whatsmeow.MediaDocument, "application/pdf"},
	}

	for _, tc := range cases {
		gotType, gotMime, gotName := classifyMedia(tc.data, tc.filename, tc.explicitMime)
		if gotType != tc.wantType || gotMime != tc.wantMime {
			t.Errorf("%s: classifyMedia = (%q, %q, %q), want (%q, %q)", tc.name, gotType, gotMime, gotName, tc.wantType, tc.wantMime)
		}
		if gotName == "" {
			t.Errorf("%s: expected non-empty output filename", tc.name)
		}
	}
}

func TestResolveMediaInputValidation(t *testing.T) {
	ctx := context.Background()

	// Multiple sources rejected
	_, err := resolveMediaInput(ctx, SendMessageRequest{
		Recipient:   "123@s.whatsapp.net",
		MediaPath:   "/tmp/a.jpg",
		MediaBase64: "AAAA",
	})
	if err == nil || !strings.Contains(err.Error(), "only one") {
		t.Fatalf("expected multiple-source error, got %v", err)
	}

	// Disallowed URL scheme rejected
	_, err = resolveMediaInput(ctx, SendMessageRequest{
		Recipient: "123@s.whatsapp.net",
		MediaURL:  "file:///etc/passwd",
	})
	if err == nil {
		t.Fatalf("expected error for file:// media_url")
	}

	// Base64 resolves cleanly with sanitized basename
	payload := base64.StdEncoding.EncodeToString([]byte{0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A})
	res, err := resolveMediaInput(ctx, SendMessageRequest{
		Recipient:   "123@s.whatsapp.net",
		MediaBase64: "data:image/png;base64," + payload,
		Filename:    "C:\\Users\\test\\avatar.png",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res == nil || res.MimeType != "image/png" {
		t.Fatalf("unexpected resolved media: %+v", res)
	}
	if res.Filename != "avatar.png" {
		t.Fatalf("expected sanitized filename %q, got %q", "avatar.png", res.Filename)
	}
}

func TestIsBlockedIP(t *testing.T) {
	blocked := []string{"127.0.0.1", "10.0.0.1", "192.168.1.10", "172.16.0.1", "169.254.169.254", "::1", "0.0.0.0"}
	for _, s := range blocked {
		if !isBlockedIP(net.ParseIP(s)) {
			t.Errorf("expected %s to be blocked", s)
		}
	}
	allowed := []string{"8.8.8.8", "1.1.1.1", "93.184.216.34"}
	for _, s := range allowed {
		if isBlockedIP(net.ParseIP(s)) {
			t.Errorf("expected %s to be allowed", s)
		}
	}
}

func TestBuildReplyContextInfo(t *testing.T) {
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	defer db.Close()

	_, err = db.Exec(`
		CREATE TABLE messages (
			id TEXT,
			chat_jid TEXT,
			sender TEXT,
			content TEXT,
			is_from_me BOOLEAN,
			media_type TEXT,
			filename TEXT
		)
	`)
	if err != nil {
		t.Fatalf("create table: %v", err)
	}

	_, err = db.Exec(`
		INSERT INTO messages (id, chat_jid, sender, content, is_from_me, media_type, filename)
		VALUES
			('MSG_TEXT', '120363000000000000@g.us', '972545417509', 'original text', 0, '', ''),
			('MSG_IMG', '972501112233@s.whatsapp.net', '972501112233', 'photo caption', 0, 'image', 'image.jpg')
	`)
	if err != nil {
		t.Fatalf("insert: %v", err)
	}

	store := &MessageStore{db: db}
	groupJID, _ := types.ParseJID("120363000000000000@g.us")
	ci, err := buildReplyContextInfo(context.Background(), nil, store, groupJID, "MSG_TEXT")
	if err != nil {
		t.Fatalf("buildReplyContextInfo group text failed: %v", err)
	}
	if ci.GetStanzaID() != "MSG_TEXT" {
		t.Fatalf("got stanza id %q", ci.GetStanzaID())
	}
	if ci.GetParticipant() != "972545417509@s.whatsapp.net" {
		t.Fatalf("got participant %q", ci.GetParticipant())
	}
	if ci.GetQuotedMessage().GetConversation() != "original text" {
		t.Fatalf("got quoted text %q", ci.GetQuotedMessage().GetConversation())
	}

	dmJID, _ := types.ParseJID("972501112233@s.whatsapp.net")
	ciImg, err := buildReplyContextInfo(context.Background(), nil, store, dmJID, "MSG_IMG")
	if err != nil {
		t.Fatalf("buildReplyContextInfo DM image failed: %v", err)
	}
	if ciImg.GetQuotedMessage().GetImageMessage().GetCaption() != "photo caption" {
		t.Fatalf("got quoted image caption %q", ciImg.GetQuotedMessage().GetImageMessage().GetCaption())
	}

	// Missing message returns error
	if _, err := buildReplyContextInfo(context.Background(), nil, store, dmJID, "DOES_NOT_EXIST"); err == nil {
		t.Fatalf("expected error for missing quoted message")
	}
}
