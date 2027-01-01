package main

import (
	"bytes"
	"compress/zlib"
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	waCommon "go.mau.fi/whatsmeow/proto/waCommon"
	waE2E "go.mau.fi/whatsmeow/proto/waE2E"
	waHistorySync "go.mau.fi/whatsmeow/proto/waHistorySync"
	waWeb "go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/util/gcmutil"
	"go.mau.fi/whatsmeow/util/hkdfutil"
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

func newTestPollStore(t *testing.T) *MessageStore {
	t.Helper()
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	_, err = db.Exec(`
		CREATE TABLE group_member_tags (
			chat_jid TEXT,
			user_jid TEXT,
			member_tag TEXT,
			updated_at INTEGER,
			PRIMARY KEY (chat_jid, user_jid)
		);
		CREATE TABLE polls (
			poll_message_id TEXT PRIMARY KEY,
			chat_jid TEXT NOT NULL,
			creator_jid TEXT,
			question TEXT,
			options_json TEXT,
			selectable_count INTEGER DEFAULT 0,
			enc_key BLOB,
			created_at TIMESTAMP
		);
		CREATE TABLE poll_votes (
			poll_message_id TEXT NOT NULL,
			chat_jid TEXT NOT NULL,
			voter_jid TEXT NOT NULL,
			selected_options_json TEXT,
			updated_at TIMESTAMP,
			PRIMARY KEY (poll_message_id, voter_jid)
		);
	`)
	if err != nil {
		t.Fatalf("create poll tables: %v", err)
	}
	return &MessageStore{db: db}
}

func TestExtractPollCreationVersions(t *testing.T) {
	makePoll := func(q string) *waE2E.PollCreationMessage {
		return &waE2E.PollCreationMessage{
			Name: proto.String(q),
			Options: []*waE2E.PollCreationMessage_Option{
				{OptionName: proto.String("Yes")},
				{OptionName: proto.String("No")},
			},
			SelectableOptionsCount: proto.Uint32(1),
		}
	}

	cases := []struct {
		name string
		msg  *waE2E.Message
		want string
	}{
		{"v1", &waE2E.Message{PollCreationMessage: makePoll("Q1")}, "Q1"},
		{"v2", &waE2E.Message{PollCreationMessageV2: makePoll("Q2")}, "Q2"},
		{"v3", &waE2E.Message{PollCreationMessageV3: makePoll("Q3")}, "Q3"},
		{"v4", &waE2E.Message{PollCreationMessageV4: &waE2E.FutureProofMessage{Message: &waE2E.Message{PollCreationMessage: makePoll("Q4")}}}, "Q4"},
		{"v5", &waE2E.Message{PollCreationMessageV5: makePoll("Q5")}, "Q5"},
		{"v6", &waE2E.Message{PollCreationMessageV6: makePoll("Q6")}, "Q6"},
	}

	for _, tc := range cases {
		p := extractPollCreation(tc.msg)
		if p == nil || p.GetName() != tc.want {
			t.Fatalf("%s: extractPollCreation = %v, want name %q", tc.name, p, tc.want)
		}
		if got := extractTextContent(tc.msg); got != "[Poll]: "+tc.want {
			t.Fatalf("%s: extractTextContent = %q, want %q", tc.name, got, "[Poll]: "+tc.want)
		}
	}
}

func TestUpsertAndGetPollPreservesSecretAndOptions(t *testing.T) {
	store := newTestPollStore(t)
	created := time.Date(2026, 12, 29, 8, 25, 5, 0, time.UTC)
	secret := bytes.Repeat([]byte{0x42}, 32)

	err := store.UpsertPoll(PollRecord{
		PollMessageID:   "POLL_1",
		ChatJID:         "120363423453218068@g.us",
		CreatorJID:      "972501112233@s.whatsapp.net",
		Question:        "Откуда ты приехал в Израиль?",
		Options:         []string{"Россия", "Украина", "Беларусь"},
		SelectableCount: 1,
		EncKey:          secret,
		CreatedAt:       created,
	})
	if err != nil {
		t.Fatalf("UpsertPoll: %v", err)
	}

	// Subsequent partial upsert with empty secret/options must not wipe existing values
	err = store.UpsertPoll(PollRecord{
		PollMessageID: "POLL_1",
		ChatJID:       "120363423453218068@g.us",
		Question:      "Откуда ты приехал в Израиль?",
		CreatedAt:     created.Add(time.Hour),
	})
	if err != nil {
		t.Fatalf("UpsertPoll partial: %v", err)
	}

	got, err := store.GetPoll("POLL_1")
	if err != nil {
		t.Fatalf("GetPoll: %v", err)
	}
	if !bytes.Equal(got.EncKey, secret) {
		t.Fatalf("EncKey mismatch: got %x want %x", got.EncKey, secret)
	}
	if len(got.Options) != 3 || got.Options[0] != "Россия" || got.Options[2] != "Беларусь" {
		t.Fatalf("unexpected options: %+v", got.Options)
	}
	if got.SelectableCount != 1 {
		t.Fatalf("got selectable_count %d, want 1", got.SelectableCount)
	}
	if !got.CreatedAt.Equal(created) {
		t.Fatalf("expected original created_at %v, got %v", created, got.CreatedAt)
	}
}

func TestMatchPollOptionHashesAndVoteOrdering(t *testing.T) {
	options := []string{"Россия", "Украина", "Другое"}
	hashes := whatsmeow.HashPollOptions([]string{"Украина", "Россия", "Украина"})
	matched := matchPollOptionHashes(options, hashes)
	if len(matched) != 2 || matched[0] != "Украина" || matched[1] != "Россия" {
		t.Fatalf("unexpected matched options: %+v", matched)
	}

	emptyMatched := matchPollOptionHashes(options, nil)
	if emptyMatched == nil || len(emptyMatched) != 0 {
		t.Fatalf("expected non-nil empty slice, got %#v", emptyMatched)
	}
	rawJSON, _ := json.Marshal(emptyMatched)
	if string(rawJSON) != "[]" {
		t.Fatalf("expected JSON [], got %s", string(rawJSON))
	}

	store := newTestPollStore(t)
	_ = store.UpsertPoll(PollRecord{
		PollMessageID: "POLL_2",
		ChatJID:       "120363423453218068@g.us",
		Question:      "Откуда?",
		Options:       options,
		CreatedAt:     time.Date(2026, 12, 29, 8, 25, 0, 0, time.UTC),
	})

	t1 := time.Date(2026, 12, 29, 8, 30, 0, 0, time.UTC)
	t2 := time.Date(2026, 12, 29, 8, 35, 0, 0, time.UTC)
	t0 := time.Date(2026, 12, 29, 8, 28, 0, 0, time.UTC)

	// Initial vote at t1
	updated, err := store.UpsertPollVote("POLL_2", "120363423453218068@g.us", "972500000001@s.whatsapp.net", []string{"Россия"}, t1)
	if err != nil || !updated {
		t.Fatalf("initial vote failed: updated=%v err=%v", updated, err)
	}

	// Out-of-order older vote at t0 must NOT overwrite t1
	updated, err = store.UpsertPollVote("POLL_2", "120363423453218068@g.us", "972500000001@s.whatsapp.net", []string{"Другое"}, t0)
	if err != nil || updated {
		t.Fatalf("expected older vote to be ignored: updated=%v err=%v", updated, err)
	}

	// Newer vote at t2 updates selection
	updated, err = store.UpsertPollVote("POLL_2", "120363423453218068@g.us", "972500000001@s.whatsapp.net", []string{"Украина"}, t2)
	if err != nil || !updated {
		t.Fatalf("newer vote failed: updated=%v err=%v", updated, err)
	}

	// Clear vote at t2+1m stores []
	t3 := t2.Add(time.Minute)
	updated, err = store.UpsertPollVote("POLL_2", "120363423453218068@g.us", "972500000001@s.whatsapp.net", []string{}, t3)
	if err != nil || !updated {
		t.Fatalf("clear vote failed: updated=%v err=%v", updated, err)
	}

	// Verify older vote at t2 does NOT restore selection after clear
	updated, err = store.UpsertPollVote("POLL_2", "120363423453218068@g.us", "972500000001@s.whatsapp.net", []string{"Россия"}, t2)
	if err != nil || updated {
		t.Fatalf("expected stale vote after clear to be ignored: updated=%v err=%v", updated, err)
	}

	var storedJSON string
	if err := store.db.QueryRow("SELECT selected_options_json FROM poll_votes WHERE poll_message_id = 'POLL_2' AND voter_jid = '972500000001@s.whatsapp.net'").Scan(&storedJSON); err != nil {
		t.Fatalf("query stored vote: %v", err)
	}
	if storedJSON != "[]" {
		t.Fatalf("expected cleared vote JSON '[]', got %q", storedJSON)
	}

	// Add a second active voter and verify buildPollResultsResponse counts & filters
	_, _ = store.UpsertPollVote("POLL_2", "120363423453218068@g.us", "972500000002@s.whatsapp.net", []string{"Россия"}, t3)
	resp, err := buildPollResultsResponse(context.Background(), nil, store, "120363423453218068@g.us", "", "откуда")
	if err != nil {
		t.Fatalf("buildPollResultsResponse: %v", err)
	}
	if !resp.Success || resp.PollCount != 1 {
		t.Fatalf("unexpected response: %+v", resp)
	}
	pr := resp.Polls[0]
	if pr.TotalVoters != 1 {
		t.Fatalf("expected 1 active voter, got %d", pr.TotalVoters)
	}
	if pr.Counts["Россия"] != 1 || pr.Counts["Украина"] != 0 || pr.Counts["Другое"] != 0 {
		t.Fatalf("unexpected counts: %+v", pr.Counts)
	}
	if len(pr.Votes) != 2 {
		t.Fatalf("expected 2 vote rows (including cleared), got %d", len(pr.Votes))
	}
}

func TestDecryptPollVoteWithSecretRoundTrip(t *testing.T) {
	origID := "POLL_CRYPTO_1"
	origSender, _ := types.ParseJID("972501111111@s.whatsapp.net")
	modSender, _ := types.ParseJID("972502222222@s.whatsapp.net")
	baseSecret := bytes.Repeat([]byte{0x7A}, 32)
	options := []string{"Alpha", "Beta", "Gamma"}

	voteProto := &waE2E.PollVoteMessage{
		SelectedOptions: whatsmeow.HashPollOptions([]string{"Beta"}),
	}
	plaintext, err := proto.Marshal(voteProto)
	if err != nil {
		t.Fatalf("marshal vote: %v", err)
	}

	useCaseSecret := append([]byte(origID), origSender.String()...)
	useCaseSecret = append(useCaseSecret, modSender.String()...)
	useCaseSecret = append(useCaseSecret, whatsmeow.EncSecretPollVote...)
	key := hkdfutil.SHA256(baseSecret, nil, useCaseSecret, 32)
	iv := bytes.Repeat([]byte{0x11}, 12)
	aad := []byte(fmt.Sprintf("%s\x00%s", origID, modSender.String()))
	ciphertext, err := gcmutil.Encrypt(key, iv, plaintext, aad)
	if err != nil {
		t.Fatalf("encrypt vote: %v", err)
	}

	gotVote, err := decryptPollVoteWithSecret(origID, origSender, modSender, ciphertext, iv, baseSecret)
	if err != nil {
		t.Fatalf("decryptPollVoteWithSecret: %v", err)
	}
	matched := matchPollOptionHashes(options, gotVote.GetSelectedOptions())
	if len(matched) != 1 || matched[0] != "Beta" {
		t.Fatalf("expected [Beta], got %+v", matched)
	}
}

func TestStoreHistoryPollUpdates(t *testing.T) {
	store := newTestPollStore(t)
	options := []string{"Option A", "Option B"}
	poll := &PollRecord{
		PollMessageID: "POLL_HIST_1",
		ChatJID:       "120363423453218068@g.us",
		Question:      "History poll",
		Options:       options,
		CreatedAt:     time.Date(2026, 12, 29, 8, 25, 0, 0, time.UTC),
	}
	if err := store.UpsertPoll(*poll); err != nil {
		t.Fatalf("UpsertPoll: %v", err)
	}

	voter := "972503333333@s.whatsapp.net"
	ts := time.Date(2026, 12, 29, 9, 0, 0, 0, time.UTC)
	updates := []*waWeb.PollUpdate{
		{
			PollUpdateMessageKey: &waCommon.MessageKey{
				RemoteJID:   proto.String(poll.ChatJID),
				Participant: proto.String(voter),
				FromMe:      proto.Bool(false),
				ID:          proto.String("VOTE_1"),
			},
			Vote: &waE2E.PollVoteMessage{
				SelectedOptions: whatsmeow.HashPollOptions([]string{"Option B"}),
			},
			SenderTimestampMS: proto.Int64(ts.UnixMilli()),
		},
	}

	storeHistoryPollUpdates(context.Background(), nil, store, poll, poll.ChatJID, updates, ts, nil)

	resp, err := buildPollResultsResponse(context.Background(), nil, store, poll.ChatJID, poll.PollMessageID, "")
	if err != nil {
		t.Fatalf("buildPollResultsResponse: %v", err)
	}
	if resp.PollCount != 1 || resp.Polls[0].Counts["Option B"] != 1 || resp.Polls[0].Counts["Option A"] != 0 {
		t.Fatalf("unexpected history poll results: %+v", resp)
	}
	if len(resp.Polls[0].Votes) != 1 || resp.Polls[0].Votes[0].VoterJID != voter {
		t.Fatalf("unexpected votes: %+v", resp.Polls[0].Votes)
	}
}

func TestSanitizeDownloadFilename(t *testing.T) {
	cases := []struct {
		in      string
		want    string
		wantErr bool
	}{
		{"01_Reel_Body_V2.STL", "01_Reel_Body_V2.STL", false},
		{"../../etc/passwd", "passwd", false},
		{`..\secret\file.pdf`, "file.pdf", false},
		{"", "", true},
		{".", "", true},
		{"..", "", true},
		{"bad\x00name.stl", "", true},
	}
	for _, tc := range cases {
		got, err := sanitizeDownloadFilename(tc.in)
		if tc.wantErr {
			if err == nil {
				t.Errorf("sanitizeDownloadFilename(%q) expected error, got %q", tc.in, got)
			}
			continue
		}
		if err != nil || got != tc.want {
			t.Errorf("sanitizeDownloadFilename(%q) = (%q, %v), want (%q, nil)", tc.in, got, err, tc.want)
		}
	}
}

func TestResolveSafeStorePathUnder(t *testing.T) {
	root := t.TempDir()

	chatDir, localPath, err := resolveSafeStorePathUnder(root, "56942810628351@lid", "01_Reel_Body_V2.STL")
	if err != nil {
		t.Fatalf("valid path rejected: %v", err)
	}
	if filepath.Base(chatDir) != "56942810628351@lid" {
		t.Fatalf("unexpected chatDir: %s", chatDir)
	}
	if filepath.Base(localPath) != "01_Reel_Body_V2.STL" {
		t.Fatalf("unexpected localPath: %s", localPath)
	}

	// Device JID containing ':' should be normalized cleanly.
	chatDir, _, err = resolveSafeStorePathUnder(root, "12345:2@s.whatsapp.net", "doc.pdf")
	if err != nil {
		t.Fatalf("colon JID rejected: %v", err)
	}
	if filepath.Base(chatDir) != "12345_2@s.whatsapp.net" {
		t.Fatalf("expected colon replaced with underscore, got %s", chatDir)
	}

	// Traversal chat_jid values must fail.
	for _, badJID := range []string{"", ".", "..", "../escape", `..\escape`, "a/b", "a\x00b"} {
		if _, _, err := resolveSafeStorePathUnder(root, badJID, "ok.stl"); err == nil {
			t.Errorf("expected error for bad chatJID %q", badJID)
		}
	}
}
