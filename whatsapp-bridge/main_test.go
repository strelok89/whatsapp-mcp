package main

import (
	"bytes"
	"compress/zlib"
	"testing"

	waCommon "go.mau.fi/whatsmeow/proto/waCommon"
	waE2E "go.mau.fi/whatsmeow/proto/waE2E"
	waHistorySync "go.mau.fi/whatsmeow/proto/waHistorySync"
	waWeb "go.mau.fi/whatsmeow/proto/waWeb"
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
