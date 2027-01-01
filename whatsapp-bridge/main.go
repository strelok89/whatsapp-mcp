package main

import (
	"bytes"
	"compress/zlib"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"image"
	_ "image/gif"
	_ "image/jpeg"
	_ "image/png"
	"io"
	"math"
	"math/rand"
	"mime"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"path"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"syscall"
	"time"

	_ "github.com/mattn/go-sqlite3"
	"github.com/mdp/qrterminal"

	"go.mau.fi/whatsmeow"
	waProto "go.mau.fi/whatsmeow/binary/proto"
	waE2E "go.mau.fi/whatsmeow/proto/waE2E"
	waHistorySync "go.mau.fi/whatsmeow/proto/waHistorySync"
	waWeb "go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"go.mau.fi/whatsmeow/util/gcmutil"
	"go.mau.fi/whatsmeow/util/hkdfutil"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
)

// Message represents a chat message for our client
type Message struct {
	Time      time.Time
	Sender    string
	Content   string
	IsFromMe  bool
	MediaType string
	Filename  string
}

var (
	bridgeStartTime      = time.Now()
	botSentIDs           sync.Map
	chatAgyLocks         sync.Map
	groupTagSyncCooldown sync.Map
)

func getAgyTriggerPrefix() string {
	prefix := strings.TrimSpace(os.Getenv("AGY_TRIGGER_PREFIX"))
	if prefix == "" {
		return "!agy"
	}
	return prefix
}

func extractAgyPrompt(content string) (string, bool) {
	trimmed := strings.TrimSpace(content)
	prefix := getAgyTriggerPrefix()
	if len(trimmed) <= len(prefix) {
		return "", false
	}
	if !strings.EqualFold(trimmed[:len(prefix)], prefix) {
		return "", false
	}
	next := trimmed[len(prefix)]
	if next != ' ' && next != '\t' && next != '\n' && next != '\r' {
		return "", false
	}
	prompt := strings.TrimSpace(trimmed[len(prefix):])
	if prompt == "" {
		return "", false
	}
	return prompt, true
}

func findAgyBinary() (string, error) {
	if p, err := exec.LookPath("agy"); err == nil {
		return p, nil
	}
	if localAppData := os.Getenv("LOCALAPPDATA"); localAppData != "" {
		candidate := filepath.Join(localAppData, "agy", "bin", "agy.exe")
		if _, err := os.Stat(candidate); err == nil {
			return candidate, nil
		}
	}
	if home, err := os.UserHomeDir(); err == nil {
		candidate := filepath.Join(home, ".gemini", "antigravity-cli", "bin", "agy.exe")
		if _, err := os.Stat(candidate); err == nil {
			return candidate, nil
		}
	}
	return "", fmt.Errorf("agy executable not found in PATH")
}

func runAgyAndReply(client *whatsmeow.Client, chatJID, chatName, prompt string, logger waLog.Logger) {
	lockVal, _ := chatAgyLocks.LoadOrStore(chatJID, &sync.Mutex{})
	mu := lockVal.(*sync.Mutex)
	mu.Lock()
	defer mu.Unlock()

	agyBin, err := findAgyBinary()
	if err != nil {
		logger.Warnf("Cannot run !agy trigger: %v", err)
		return
	}

	fullPrompt := fmt.Sprintf(
		"Triggered from WhatsApp chat %q (JID: %s).\nRespond concisely as plain text suitable for a WhatsApp reply.\n\nUser request:\n%s",
		chatName, chatJID, prompt,
	)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	cmd := exec.CommandContext(ctx, agyBin, "-p", fullPrompt, "--output-format", "json", "--dangerously-skip-permissions")
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	logger.Infof("Running !agy trigger in %s", chatJID)
	runErr := cmd.Run()

	var agyResult struct {
		Status   string `json:"status"`
		Response string `json:"response"`
		Error    string `json:"error"`
	}
	rawOut := strings.TrimSpace(stdout.String())
	reply := ""
	if rawOut != "" && json.Unmarshal([]byte(rawOut), &agyResult) == nil {
		reply = strings.TrimSpace(agyResult.Response)
		if reply == "" && agyResult.Error != "" {
			reply = fmt.Sprintf("agy error (%s): %s", agyResult.Status, agyResult.Error)
		} else if reply == "" && agyResult.Status != "" && agyResult.Status != "SUCCESS" {
			reply = fmt.Sprintf("agy finished with status: %s", agyResult.Status)
		}
	} else {
		reply = rawOut
	}

	if reply == "" {
		errText := strings.TrimSpace(stderr.String())
		if runErr != nil {
			reply = fmt.Sprintf("agy error: %v", runErr)
			if errText != "" {
				reply = fmt.Sprintf("agy error: %v (%s)", runErr, errText)
			}
		} else if errText != "" {
			reply = fmt.Sprintf("agy stderr: %s", errText)
		} else {
			reply = "(agy returned an empty response)"
		}
	}

	reply = "🤖 [Gemini Bot]: " + reply

	recipientJID, err := parseRecipientJID(chatJID)
	if err != nil {
		logger.Warnf("Failed to parse chat JID for !agy reply: %v", err)
		return
	}

	resp, err := client.SendMessage(context.Background(), recipientJID, &waProto.Message{
		Conversation: proto.String(reply),
	})
	if err != nil {
		logger.Warnf("Failed to send !agy reply to %s: %v", chatJID, err)
		return
	}
	if resp.ID != "" {
		botSentIDs.Store(resp.ID, true)
	}
}

// Database handler for storing message history
type MessageStore struct {
	db *sql.DB
}

// Initialize message store
func NewMessageStore() (*MessageStore, error) {
	// Create directory for database if it doesn't exist
	if err := os.MkdirAll("store", 0755); err != nil {
		return nil, fmt.Errorf("failed to create store directory: %v", err)
	}

	// Open SQLite database for messages
	db, err := sql.Open("sqlite3", "file:store/messages.db?_foreign_keys=on")
	if err != nil {
		return nil, fmt.Errorf("failed to open message database: %v", err)
	}

	// Create tables if they don't exist
	_, err = db.Exec(`
		CREATE TABLE IF NOT EXISTS chats (
			jid TEXT PRIMARY KEY,
			name TEXT,
			last_message_time TIMESTAMP,
			unread_count INTEGER NOT NULL DEFAULT 0
		);
		
		CREATE TABLE IF NOT EXISTS messages (
			id TEXT,
			chat_jid TEXT,
			sender TEXT,
			content TEXT,
			timestamp TIMESTAMP,
			is_from_me BOOLEAN,
			media_type TEXT,
			filename TEXT,
			url TEXT,
			media_key BLOB,
			file_sha256 BLOB,
			file_enc_sha256 BLOB,
			file_length INTEGER,
			PRIMARY KEY (id, chat_jid),
			FOREIGN KEY (chat_jid) REFERENCES chats(jid)
		);

		CREATE TABLE IF NOT EXISTS group_member_tags (
			chat_jid TEXT,
			user_jid TEXT,
			member_tag TEXT,
			updated_at INTEGER,
			PRIMARY KEY (chat_jid, user_jid)
		);

		CREATE TABLE IF NOT EXISTS message_edits (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			message_id TEXT,
			chat_jid TEXT,
			version INTEGER,
			content TEXT,
			edited_at TIMESTAMP,
			UNIQUE(message_id, chat_jid, version)
		);

		CREATE TABLE IF NOT EXISTS polls (
			poll_message_id TEXT PRIMARY KEY,
			chat_jid TEXT NOT NULL,
			creator_jid TEXT,
			question TEXT,
			options_json TEXT,
			selectable_count INTEGER DEFAULT 0,
			enc_key BLOB,
			created_at TIMESTAMP
		);

		CREATE TABLE IF NOT EXISTS poll_votes (
			poll_message_id TEXT NOT NULL,
			chat_jid TEXT NOT NULL,
			voter_jid TEXT NOT NULL,
			selected_options_json TEXT,
			updated_at TIMESTAMP,
			PRIMARY KEY (poll_message_id, voter_jid)
		);
	`)
	if err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to create tables: %v", err)
	}

	// Migrate existing chats table to include unread_count if missing
	_, err = db.Exec("ALTER TABLE chats ADD COLUMN unread_count INTEGER NOT NULL DEFAULT 0")
	if err != nil && !strings.Contains(err.Error(), "duplicate column name") {
		db.Close()
		return nil, fmt.Errorf("failed to migrate chats table: %v", err)
	}

	// Migrate existing messages table to include deleted_at if missing
	_, err = db.Exec("ALTER TABLE messages ADD COLUMN deleted_at TIMESTAMP")
	if err != nil && !strings.Contains(err.Error(), "duplicate column name") {
		db.Close()
		return nil, fmt.Errorf("failed to migrate messages table: %v", err)
	}

	return &MessageStore{db: db}, nil
}

// Close the database connection
func (store *MessageStore) Close() error {
	return store.db.Close()
}

// Store a chat in the database
func (store *MessageStore) StoreChat(jid, name string, lastMessageTime time.Time) error {
	_, err := store.db.Exec(
		`INSERT INTO chats (jid, name, last_message_time) VALUES (?, ?, ?)
		 ON CONFLICT(jid) DO UPDATE SET
			name = COALESCE(NULLIF(excluded.name, ''), chats.name),
			last_message_time = CASE
				WHEN chats.last_message_time IS NULL OR excluded.last_message_time > chats.last_message_time THEN excluded.last_message_time
				ELSE chats.last_message_time
			END`,
		jid, name, lastMessageTime,
	)
	return err
}

// SetUnreadCount sets the unread message count for a chat
func (store *MessageStore) SetUnreadCount(jid string, count int) error {
	if count < 0 {
		count = 0
	}
	_, err := store.db.Exec("UPDATE chats SET unread_count = ? WHERE jid = ?", count, jid)
	return err
}

// IncrementUnreadCount increments the unread message count for a chat
func (store *MessageStore) IncrementUnreadCount(jid string) error {
	_, err := store.db.Exec("UPDATE chats SET unread_count = COALESCE(unread_count, 0) + 1 WHERE jid = ?", jid)
	return err
}

// MarkUnreadIfZero sets unread_count to 1 if it is currently 0
func (store *MessageStore) MarkUnreadIfZero(jid string) error {
	_, err := store.db.Exec("UPDATE chats SET unread_count = CASE WHEN COALESCE(unread_count, 0) = 0 THEN 1 ELSE unread_count END WHERE jid = ?", jid)
	return err
}

// UpdateMessageContent updates the content of an existing message in messages.db
func (store *MessageStore) UpdateMessageContent(id, chatJID, content string) error {
	_, err := store.db.Exec(
		"UPDATE messages SET content = ? WHERE id = ? AND chat_jid = ?",
		content, id, chatJID,
	)
	return err
}

// AppendMessageEdit preserves all versions of an edited message in message_edits
// and appends the new edit to messages.content so searches and reads see every version.
func (store *MessageStore) AppendMessageEdit(id, chatJID, editedText string, editedAt time.Time) error {
	if id == "" || chatJID == "" || editedText == "" {
		return nil
	}
	if editedAt.IsZero() {
		editedAt = time.Now()
	}

	var existing string
	var origTimestamp time.Time
	err := store.db.QueryRow(
		"SELECT COALESCE(content, ''), timestamp FROM messages WHERE id = ? AND chat_jid = ?",
		id, chatJID,
	).Scan(&existing, &origTimestamp)
	if err != nil {
		// Message wasn't in DB yet; nothing to append against
		return nil
	}

	var maxVersion int
	_ = store.db.QueryRow(
		"SELECT COALESCE(MAX(version), 0) FROM message_edits WHERE message_id = ? AND chat_jid = ?",
		id, chatJID,
	).Scan(&maxVersion)

	if maxVersion == 0 && existing != "" {
		_, _ = store.db.Exec(
			"INSERT OR IGNORE INTO message_edits (message_id, chat_jid, version, content, edited_at) VALUES (?, ?, 1, ?, ?)",
			id, chatJID, existing, origTimestamp,
		)
		maxVersion = 1
	}

	if maxVersion > 0 {
		var latestContent string
		if err := store.db.QueryRow(
			"SELECT content FROM message_edits WHERE message_id = ? AND chat_jid = ? AND version = ?",
			id, chatJID, maxVersion,
		).Scan(&latestContent); err == nil && latestContent == editedText {
			return nil
		}
	}

	nextVersion := maxVersion + 1
	if _, err := store.db.Exec(
		"INSERT INTO message_edits (message_id, chat_jid, version, content, edited_at) VALUES (?, ?, ?, ?, ?)",
		id, chatJID, nextVersion, editedText, editedAt,
	); err != nil {
		return err
	}

	newContent := editedText
	if strings.TrimSpace(existing) != "" {
		newContent = existing + fmt.Sprintf("\n[Edited %s]: %s", editedAt.Format("2006-01-02 15:04:05"), editedText)
	}
	return store.UpdateMessageContent(id, chatJID, newContent)
}

// MarkMessageDeleted marks a message as deleted in messages.db without removing its original content.
func (store *MessageStore) MarkMessageDeleted(id, chatJID string, deletedAt time.Time) error {
	if id == "" || chatJID == "" {
		return nil
	}
	if deletedAt.IsZero() {
		deletedAt = time.Now()
	}

	var existing string
	err := store.db.QueryRow(
		"SELECT COALESCE(content, '') FROM messages WHERE id = ? AND chat_jid = ?",
		id, chatJID,
	).Scan(&existing)
	if err != nil {
		// Message wasn't in DB
		return nil
	}

	marker := fmt.Sprintf("[Deleted %s]", deletedAt.Format("2006-01-02 15:04:05"))
	newContent := existing
	if !strings.Contains(existing, "[Deleted ") {
		if strings.TrimSpace(existing) != "" {
			newContent = existing + "\n" + marker
		} else {
			newContent = marker
		}
	}

	_, err = store.db.Exec(
		"UPDATE messages SET content = ?, deleted_at = COALESCE(deleted_at, ?) WHERE id = ? AND chat_jid = ?",
		newContent, deletedAt, id, chatJID,
	)
	return err
}

// UpsertGroupMemberTag stores or updates a member's group tag in group_member_tags.
// Empty tags are ignored so sync/backfill responses never overwrite existing non-empty tags.
func (store *MessageStore) UpsertGroupMemberTag(chatJID, userJID, tag string, updatedAt int64) error {
	tag = strings.TrimSpace(tag)
	if chatJID == "" || userJID == "" || tag == "" {
		return nil
	}
	_, err := store.db.Exec(
		`INSERT INTO group_member_tags (chat_jid, user_jid, member_tag, updated_at)
		 VALUES (?, ?, ?, ?)
		 ON CONFLICT(chat_jid, user_jid) DO UPDATE SET
			member_tag = excluded.member_tag,
			updated_at = excluded.updated_at
		 WHERE excluded.updated_at >= group_member_tags.updated_at OR group_member_tags.updated_at IS NULL`,
		chatJID, userJID, tag, updatedAt,
	)
	return err
}

// GetLatestMessageAnchor returns the newest stored message ID, is_from_me, and timestamp for a chat.
func (store *MessageStore) GetLatestMessageAnchor(chatJID string) (string, bool, time.Time, bool) {
	var msgID string
	var isFromMe bool
	var ts time.Time
	err := store.db.QueryRow(
		`SELECT id, is_from_me, timestamp FROM messages
		 WHERE chat_jid = ? AND id != ''
		 ORDER BY timestamp DESC LIMIT 1`,
		chatJID,
	).Scan(&msgID, &isFromMe, &ts)
	if err != nil || msgID == "" {
		return "", false, time.Time{}, false
	}
	return msgID, isFromMe, ts, true
}

// ListGroupsNeedingTagBackfill returns group JIDs that have messages but no stored member tags yet.
func (store *MessageStore) ListGroupsNeedingTagBackfill() ([]string, error) {
	rows, err := store.db.Query(
		`SELECT DISTINCT m.chat_jid
		 FROM messages m
		 WHERE m.chat_jid LIKE '%@g.us'
		   AND NOT EXISTS (
			   SELECT 1 FROM group_member_tags t
			   WHERE t.chat_jid = m.chat_jid AND t.member_tag != ''
		   )`,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var jids []string
	for rows.Next() {
		var jid string
		if err := rows.Scan(&jid); err == nil && jid != "" {
			jids = append(jids, jid)
		}
	}
	return jids, nil
}

// GetGroupMemberTags returns a map of user_jid (and user part) -> member_tag for a group
func (store *MessageStore) GetGroupMemberTags(chatJID string) (map[string]string, error) {
	rows, err := store.db.Query(
		"SELECT user_jid, member_tag FROM group_member_tags WHERE chat_jid = ? AND member_tag != ''",
		chatJID,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	tags := make(map[string]string)
	for rows.Next() {
		var userJID, tag string
		if err := rows.Scan(&userJID, &tag); err != nil {
			return nil, err
		}
		tags[userJID] = tag
		if idx := strings.Index(userJID, "@"); idx > 0 {
			tags[userJID[:idx]] = tag
		}
	}
	return tags, nil
}

// Store a message in the database
func (store *MessageStore) StoreMessage(id, chatJID, sender, content string, timestamp time.Time, isFromMe bool,
	mediaType, filename, url string, mediaKey, fileSHA256, fileEncSHA256 []byte, fileLength uint64) error {
	// Only store if there's actual content or media
	if content == "" && mediaType == "" {
		return nil
	}

	_, err := store.db.Exec(
		`INSERT OR REPLACE INTO messages 
		(id, chat_jid, sender, content, timestamp, is_from_me, media_type, filename, url, media_key, file_sha256, file_enc_sha256, file_length) 
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		id, chatJID, sender, content, timestamp, isFromMe, mediaType, filename, url, mediaKey, fileSHA256, fileEncSHA256, fileLength,
	)
	return err
}

// Get messages from a chat
func (store *MessageStore) GetMessages(chatJID string, limit int) ([]Message, error) {
	rows, err := store.db.Query(
		"SELECT sender, content, timestamp, is_from_me, media_type, filename FROM messages WHERE chat_jid = ? ORDER BY timestamp DESC LIMIT ?",
		chatJID, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var messages []Message
	for rows.Next() {
		var msg Message
		var timestamp time.Time
		err := rows.Scan(&msg.Sender, &msg.Content, &timestamp, &msg.IsFromMe, &msg.MediaType, &msg.Filename)
		if err != nil {
			return nil, err
		}
		msg.Time = timestamp
		messages = append(messages, msg)
	}

	return messages, nil
}

// Get all chats
func (store *MessageStore) GetChats() (map[string]time.Time, error) {
	rows, err := store.db.Query("SELECT jid, last_message_time FROM chats ORDER BY last_message_time DESC")
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	chats := make(map[string]time.Time)
	for rows.Next() {
		var jid string
		var lastMessageTime time.Time
		err := rows.Scan(&jid, &lastMessageTime)
		if err != nil {
			return nil, err
		}
		chats[jid] = lastMessageTime
	}

	return chats, nil
}

// unwrapMessage unwraps container message types (ephemeral, viewOnce, documentWithCaption, groupMentioned, etc.).
func unwrapMessage(msg *waProto.Message) *waProto.Message {
	if msg == nil {
		return nil
	}
	return events.UnwrapMessage(msg)
}

// Extract text content from a message
func extractTextContent(msg *waProto.Message) string {
	msg = unwrapMessage(msg)
	if msg == nil {
		return ""
	}

	// Try to get text content
	if text := msg.GetConversation(); text != "" {
		return text
	} else if extendedText := msg.GetExtendedTextMessage(); extendedText != nil {
		return extendedText.GetText()
	} else if img := msg.GetImageMessage(); img != nil && img.GetCaption() != "" {
		return img.GetCaption()
	} else if vid := msg.GetVideoMessage(); vid != nil && vid.GetCaption() != "" {
		return vid.GetCaption()
	} else if doc := msg.GetDocumentMessage(); doc != nil && doc.GetCaption() != "" {
		return doc.GetCaption()
	} else if poll := extractPollCreation(msg); poll != nil && poll.GetName() != "" {
		return "[Poll]: " + poll.GetName()
	}

	return ""
}

// PollRecord represents a stored WhatsApp poll definition.
type PollRecord struct {
	PollMessageID   string
	ChatJID         string
	CreatorJID      string
	Question        string
	Options         []string
	SelectableCount int
	EncKey          []byte
	CreatedAt       time.Time
}

// PollVoteRecord represents a stored voter selection for a poll.
type PollVoteRecord struct {
	PollMessageID   string
	ChatJID         string
	VoterJID        string
	SelectedOptions []string
	UpdatedAt       time.Time
}

// PollVoteResult is the JSON view of a single voter's decrypted selection.
type PollVoteResult struct {
	VoterJID        string   `json:"voter_jid"`
	VoterPhone      string   `json:"voter_phone"`
	VoterName       string   `json:"voter_name"`
	SelectedOptions []string `json:"selected_options"`
	UpdatedAt       string   `json:"updated_at"`
}

// PollResult is the JSON view of a poll with aggregated counts and per-voter selections.
type PollResult struct {
	PollMessageID   string           `json:"poll_message_id"`
	ChatJID         string           `json:"chat_jid"`
	CreatorJID      string           `json:"creator_jid,omitempty"`
	Question        string           `json:"question"`
	Options         []string         `json:"options"`
	SelectableCount int              `json:"selectable_count"`
	CreatedAt       string           `json:"created_at,omitempty"`
	TotalVoters     int              `json:"total_voters"`
	Counts          map[string]int   `json:"counts"`
	Votes           []PollVoteResult `json:"votes"`
}

// PollResultsResponse is the response envelope for /api/poll-results.
type PollResultsResponse struct {
	Success   bool         `json:"success"`
	Message   string       `json:"message,omitempty"`
	PollCount int          `json:"poll_count"`
	Polls     []PollResult `json:"polls"`
}

// extractPollCreation returns the PollCreationMessage from any supported version (V1-V6).
func extractPollCreation(msg *waProto.Message) *waE2E.PollCreationMessage {
	msg = unwrapMessage(msg)
	if msg == nil {
		return nil
	}
	if p := msg.GetPollCreationMessage(); p != nil {
		return p
	}
	if p := msg.GetPollCreationMessageV2(); p != nil {
		return p
	}
	if p := msg.GetPollCreationMessageV3(); p != nil {
		return p
	}
	if p4 := msg.GetPollCreationMessageV4(); p4 != nil && p4.GetMessage() != nil {
		if inner := extractPollCreation(p4.GetMessage()); inner != nil {
			return inner
		}
	}
	if p := msg.GetPollCreationMessageV5(); p != nil {
		return p
	}
	if p := msg.GetPollCreationMessageV6(); p != nil {
		return p
	}
	return nil
}

func extractPollOptions(poll *waE2E.PollCreationMessage) []string {
	if poll == nil {
		return []string{}
	}
	options := make([]string, 0, len(poll.GetOptions()))
	for _, opt := range poll.GetOptions() {
		if opt == nil {
			continue
		}
		options = append(options, opt.GetOptionName())
	}
	return options
}

func extractPollSecret(rawMsg, unwrappedMsg *waProto.Message, poll *waE2E.PollCreationMessage, webMsgSecret []byte) []byte {
	for _, candidate := range [][]byte{
		unwrappedMsg.GetMessageContextInfo().GetMessageSecret(),
		rawMsg.GetMessageContextInfo().GetMessageSecret(),
		poll.GetEncKey(),
		webMsgSecret,
	} {
		if len(candidate) > 0 {
			out := make([]byte, len(candidate))
			copy(out, candidate)
			return out
		}
	}
	return nil
}

// matchPollOptionHashes maps SHA-256 option hashes from PollVoteMessage to option strings.
// Returns a non-nil slice so empty votes serialize as JSON [].
func matchPollOptionHashes(options []string, selectedHashes [][]byte) []string {
	if len(selectedHashes) == 0 {
		return []string{}
	}
	byHash := make(map[string]string, len(options))
	for _, opt := range options {
		sum := sha256.Sum256([]byte(opt))
		byHash[hex.EncodeToString(sum[:])] = opt
	}
	matched := make([]string, 0, len(selectedHashes))
	seen := make(map[string]bool, len(selectedHashes))
	for _, h := range selectedHashes {
		if len(h) == 0 {
			continue
		}
		key := hex.EncodeToString(h)
		opt, ok := byHash[key]
		if !ok {
			continue
		}
		if !seen[opt] {
			seen[opt] = true
			matched = append(matched, opt)
		}
	}
	return matched
}

// parseSQLiteTimestamp parses timestamps stored by go-sqlite3 or RFC3339 strings.
func parseSQLiteTimestamp(v any) (time.Time, bool) {
	switch t := v.(type) {
	case time.Time:
		return t.UTC(), !t.IsZero()
	case string:
		s := strings.TrimSpace(t)
		if s == "" {
			return time.Time{}, false
		}
		for _, layout := range []string{
			time.RFC3339Nano,
			time.RFC3339,
			"2006-01-02 15:04:05.999999999-07:00",
			"2006-01-02 15:04:05.999999999+00:00",
			"2006-01-02 15:04:05-07:00",
			"2006-01-02 15:04:05.999999999",
			"2006-01-02 15:04:05",
		} {
			if parsed, err := time.Parse(layout, s); err == nil {
				return parsed.UTC(), true
			}
		}
	}
	return time.Time{}, false
}

// UpsertPoll inserts or updates poll metadata while preserving non-empty enc_key/options/creator.
func (store *MessageStore) UpsertPoll(p PollRecord) error {
	if store == nil || store.db == nil || p.PollMessageID == "" || p.ChatJID == "" {
		return nil
	}
	options := p.Options
	if options == nil {
		options = []string{}
	}
	optionsBytes, err := json.Marshal(options)
	if err != nil {
		return fmt.Errorf("marshal poll options: %w", err)
	}
	optionsJSON := string(optionsBytes)
	if len(options) == 0 {
		optionsJSON = ""
	}
	var createdAt any
	if !p.CreatedAt.IsZero() {
		createdAt = p.CreatedAt.UTC()
	}
	_, err = store.db.Exec(
		`INSERT INTO polls (poll_message_id, chat_jid, creator_jid, question, options_json, selectable_count, enc_key, created_at)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?)
		 ON CONFLICT(poll_message_id) DO UPDATE SET
			chat_jid = COALESCE(NULLIF(excluded.chat_jid, ''), polls.chat_jid),
			creator_jid = COALESCE(NULLIF(excluded.creator_jid, ''), polls.creator_jid),
			question = COALESCE(NULLIF(excluded.question, ''), polls.question),
			options_json = CASE
				WHEN excluded.options_json != '' AND excluded.options_json != '[]' THEN excluded.options_json
				ELSE polls.options_json
			END,
			selectable_count = CASE
				WHEN excluded.selectable_count > 0 THEN excluded.selectable_count
				ELSE polls.selectable_count
			END,
			enc_key = CASE
				WHEN excluded.enc_key IS NOT NULL AND length(excluded.enc_key) > 0 THEN excluded.enc_key
				ELSE polls.enc_key
			END,
			created_at = COALESCE(polls.created_at, excluded.created_at)`,
		p.PollMessageID,
		p.ChatJID,
		p.CreatorJID,
		p.Question,
		optionsJSON,
		p.SelectableCount,
		p.EncKey,
		createdAt,
	)
	return err
}

// GetPoll fetches a stored poll record by message ID.
func (store *MessageStore) GetPoll(pollMessageID string) (*PollRecord, error) {
	if store == nil || store.db == nil {
		return nil, fmt.Errorf("message store unavailable")
	}
	var rec PollRecord
	var optionsJSON sql.NullString
	var creatorJID sql.NullString
	var question sql.NullString
	var createdAtRaw any
	err := store.db.QueryRow(
		`SELECT poll_message_id, chat_jid, creator_jid, question, options_json, COALESCE(selectable_count, 0), enc_key, created_at
		 FROM polls WHERE poll_message_id = ?`,
		pollMessageID,
	).Scan(&rec.PollMessageID, &rec.ChatJID, &creatorJID, &question, &optionsJSON, &rec.SelectableCount, &rec.EncKey, &createdAtRaw)
	if err != nil {
		return nil, err
	}
	rec.CreatorJID = creatorJID.String
	rec.Question = question.String
	rec.Options = []string{}
	if optionsJSON.Valid && strings.TrimSpace(optionsJSON.String) != "" {
		_ = json.Unmarshal([]byte(optionsJSON.String), &rec.Options)
		if rec.Options == nil {
			rec.Options = []string{}
		}
	}
	if ts, ok := parseSQLiteTimestamp(createdAtRaw); ok {
		rec.CreatedAt = ts
	}
	return &rec, nil
}

// UpsertPollVote saves a voter's selection only if updatedAt is not older than the stored vote.
// Returns (true, nil) when inserted/updated and (false, nil) when ignored as stale.
func (store *MessageStore) UpsertPollVote(pollMessageID, chatJID, voterJID string, selectedOptions []string, updatedAt time.Time) (bool, error) {
	if store == nil || store.db == nil || pollMessageID == "" || chatJID == "" || voterJID == "" {
		return false, nil
	}
	if selectedOptions == nil {
		selectedOptions = []string{}
	}
	selectedBytes, err := json.Marshal(selectedOptions)
	if err != nil {
		return false, fmt.Errorf("marshal selected options: %w", err)
	}
	if updatedAt.IsZero() {
		updatedAt = time.Now().UTC()
	} else {
		updatedAt = updatedAt.UTC()
	}

	tx, err := store.db.Begin()
	if err != nil {
		return false, err
	}
	defer func() {
		if err != nil {
			_ = tx.Rollback()
		}
	}()

	var existingRaw any
	scanErr := tx.QueryRow(
		`SELECT updated_at FROM poll_votes WHERE poll_message_id = ? AND voter_jid = ?`,
		pollMessageID, voterJID,
	).Scan(&existingRaw)
	if scanErr == nil {
		if existingTS, ok := parseSQLiteTimestamp(existingRaw); ok && updatedAt.Before(existingTS) {
			_ = tx.Rollback()
			return false, nil
		}
	} else if scanErr != sql.ErrNoRows {
		err = scanErr
		return false, err
	}

	_, err = tx.Exec(
		`INSERT INTO poll_votes (poll_message_id, chat_jid, voter_jid, selected_options_json, updated_at)
		 VALUES (?, ?, ?, ?, ?)
		 ON CONFLICT(poll_message_id, voter_jid) DO UPDATE SET
			chat_jid = excluded.chat_jid,
			selected_options_json = excluded.selected_options_json,
			updated_at = excluded.updated_at`,
		pollMessageID, chatJID, voterJID, string(selectedBytes), updatedAt,
	)
	if err != nil {
		return false, err
	}
	if err = tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}

// QueryPolls retrieves stored polls matching optional filters along with their votes.
func (store *MessageStore) QueryPolls(chatJID, pollMessageID, query string) ([]PollRecord, map[string][]PollVoteRecord, error) {
	if store == nil || store.db == nil {
		return nil, nil, fmt.Errorf("message store unavailable")
	}
	sqlParts := []string{
		"SELECT poll_message_id, chat_jid, creator_jid, question, options_json, COALESCE(selectable_count, 0), enc_key, created_at FROM polls",
	}
	var where []string
	var args []any
	if chatJID != "" {
		where = append(where, "chat_jid = ?")
		args = append(args, chatJID)
	}
	if pollMessageID != "" {
		where = append(where, "poll_message_id = ?")
		args = append(args, pollMessageID)
	}
	if len(where) > 0 {
		sqlParts = append(sqlParts, "WHERE "+strings.Join(where, " AND "))
	}
	sqlParts = append(sqlParts, "ORDER BY created_at DESC, poll_message_id DESC")

	rows, err := store.db.Query(strings.Join(sqlParts, " "), args...)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()

	queryLower := strings.ToLower(strings.TrimSpace(query))
	polls := make([]PollRecord, 0)
	for rows.Next() {
		var rec PollRecord
		var creatorJID, question, optionsJSON sql.NullString
		var createdAtRaw any
		if err := rows.Scan(&rec.PollMessageID, &rec.ChatJID, &creatorJID, &question, &optionsJSON, &rec.SelectableCount, &rec.EncKey, &createdAtRaw); err != nil {
			return nil, nil, err
		}
		rec.CreatorJID = creatorJID.String
		rec.Question = question.String
		if queryLower != "" && !strings.Contains(strings.ToLower(rec.Question), queryLower) {
			continue
		}
		rec.Options = []string{}
		if optionsJSON.Valid && strings.TrimSpace(optionsJSON.String) != "" {
			_ = json.Unmarshal([]byte(optionsJSON.String), &rec.Options)
			if rec.Options == nil {
				rec.Options = []string{}
			}
		}
		if ts, ok := parseSQLiteTimestamp(createdAtRaw); ok {
			rec.CreatedAt = ts
		}
		polls = append(polls, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}

	votesByPoll := make(map[string][]PollVoteRecord, len(polls))
	for _, p := range polls {
		vrows, err := store.db.Query(
			`SELECT poll_message_id, chat_jid, voter_jid, selected_options_json, updated_at
			 FROM poll_votes WHERE poll_message_id = ?
			 ORDER BY updated_at DESC, voter_jid ASC`,
			p.PollMessageID,
		)
		if err != nil {
			return nil, nil, err
		}
		votes := make([]PollVoteRecord, 0)
		for vrows.Next() {
			var v PollVoteRecord
			var selectedJSON sql.NullString
			var updatedAtRaw any
			if err := vrows.Scan(&v.PollMessageID, &v.ChatJID, &v.VoterJID, &selectedJSON, &updatedAtRaw); err != nil {
				vrows.Close()
				return nil, nil, err
			}
			v.SelectedOptions = []string{}
			if selectedJSON.Valid && strings.TrimSpace(selectedJSON.String) != "" {
				_ = json.Unmarshal([]byte(selectedJSON.String), &v.SelectedOptions)
				if v.SelectedOptions == nil {
					v.SelectedOptions = []string{}
				}
			}
			if ts, ok := parseSQLiteTimestamp(updatedAtRaw); ok {
				v.UpdatedAt = ts
			}
			votes = append(votes, v)
		}
		if err := vrows.Err(); err != nil {
			vrows.Close()
			return nil, nil, err
		}
		vrows.Close()
		votesByPoll[p.PollMessageID] = votes
	}

	return polls, votesByPoll, nil
}

func resolveCanonicalVoterJID(ctx context.Context, client *whatsmeow.Client, raw types.JID) string {
	if raw.IsEmpty() {
		return ""
	}
	jid := raw.ToNonAD()
	if jid.Server == types.HiddenUserServer && client != nil && client.Store != nil && client.Store.LIDs != nil {
		if pn, err := client.Store.LIDs.GetPNForLID(ctx, jid); err == nil && !pn.IsEmpty() {
			return pn.ToNonAD().String()
		}
	}
	return jid.String()
}

func decryptPollVoteWithSecret(origMsgID string, origSender, modSender types.JID, encPayload, encIV, baseEncKey []byte) (*waE2E.PollVoteMessage, error) {
	if len(baseEncKey) == 0 {
		return nil, fmt.Errorf("missing poll enc_key")
	}
	origSenderStr := origSender.ToNonAD().String()
	modSenderStr := modSender.ToNonAD().String()

	useCaseSecret := make([]byte, 0, len(origMsgID)+len(origSenderStr)+len(modSenderStr)+len(whatsmeow.EncSecretPollVote))
	useCaseSecret = append(useCaseSecret, origMsgID...)
	useCaseSecret = append(useCaseSecret, origSenderStr...)
	useCaseSecret = append(useCaseSecret, modSenderStr...)
	useCaseSecret = append(useCaseSecret, whatsmeow.EncSecretPollVote...)

	secretKey := hkdfutil.SHA256(baseEncKey, nil, useCaseSecret, 32)
	additionalData := fmt.Appendf(nil, "%s\x00%s", origMsgID, modSenderStr)
	plaintext, err := gcmutil.Decrypt(secretKey, encIV, encPayload, additionalData)
	if err != nil {
		return nil, err
	}
	var vote waE2E.PollVoteMessage
	if err := proto.Unmarshal(plaintext, &vote); err != nil {
		return nil, fmt.Errorf("unmarshal decrypted poll vote: %w", err)
	}
	return &vote, nil
}

func decryptPollVoteForUpdate(ctx context.Context, client *whatsmeow.Client, evt *events.Message, pollUpdate *waE2E.PollUpdateMessage, poll *PollRecord) (*waE2E.PollVoteMessage, error) {
	if client != nil && client.Store != nil && client.Store.MsgSecrets != nil && evt != nil {
		if evt.Message != nil && evt.Message.GetPollUpdateMessage() != nil {
			if vote, err := client.DecryptPollVote(ctx, evt); err == nil {
				return vote, nil
			}
		} else {
			wrapped := &events.Message{
				Info:    evt.Info,
				Message: &waE2E.Message{PollUpdateMessage: pollUpdate},
			}
			if vote, err := client.DecryptPollVote(ctx, wrapped); err == nil {
				return vote, nil
			}
		}
	}

	if poll == nil || len(poll.EncKey) == 0 {
		return nil, fmt.Errorf("no message secret available for poll %s", pollUpdate.GetPollCreationMessageKey().GetID())
	}
	voteEnc := pollUpdate.GetVote()
	if voteEnc == nil || len(voteEnc.GetEncPayload()) == 0 || len(voteEnc.GetEncIV()) == 0 {
		return nil, fmt.Errorf("poll update missing encrypted vote payload")
	}

	origKey := pollUpdate.GetPollCreationMessageKey()
	origID := origKey.GetID()
	var origCandidates []types.JID
	addCandidate := func(j types.JID) {
		if j.IsEmpty() {
			return
		}
		j = j.ToNonAD()
		for _, existing := range origCandidates {
			if existing == j {
				return
			}
		}
		origCandidates = append(origCandidates, j)
	}
	if origKey.GetFromMe() {
		if evt != nil {
			addCandidate(evt.Info.Sender)
		}
		if client != nil && client.Store != nil {
			if !client.Store.LID.IsEmpty() {
				addCandidate(client.Store.LID)
			}
			if client.Store.ID != nil {
				addCandidate(*client.Store.ID)
			}
		}
	}
	if p := origKey.GetParticipant(); p != "" {
		if j, err := types.ParseJID(p); err == nil {
			addCandidate(j)
		}
	}
	if r := origKey.GetRemoteJID(); r != "" && (evt == nil || (evt.Info.Chat.Server != types.GroupServer)) {
		if j, err := types.ParseJID(r); err == nil {
			addCandidate(j)
		}
	}
	if poll.CreatorJID != "" {
		if j, err := types.ParseJID(poll.CreatorJID); err == nil {
			addCandidate(j)
		} else {
			addCandidate(types.JID{User: poll.CreatorJID, Server: types.DefaultUserServer})
			addCandidate(types.JID{User: poll.CreatorJID, Server: types.HiddenUserServer})
		}
	}
	if client != nil && client.Store != nil && client.Store.LIDs != nil {
		snapshot := append([]types.JID(nil), origCandidates...)
		for _, c := range snapshot {
			if c.Server == types.HiddenUserServer {
				if pn, err := client.Store.LIDs.GetPNForLID(ctx, c); err == nil && !pn.IsEmpty() {
					addCandidate(pn)
				}
			} else if c.Server == types.DefaultUserServer {
				if lid, err := client.Store.LIDs.GetLIDForPN(ctx, c); err == nil && !lid.IsEmpty() {
					addCandidate(lid)
				}
			}
		}
	}

	var modCandidates []types.JID
	if evt != nil && !evt.Info.Sender.IsEmpty() {
		modCandidates = append(modCandidates, evt.Info.Sender.ToNonAD())
	}
	if client != nil && client.Store != nil && client.Store.LIDs != nil && len(modCandidates) > 0 {
		m := modCandidates[0]
		if m.Server == types.HiddenUserServer {
			if pn, err := client.Store.LIDs.GetPNForLID(ctx, m); err == nil && !pn.IsEmpty() {
				modCandidates = append(modCandidates, pn.ToNonAD())
			}
		} else if m.Server == types.DefaultUserServer {
			if lid, err := client.Store.LIDs.GetLIDForPN(ctx, m); err == nil && !lid.IsEmpty() {
				modCandidates = append(modCandidates, lid.ToNonAD())
			}
		}
	}

	var lastErr error
	for _, origSender := range origCandidates {
		for _, modSender := range modCandidates {
			vote, err := decryptPollVoteWithSecret(origID, origSender, modSender, voteEnc.GetEncPayload(), voteEnc.GetEncIV(), poll.EncKey)
			if err == nil {
				return vote, nil
			}
			lastErr = err
		}
	}
	if lastErr == nil {
		lastErr = fmt.Errorf("no candidate sender JIDs to decrypt poll %s", origID)
	}
	return nil, lastErr
}

func storePollFromMessage(ctx context.Context, client *whatsmeow.Client, messageStore *MessageStore, pollID, chatJID string, creatorJID types.JID, rawMsg *waProto.Message, webMsgSecret []byte, createdAt time.Time, logger waLog.Logger) *PollRecord {
	unwrapped := unwrapMessage(rawMsg)
	poll := extractPollCreation(rawMsg)
	if poll == nil || pollID == "" || chatJID == "" {
		return nil
	}
	options := extractPollOptions(poll)
	encKey := extractPollSecret(rawMsg, unwrapped, poll, webMsgSecret)
	creatorStr := resolveCanonicalVoterJID(ctx, client, creatorJID)
	if creatorStr == "" && !creatorJID.IsEmpty() {
		creatorStr = creatorJID.ToNonAD().String()
	}
	rec := PollRecord{
		PollMessageID:   pollID,
		ChatJID:         chatJID,
		CreatorJID:      creatorStr,
		Question:        poll.GetName(),
		Options:         options,
		SelectableCount: int(poll.GetSelectableOptionsCount()),
		EncKey:          encKey,
		CreatedAt:       createdAt,
	}
	if err := messageStore.UpsertPoll(rec); err != nil {
		if logger != nil {
			logger.Warnf("Failed to store poll %s in %s: %v", pollID, chatJID, err)
		}
		return &rec
	}
	if len(encKey) > 0 && client != nil && client.Store != nil && client.Store.MsgSecrets != nil && !creatorJID.IsEmpty() {
		if chatParsed, err := types.ParseJID(chatJID); err == nil {
			_ = client.Store.MsgSecrets.PutMessageSecret(ctx, chatParsed, creatorJID.ToNonAD(), pollID, encKey)
		}
	}
	if logger != nil {
		logger.Infof("Stored poll %s in %s (%d options, has_secret=%t)", pollID, chatJID, len(options), len(encKey) > 0)
	}
	return &rec
}

func handlePollUpdateEvent(ctx context.Context, client *whatsmeow.Client, messageStore *MessageStore, evt *events.Message, pollUpdate *waE2E.PollUpdateMessage, logger waLog.Logger) {
	if evt == nil || pollUpdate == nil || pollUpdate.GetPollCreationMessageKey() == nil {
		return
	}
	pollID := pollUpdate.GetPollCreationMessageKey().GetID()
	if pollID == "" {
		return
	}
	chatJID := evt.Info.Chat.String()
	poll, err := messageStore.GetPoll(pollID)
	if err != nil {
		if logger != nil {
			logger.Warnf("Poll metadata not found for vote on %s in %s: %v", pollID, chatJID, err)
		}
		return
	}
	if poll.ChatJID != "" {
		chatJID = poll.ChatJID
	}

	vote, err := decryptPollVoteForUpdate(ctx, client, evt, pollUpdate, poll)
	if err != nil {
		if logger != nil {
			logger.Warnf("Failed to decrypt poll vote for %s in %s: %v", pollID, chatJID, err)
		}
		return
	}

	selected := matchPollOptionHashes(poll.Options, vote.GetSelectedOptions())
	voterJID := resolveCanonicalVoterJID(ctx, client, evt.Info.Sender)
	if voterJID == "" {
		return
	}
	voteTime := evt.Info.Timestamp.UTC()
	if ms := pollUpdate.GetSenderTimestampMS(); ms > 0 {
		voteTime = time.UnixMilli(ms).UTC()
	}

	updated, err := messageStore.UpsertPollVote(pollID, chatJID, voterJID, selected, voteTime)
	if err != nil {
		if logger != nil {
			logger.Warnf("Failed to store poll vote for %s by %s: %v", pollID, voterJID, err)
		}
		return
	}
	if logger != nil && updated {
		logger.Infof("Stored poll vote for %s in %s by %s: %v", pollID, chatJID, voterJID, selected)
	}
}

func storeHistoryPollUpdates(ctx context.Context, client *whatsmeow.Client, messageStore *MessageStore, poll *PollRecord, chatJID string, updates []*waWeb.PollUpdate, fallbackTS time.Time, logger waLog.Logger) {
	if poll == nil || len(updates) == 0 {
		return
	}
	for _, pu := range updates {
		if pu == nil || pu.GetVote() == nil {
			continue
		}
		key := pu.GetPollUpdateMessageKey()
		var voterJID types.JID
		if key != nil && key.GetFromMe() {
			if client != nil && client.Store != nil && client.Store.ID != nil {
				voterJID = client.Store.ID.ToNonAD()
			}
		} else if key != nil && key.GetParticipant() != "" {
			voterJID, _ = types.ParseJID(key.GetParticipant())
		} else if key != nil && key.GetRemoteJID() != "" && !strings.HasSuffix(key.GetRemoteJID(), "@g.us") {
			voterJID, _ = types.ParseJID(key.GetRemoteJID())
		} else if !strings.HasSuffix(chatJID, "@g.us") {
			voterJID, _ = types.ParseJID(chatJID)
		}
		canonicalVoter := resolveCanonicalVoterJID(ctx, client, voterJID)
		if canonicalVoter == "" {
			continue
		}
		voteTime := fallbackTS.UTC()
		if ms := pu.GetSenderTimestampMS(); ms > 0 {
			voteTime = time.UnixMilli(ms).UTC()
		} else if ms := pu.GetServerTimestampMS(); ms > 0 {
			voteTime = time.UnixMilli(ms).UTC()
		}
		selected := matchPollOptionHashes(poll.Options, pu.GetVote().GetSelectedOptions())
		if _, err := messageStore.UpsertPollVote(poll.PollMessageID, chatJID, canonicalVoter, selected, voteTime); err != nil && logger != nil {
			logger.Warnf("Failed to store history poll vote for %s by %s: %v", poll.PollMessageID, canonicalVoter, err)
		}
	}
}

func resolveVoterDisplay(ctx context.Context, client *whatsmeow.Client, voterJID string, groupNames map[string]string, memberTags map[string]string) (phone string, name string) {
	parsed, err := types.ParseJID(voterJID)
	if err != nil {
		return voterJID, voterJID
	}
	pnJID := parsed
	lidJID := types.EmptyJID
	if parsed.Server == types.HiddenUserServer {
		lidJID = parsed
		pnJID = types.EmptyJID
		if client != nil && client.Store != nil && client.Store.LIDs != nil {
			if resolved, err := client.Store.LIDs.GetPNForLID(ctx, parsed); err == nil && !resolved.IsEmpty() {
				pnJID = resolved.ToNonAD()
			}
		}
	}
	if !pnJID.IsEmpty() {
		phone = pnJID.User
	} else {
		phone = parsed.User
	}

	if client != nil && client.Store != nil && client.Store.Contacts != nil {
		candidates := make([]types.JID, 0, 3)
		if !pnJID.IsEmpty() {
			candidates = append(candidates, pnJID)
		}
		candidates = append(candidates, parsed)
		if !lidJID.IsEmpty() && lidJID != parsed {
			candidates = append(candidates, lidJID)
		}
		for _, c := range candidates {
			contact, err := client.Store.Contacts.GetContact(ctx, c)
			if err != nil {
				continue
			}
			if contact.FullName != "" {
				name = contact.FullName
				break
			}
			if contact.FirstName != "" {
				name = contact.FirstName
				break
			}
			if contact.PushName != "" {
				name = contact.PushName
				break
			}
			if contact.BusinessName != "" {
				name = contact.BusinessName
				break
			}
		}
	}
	if name == "" && groupNames != nil {
		for _, k := range []string{pnJID.String(), parsed.String(), lidJID.String(), phone, parsed.User, lidJID.User} {
			if k != "" {
				if n, ok := groupNames[k]; ok && n != "" {
					name = n
					break
				}
			}
		}
	}
	if name == "" && memberTags != nil {
		for _, k := range []string{pnJID.String(), parsed.String(), lidJID.String(), phone, parsed.User, lidJID.User} {
			if k != "" {
				if t, ok := memberTags[k]; ok && t != "" {
					name = t
					break
				}
			}
		}
	}
	if name == "" {
		name = phone
	}
	return phone, name
}

func buildPollResultsResponse(ctx context.Context, client *whatsmeow.Client, messageStore *MessageStore, chatJID, pollMessageID, query string) (PollResultsResponse, error) {
	polls, votesByPoll, err := messageStore.QueryPolls(chatJID, pollMessageID, query)
	if err != nil {
		return PollResultsResponse{Success: false, Message: err.Error(), Polls: []PollResult{}}, err
	}

	groupNameCache := make(map[string]map[string]string)
	memberTagCache := make(map[string]map[string]string)
	loadGroupMaps := func(gJID string) (map[string]string, map[string]string) {
		if !strings.HasSuffix(gJID, "@g.us") {
			return nil, nil
		}
		if _, ok := groupNameCache[gJID]; !ok {
			names := make(map[string]string)
			if client != nil && client.IsConnected() {
				if parsed, err := types.ParseJID(gJID); err == nil {
					if info, err := client.GetGroupInfo(ctx, parsed); err == nil && info != nil {
						for _, p := range info.Participants {
							if p.DisplayName == "" {
								continue
							}
							if !p.JID.IsEmpty() {
								names[p.JID.ToNonAD().String()] = p.DisplayName
								names[p.JID.User] = p.DisplayName
							}
							if !p.LID.IsEmpty() {
								names[p.LID.ToNonAD().String()] = p.DisplayName
								names[p.LID.User] = p.DisplayName
							}
							if !p.PhoneNumber.IsEmpty() {
								names[p.PhoneNumber.ToNonAD().String()] = p.DisplayName
								names[p.PhoneNumber.User] = p.DisplayName
							}
						}
					}
				}
			}
			groupNameCache[gJID] = names
			tags, _ := messageStore.GetGroupMemberTags(gJID)
			memberTagCache[gJID] = tags
		}
		return groupNameCache[gJID], memberTagCache[gJID]
	}

	results := make([]PollResult, 0, len(polls))
	for _, p := range polls {
		counts := make(map[string]int, len(p.Options))
		for _, opt := range p.Options {
			counts[opt] = 0
		}
		groupNames, memberTags := loadGroupMaps(p.ChatJID)
		rawVotes := votesByPoll[p.PollMessageID]
		voteResults := make([]PollVoteResult, 0, len(rawVotes))
		totalVoters := 0
		for _, v := range rawVotes {
			selected := v.SelectedOptions
			if selected == nil {
				selected = []string{}
			}
			if len(selected) > 0 {
				totalVoters++
			}
			for _, opt := range selected {
				counts[opt]++
			}
			phone, name := resolveVoterDisplay(ctx, client, v.VoterJID, groupNames, memberTags)
			updatedAt := ""
			if !v.UpdatedAt.IsZero() {
				updatedAt = v.UpdatedAt.UTC().Format(time.RFC3339)
			}
			voteResults = append(voteResults, PollVoteResult{
				VoterJID:        v.VoterJID,
				VoterPhone:      phone,
				VoterName:       name,
				SelectedOptions: selected,
				UpdatedAt:       updatedAt,
			})
		}
		createdAt := ""
		if !p.CreatedAt.IsZero() {
			createdAt = p.CreatedAt.UTC().Format(time.RFC3339)
		}
		opts := p.Options
		if opts == nil {
			opts = []string{}
		}
		results = append(results, PollResult{
			PollMessageID:   p.PollMessageID,
			ChatJID:         p.ChatJID,
			CreatorJID:      p.CreatorJID,
			Question:        p.Question,
			Options:         opts,
			SelectableCount: p.SelectableCount,
			CreatedAt:       createdAt,
			TotalVoters:     totalVoters,
			Counts:          counts,
			Votes:           voteResults,
		})
	}

	return PollResultsResponse{
		Success:   true,
		PollCount: len(results),
		Polls:     results,
	}, nil
}

// SendMessageResponse represents the response for the send message API
type SendMessageResponse struct {
	Success   bool   `json:"success"`
	Message   string `json:"message"`
	MessageID string `json:"message_id,omitempty"`
}

// SendMessageRequest represents the request body for the send message API
type SendMessageRequest struct {
	Recipient   string `json:"recipient"`
	Message     string `json:"message,omitempty"`
	Caption     string `json:"caption,omitempty"`
	MediaPath   string `json:"media_path,omitempty"`
	MediaBase64 string `json:"media_base64,omitempty"`
	MediaURL    string `json:"media_url,omitempty"`
	Filename    string `json:"filename,omitempty"`
	MimeType    string `json:"mime_type,omitempty"`
	ReplyTo     string `json:"reply_to,omitempty"`
}

const (
	maxSendRequestBodyBytes = 48 << 20 // 48 MiB JSON body (fits ~32 MiB binary media in base64)
	maxDecodedMediaBytes    = 32 << 20 // 32 MiB raw media limit
)

type resolvedMedia struct {
	Data     []byte
	Filename string
	MimeType string
}

// QuotedMessageRecord holds stored metadata needed to construct a WhatsApp quoted reply ContextInfo.
type QuotedMessageRecord struct {
	ID        string
	ChatJID   string
	Sender    string
	Content   string
	IsFromMe  bool
	MediaType string
	Filename  string
}

func (store *MessageStore) GetMessageForQuote(chatJID, messageID string) (*QuotedMessageRecord, error) {
	if store == nil || store.db == nil {
		return nil, fmt.Errorf("message store unavailable")
	}
	var rec QuotedMessageRecord
	err := store.db.QueryRow(
		`SELECT id, chat_jid, COALESCE(sender, ''), COALESCE(content, ''), COALESCE(is_from_me, 0), COALESCE(media_type, ''), COALESCE(filename, '')
		 FROM messages
		 WHERE chat_jid = ? AND id = ?
		 LIMIT 1`,
		chatJID, messageID,
	).Scan(&rec.ID, &rec.ChatJID, &rec.Sender, &rec.Content, &rec.IsFromMe, &rec.MediaType, &rec.Filename)
	if err != nil {
		return nil, err
	}
	return &rec, nil
}

func optionalProtoString(s string) *string {
	if s == "" {
		return nil
	}
	return proto.String(s)
}

func buildQuotedMessageProto(rec *QuotedMessageRecord) *waProto.Message {
	if rec == nil {
		return &waProto.Message{Conversation: proto.String("")}
	}
	switch strings.ToLower(strings.TrimSpace(rec.MediaType)) {
	case "image":
		return &waProto.Message{
			ImageMessage: &waProto.ImageMessage{
				Caption: optionalProtoString(rec.Content),
			},
		}
	case "video":
		return &waProto.Message{
			VideoMessage: &waProto.VideoMessage{
				Caption: optionalProtoString(rec.Content),
			},
		}
	case "audio":
		return &waProto.Message{
			AudioMessage: &waProto.AudioMessage{},
		}
	case "document":
		return &waProto.Message{
			DocumentMessage: &waProto.DocumentMessage{
				Caption:  optionalProtoString(rec.Content),
				FileName: optionalProtoString(rec.Filename),
			},
		}
	default:
		return &waProto.Message{
			Conversation: proto.String(rec.Content),
		}
	}
}

func resolveQuotedParticipant(ctx context.Context, client *whatsmeow.Client, recipientJID types.JID, rec *QuotedMessageRecord) string {
	isGroup := recipientJID.Server == types.GroupServer
	var groupInfo *types.GroupInfo
	if isGroup && client != nil && client.IsConnected() {
		if info, err := client.GetGroupInfo(ctx, recipientJID); err == nil {
			groupInfo = info
		}
	}

	if rec.IsFromMe {
		if client != nil && client.Store != nil {
			if isGroup && groupInfo != nil && !client.Store.LID.IsEmpty() {
				ownLID := client.Store.LID.ToNonAD()
				if groupInfo.AddressingMode == types.AddressingModeLID {
					return ownLID.String()
				}
				for _, p := range groupInfo.Participants {
					if p.JID.ToNonAD() == ownLID {
						return ownLID.String()
					}
				}
			}
			if client.Store.ID != nil {
				return client.Store.ID.ToNonAD().String()
			}
		}
		return ""
	}

	rawSender := strings.TrimSpace(rec.Sender)
	if strings.Contains(rawSender, "@") {
		if parsed, err := types.ParseJID(rawSender); err == nil && !parsed.IsEmpty() {
			return parsed.ToNonAD().String()
		}
	}

	if isGroup && rawSender != "" {
		if groupInfo != nil {
			for _, p := range groupInfo.Participants {
				if p.JID.User == rawSender || p.LID.User == rawSender || p.PhoneNumber.User == rawSender {
					if !p.JID.IsEmpty() {
						return p.JID.ToNonAD().String()
					}
					if !p.LID.IsEmpty() {
						return p.LID.ToNonAD().String()
					}
					if !p.PhoneNumber.IsEmpty() {
						return p.PhoneNumber.ToNonAD().String()
					}
				}
			}
		}
		if client != nil && client.Store != nil && client.Store.LIDs != nil {
			lidCandidate := types.JID{User: rawSender, Server: types.HiddenUserServer}
			if pn, err := client.Store.LIDs.GetPNForLID(ctx, lidCandidate); err == nil && !pn.IsEmpty() {
				if groupInfo != nil && groupInfo.AddressingMode == types.AddressingModePN {
					return pn.ToNonAD().String()
				}
				return lidCandidate.String()
			}
		}
		if rawSender != "" {
			return types.JID{User: rawSender, Server: types.DefaultUserServer}.String()
		}
	}

	// Direct message fallback
	if rawSender != "" && rawSender == recipientJID.User {
		return recipientJID.ToNonAD().String()
	}
	if !recipientJID.IsEmpty() {
		return recipientJID.ToNonAD().String()
	}
	if rawSender != "" {
		return types.JID{User: rawSender, Server: types.DefaultUserServer}.String()
	}
	return ""
}

func buildReplyContextInfo(ctx context.Context, client *whatsmeow.Client, messageStore *MessageStore, recipientJID types.JID, replyToID string) (*waE2E.ContextInfo, error) {
	replyToID = strings.TrimSpace(replyToID)
	if replyToID == "" {
		return nil, nil
	}

	chatCandidates := []string{recipientJID.ToNonAD().String()}
	if client != nil && client.Store != nil && client.Store.LIDs != nil {
		switch recipientJID.Server {
		case types.DefaultUserServer:
			if lid, err := client.Store.LIDs.GetLIDForPN(ctx, recipientJID.ToNonAD()); err == nil && !lid.IsEmpty() {
				chatCandidates = append(chatCandidates, lid.ToNonAD().String())
			}
		case types.HiddenUserServer:
			if pn, err := client.Store.LIDs.GetPNForLID(ctx, recipientJID.ToNonAD()); err == nil && !pn.IsEmpty() {
				chatCandidates = append(chatCandidates, pn.ToNonAD().String())
			}
		}
	}

	var rec *QuotedMessageRecord
	var lastErr error
	for _, candidate := range chatCandidates {
		r, err := messageStore.GetMessageForQuote(candidate, replyToID)
		if err == nil {
			rec = r
			break
		}
		lastErr = err
	}
	if rec == nil {
		if lastErr == sql.ErrNoRows {
			return nil, fmt.Errorf("quoted message %s not found in chat %s", replyToID, recipientJID.ToNonAD().String())
		}
		return nil, fmt.Errorf("failed to look up quoted message %s: %v", replyToID, lastErr)
	}

	participant := resolveQuotedParticipant(ctx, client, recipientJID, rec)
	return &waE2E.ContextInfo{
		StanzaID:      proto.String(rec.ID),
		Participant:   optionalProtoString(participant),
		QuotedMessage: buildQuotedMessageProto(rec),
	}, nil
}

func normalizeMimeType(raw string) string {
	mt := strings.TrimSpace(strings.ToLower(raw))
	if idx := strings.Index(mt, ";"); idx >= 0 {
		mt = strings.TrimSpace(mt[:idx])
	}
	switch mt {
	case "image/jpg", "image/pjpeg":
		return "image/jpeg"
	case "image/x-png":
		return "image/png"
	case "video/x-msvideo":
		return "video/avi"
	default:
		return mt
	}
}

func decodeMediaBase64(input string) ([]byte, string, error) {
	trimmed := strings.TrimSpace(input)
	if trimmed == "" {
		return nil, "", fmt.Errorf("media_base64 is empty")
	}

	detectedMime := ""
	b64Data := trimmed
	if strings.HasPrefix(strings.ToLower(trimmed), "data:") {
		commaIdx := strings.Index(trimmed, ",")
		if commaIdx < 0 {
			return nil, "", fmt.Errorf("invalid data URI in media_base64: missing comma separator")
		}
		header := trimmed[5:commaIdx]
		b64Data = trimmed[commaIdx+1:]
		parts := strings.Split(header, ";")
		hasBase64 := false
		for i, p := range parts {
			token := strings.TrimSpace(strings.ToLower(p))
			if i == 0 && strings.Contains(token, "/") {
				detectedMime = normalizeMimeType(token)
			}
			if token == "base64" {
				hasBase64 = true
			}
		}
		if !hasBase64 {
			return nil, "", fmt.Errorf("invalid data URI in media_base64: expected ;base64 encoding")
		}
	}

	// Strip ASCII whitespace/newlines sometimes inserted by encoders.
	b64Data = strings.Map(func(r rune) rune {
		switch r {
		case ' ', '\t', '\r', '\n':
			return -1
		default:
			return r
		}
	}, b64Data)

	if b64Data == "" {
		return nil, "", fmt.Errorf("media_base64 payload is empty")
	}

	data, err := base64.StdEncoding.DecodeString(b64Data)
	if err != nil {
		data, err = base64.RawStdEncoding.DecodeString(b64Data)
		if err != nil {
			return nil, "", fmt.Errorf("invalid base64 media payload: %v", err)
		}
	}
	if len(data) == 0 {
		return nil, "", fmt.Errorf("decoded media payload is empty")
	}
	if len(data) > maxDecodedMediaBytes {
		return nil, "", fmt.Errorf("decoded media payload exceeds %d byte limit", maxDecodedMediaBytes)
	}
	return data, detectedMime, nil
}

func isBlockedIP(ip net.IP) bool {
	if ip == nil {
		return true
	}
	return ip.IsLoopback() ||
		ip.IsPrivate() ||
		ip.IsLinkLocalUnicast() ||
		ip.IsLinkLocalMulticast() ||
		ip.IsMulticast() ||
		ip.IsUnspecified()
}

func newSafeMediaHTTPClient() *http.Client {
	dialer := &net.Dialer{Timeout: 10 * time.Second}
	transport := &http.Transport{
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			host, port, err := net.SplitHostPort(addr)
			if err != nil {
				return nil, err
			}
			ips, err := net.DefaultResolver.LookupIPAddr(ctx, host)
			if err != nil {
				return nil, err
			}
			if len(ips) == 0 {
				return nil, fmt.Errorf("no IP addresses resolved for %s", host)
			}
			for _, ipAddr := range ips {
				if isBlockedIP(ipAddr.IP) {
					return nil, fmt.Errorf("media_url resolves to disallowed IP %s", ipAddr.IP.String())
				}
			}
			return dialer.DialContext(ctx, network, net.JoinHostPort(ips[0].IP.String(), port))
		},
	}
	return &http.Client{
		Timeout:   30 * time.Second,
		Transport: transport,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 5 {
				return fmt.Errorf("too many redirects fetching media_url")
			}
			scheme := strings.ToLower(req.URL.Scheme)
			if scheme != "http" && scheme != "https" {
				return fmt.Errorf("disallowed redirect scheme %q", req.URL.Scheme)
			}
			return nil
		},
	}
}

func fetchMediaURL(ctx context.Context, rawURL string) ([]byte, string, string, error) {
	parsed, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return nil, "", "", fmt.Errorf("invalid media_url: %v", err)
	}
	scheme := strings.ToLower(parsed.Scheme)
	if (scheme != "http" && scheme != "https") || parsed.Host == "" {
		return nil, "", "", fmt.Errorf("media_url must be a valid http or https URL")
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, parsed.String(), nil)
	if err != nil {
		return nil, "", "", fmt.Errorf("failed to build media_url request: %v", err)
	}

	resp, err := newSafeMediaHTTPClient().Do(req)
	if err != nil {
		return nil, "", "", fmt.Errorf("error fetching media_url: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, "", "", fmt.Errorf("media_url returned HTTP %d", resp.StatusCode)
	}

	data, err := io.ReadAll(io.LimitReader(resp.Body, maxDecodedMediaBytes+1))
	if err != nil {
		return nil, "", "", fmt.Errorf("error reading media_url body: %v", err)
	}
	if len(data) == 0 {
		return nil, "", "", fmt.Errorf("media_url returned empty response")
	}
	if len(data) > maxDecodedMediaBytes {
		return nil, "", "", fmt.Errorf("media_url exceeds %d byte limit", maxDecodedMediaBytes)
	}

	detectedMime := normalizeMimeType(resp.Header.Get("Content-Type"))
	inferredName := ""
	if base := filepath.Base(parsed.Path); base != "" && base != "." && base != "/" && base != "\\" {
		inferredName = base
	}
	return data, detectedMime, inferredName, nil
}

func resolveMediaInput(ctx context.Context, req SendMessageRequest) (*resolvedMedia, error) {
	sources := 0
	if req.MediaPath != "" {
		sources++
	}
	if req.MediaBase64 != "" {
		sources++
	}
	if req.MediaURL != "" {
		sources++
	}
	if sources == 0 {
		return nil, nil
	}
	if sources > 1 {
		return nil, fmt.Errorf("provide only one of media_path, media_base64, or media_url")
	}

	var data []byte
	var detectedMime string
	var inferredName string
	var err error

	switch {
	case req.MediaPath != "":
		info, statErr := os.Stat(req.MediaPath)
		if statErr != nil {
			return nil, fmt.Errorf("Error reading media file: %v", statErr)
		}
		if info.Size() > maxDecodedMediaBytes {
			return nil, fmt.Errorf("media file exceeds %d byte limit", maxDecodedMediaBytes)
		}
		data, err = os.ReadFile(req.MediaPath)
		if err != nil {
			return nil, fmt.Errorf("Error reading media file: %v", err)
		}
		inferredName = filepath.Base(req.MediaPath)
	case req.MediaBase64 != "":
		data, detectedMime, err = decodeMediaBase64(req.MediaBase64)
		if err != nil {
			return nil, err
		}
	case req.MediaURL != "":
		data, detectedMime, inferredName, err = fetchMediaURL(ctx, req.MediaURL)
		if err != nil {
			return nil, err
		}
	}

	filename := strings.TrimSpace(req.Filename)
	if filename == "" {
		filename = inferredName
	}
	if filename != "" {
		filename = path.Base(strings.ReplaceAll(filename, "\\", "/"))
		if filename == "." || filename == "/" || filename == "\\" {
			filename = ""
		}
	}

	mimeType := normalizeMimeType(req.MimeType)
	if mimeType == "" {
		mimeType = detectedMime
	}

	return &resolvedMedia{
		Data:     data,
		Filename: filename,
		MimeType: mimeType,
	}, nil
}

func defaultExtensionForMime(mimeType string) string {
	switch normalizeMimeType(mimeType) {
	case "image/jpeg":
		return ".jpg"
	case "image/png":
		return ".png"
	case "image/webp":
		return ".webp"
	case "image/gif":
		return ".gif"
	case "audio/ogg":
		return ".ogg"
	case "video/mp4":
		return ".mp4"
	case "video/avi":
		return ".avi"
	case "video/quicktime":
		return ".mov"
	case "application/pdf":
		return ".pdf"
	default:
		if exts, err := mime.ExtensionsByType(mimeType); err == nil && len(exts) > 0 {
			return exts[0]
		}
		return ""
	}
}

func classifyMedia(data []byte, filename string, explicitMime string) (whatsmeow.MediaType, string, string) {
	mimeType := normalizeMimeType(explicitMime)
	fileExt := strings.ToLower(strings.TrimPrefix(filepath.Ext(filename), "."))

	if mimeType == "" && fileExt != "" {
		switch fileExt {
		case "jpg", "jpeg":
			mimeType = "image/jpeg"
		case "png":
			mimeType = "image/png"
		case "gif":
			mimeType = "image/gif"
		case "webp":
			mimeType = "image/webp"
		case "ogg", "opus":
			mimeType = "audio/ogg"
		case "mp4":
			mimeType = "video/mp4"
		case "avi":
			mimeType = "video/avi"
		case "mov":
			mimeType = "video/quicktime"
		case "pdf":
			mimeType = "application/pdf"
		case "txt":
			mimeType = "text/plain"
		case "csv":
			mimeType = "text/csv"
		case "json":
			mimeType = "application/json"
		case "zip":
			mimeType = "application/zip"
		case "doc":
			mimeType = "application/msword"
		case "docx":
			mimeType = "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
		case "xls":
			mimeType = "application/vnd.ms-excel"
		case "xlsx":
			mimeType = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
		default:
			mimeType = normalizeMimeType(mime.TypeByExtension("." + fileExt))
		}
	}

	if (mimeType == "" || mimeType == "application/octet-stream") && len(data) > 0 {
		// Check WebP RIFF header explicitly for compatibility across Go versions.
		if len(data) >= 12 && string(data[0:4]) == "RIFF" && string(data[8:12]) == "WEBP" {
			mimeType = "image/webp"
		} else {
			detected := normalizeMimeType(http.DetectContentType(data))
			if detected != "" && detected != "application/octet-stream" {
				mimeType = detected
			} else if mimeType == "" {
				mimeType = "application/octet-stream"
			}
		}
	}
	if mimeType == "" {
		mimeType = "application/octet-stream"
	}

	// Pick canonical WhatsApp media type (prefer explicit/detected MIME so images
	// without extensions still send as native ImageMessage instead of DocumentMessage).
	var mediaType whatsmeow.MediaType
	outMime := mimeType
	switch mimeType {
	case "image/jpeg", "image/png", "image/gif", "image/webp":
		mediaType = whatsmeow.MediaImage
	case "audio/ogg":
		mediaType = whatsmeow.MediaAudio
		outMime = "audio/ogg; codecs=opus"
	case "video/mp4", "video/avi", "video/quicktime":
		mediaType = whatsmeow.MediaVideo
	default:
		switch fileExt {
		case "jpg", "jpeg":
			mediaType = whatsmeow.MediaImage
			outMime = "image/jpeg"
		case "png":
			mediaType = whatsmeow.MediaImage
			outMime = "image/png"
		case "gif":
			mediaType = whatsmeow.MediaImage
			outMime = "image/gif"
		case "webp":
			mediaType = whatsmeow.MediaImage
			outMime = "image/webp"
		case "ogg", "opus":
			mediaType = whatsmeow.MediaAudio
			outMime = "audio/ogg; codecs=opus"
		case "mp4":
			mediaType = whatsmeow.MediaVideo
			outMime = "video/mp4"
		case "avi":
			mediaType = whatsmeow.MediaVideo
			outMime = "video/avi"
		case "mov":
			mediaType = whatsmeow.MediaVideo
			outMime = "video/quicktime"
		default:
			mediaType = whatsmeow.MediaDocument
		}
	}

	outName := filename
	if outName == "" {
		ext := defaultExtensionForMime(outMime)
		switch mediaType {
		case whatsmeow.MediaImage:
			outName = "image" + ext
		case whatsmeow.MediaVideo:
			outName = "video" + ext
		case whatsmeow.MediaAudio:
			outName = "audio.ogg"
		default:
			outName = "file" + ext
		}
	}

	return mediaType, outMime, outName
}

// EditMessageRequest represents the request body for the edit message API
type EditMessageRequest struct {
	ChatJID    string `json:"chat_jid"`
	MessageID  string `json:"message_id"`
	NewMessage string `json:"new_message"`
}

func parseRecipientJID(recipient string) (types.JID, error) {
	if strings.Contains(recipient, "@") {
		return types.ParseJID(recipient)
	}
	return types.JID{
		User:   recipient,
		Server: "s.whatsapp.net",
	}, nil
}

// editWhatsAppMessage edits a previously sent text message on WhatsApp and updates messages.db
func editWhatsAppMessage(client *whatsmeow.Client, messageStore *MessageStore, chatJID, messageID, newMessage string) (bool, string) {
	if !client.IsConnected() {
		return false, "Not connected to WhatsApp"
	}

	recipientJID, err := parseRecipientJID(chatJID)
	if err != nil {
		return false, fmt.Sprintf("Error parsing JID: %v", err)
	}

	editMsg := client.BuildEdit(recipientJID, types.MessageID(messageID), &waE2E.Message{
		Conversation: proto.String(newMessage),
	})

	_, err = client.SendMessage(context.Background(), recipientJID, editMsg)
	if err != nil {
		return false, fmt.Sprintf("Error editing message: %v", err)
	}

	if err := messageStore.AppendMessageEdit(messageID, recipientJID.String(), newMessage, time.Now()); err != nil {
		fmt.Printf("Warning: edited on WhatsApp but failed to update messages.db: %v\n", err)
	}

	return true, fmt.Sprintf("Message %s edited in %s", messageID, recipientJID.String())
}

// Function to send a WhatsApp message (supports media_path, media_base64, media_url, caption, and reply_to)
func sendWhatsAppMessage(client *whatsmeow.Client, messageStore *MessageStore, req SendMessageRequest) (bool, string, string) {
	if !client.IsConnected() {
		return false, "Not connected to WhatsApp", ""
	}

	recipient := req.Recipient
	recipientJID, err := parseRecipientJID(recipient)
	if err != nil {
		return false, fmt.Sprintf("Error parsing JID: %v", err), ""
	}

	ctx := context.Background()

	// Build quoted reply ContextInfo if reply_to is set
	contextInfo, err := buildReplyContextInfo(ctx, client, messageStore, recipientJID, req.ReplyTo)
	if err != nil {
		return false, fmt.Sprintf("Error resolving reply_to: %v", err), ""
	}

	effectiveText := req.Message
	if req.Caption != "" {
		effectiveText = req.Caption
	}

	media, err := resolveMediaInput(ctx, req)
	if err != nil {
		return false, err.Error(), ""
	}

	msg := &waProto.Message{}

	// Check if we have media to send
	if media != nil {
		mediaData := media.Data
		mediaType, mimeType, baseName := classifyMedia(mediaData, media.Filename, media.MimeType)

		// Upload media to WhatsApp servers
		resp, err := client.Upload(ctx, mediaData, mediaType)
		if err != nil {
			return false, fmt.Sprintf("Error uploading media: %v", err), ""
		}

		fmt.Printf("Media uploaded type=%s mime=%s name=%s bytes=%d\n", mediaType, mimeType, baseName, len(mediaData))

		// Create the appropriate message type based on media type
		switch mediaType {
		case whatsmeow.MediaImage:
			imgMsg := &waProto.ImageMessage{
				Caption:       optionalProtoString(effectiveText),
				Mimetype:      proto.String(mimeType),
				URL:           &resp.URL,
				DirectPath:    &resp.DirectPath,
				MediaKey:      resp.MediaKey,
				FileEncSHA256: resp.FileEncSHA256,
				FileSHA256:    resp.FileSHA256,
				FileLength:    &resp.FileLength,
				ContextInfo:   contextInfo,
			}
			if cfg, _, cfgErr := image.DecodeConfig(bytes.NewReader(mediaData)); cfgErr == nil && cfg.Width > 0 && cfg.Height > 0 {
				imgMsg.Width = proto.Uint32(uint32(cfg.Width))
				imgMsg.Height = proto.Uint32(uint32(cfg.Height))
			}
			msg.ImageMessage = imgMsg
		case whatsmeow.MediaAudio:
			// Handle ogg audio files
			var seconds uint32 = 30 // Default fallback
			var waveform []byte = nil

			// Try to analyze the ogg file
			if strings.Contains(mimeType, "ogg") {
				analyzedSeconds, analyzedWaveform, err := analyzeOggOpus(mediaData)
				if err == nil {
					seconds = analyzedSeconds
					waveform = analyzedWaveform
				} else {
					return false, fmt.Sprintf("Failed to analyze Ogg Opus file: %v", err), ""
				}
			} else {
				fmt.Printf("Not an Ogg Opus file: %s\n", mimeType)
			}

			msg.AudioMessage = &waProto.AudioMessage{
				Mimetype:      proto.String(mimeType),
				URL:           &resp.URL,
				DirectPath:    &resp.DirectPath,
				MediaKey:      resp.MediaKey,
				FileEncSHA256: resp.FileEncSHA256,
				FileSHA256:    resp.FileSHA256,
				FileLength:    &resp.FileLength,
				Seconds:       proto.Uint32(seconds),
				PTT:           proto.Bool(true),
				Waveform:      waveform,
				ContextInfo:   contextInfo,
			}
		case whatsmeow.MediaVideo:
			msg.VideoMessage = &waProto.VideoMessage{
				Caption:       optionalProtoString(effectiveText),
				Mimetype:      proto.String(mimeType),
				URL:           &resp.URL,
				DirectPath:    &resp.DirectPath,
				MediaKey:      resp.MediaKey,
				FileEncSHA256: resp.FileEncSHA256,
				FileSHA256:    resp.FileSHA256,
				FileLength:    &resp.FileLength,
				ContextInfo:   contextInfo,
			}
		case whatsmeow.MediaDocument:
			msg.DocumentMessage = &waProto.DocumentMessage{
				FileName:      proto.String(baseName),
				Title:         proto.String(baseName),
				Caption:       optionalProtoString(effectiveText),
				Mimetype:      proto.String(mimeType),
				URL:           &resp.URL,
				DirectPath:    &resp.DirectPath,
				MediaKey:      resp.MediaKey,
				FileEncSHA256: resp.FileEncSHA256,
				FileSHA256:    resp.FileSHA256,
				FileLength:    &resp.FileLength,
				ContextInfo:   contextInfo,
			}
		}
	} else if contextInfo != nil {
		// Conversation cannot carry ContextInfo; use ExtendedTextMessage for quoted replies
		msg.ExtendedTextMessage = &waProto.ExtendedTextMessage{
			Text:        proto.String(effectiveText),
			ContextInfo: contextInfo,
		}
	} else {
		msg.Conversation = proto.String(effectiveText)
	}

	// Send message
	sendResp, err := client.SendMessage(ctx, recipientJID, msg)
	if err != nil {
		return false, fmt.Sprintf("Error sending message: %v", err), ""
	}

	status := fmt.Sprintf("Message sent to %s", recipient)
	if sendResp.ID != "" {
		status = fmt.Sprintf("Message sent to %s (id: %s)", recipient, sendResp.ID)
	}
	return true, status, sendResp.ID
}

// Extract media info from a message
// sanitizeDownloadFilename strips any directory components or traversal sequences from a filename.
func sanitizeDownloadFilename(name string) (string, error) {
	cleaned := strings.TrimSpace(name)
	if cleaned == "" || strings.ContainsRune(cleaned, 0) {
		return "", fmt.Errorf("invalid empty filename")
	}
	normalized := strings.ReplaceAll(cleaned, "\\", "/")
	base := path.Base(normalized)
	if base == "" || base == "." || base == ".." || strings.ContainsRune(base, 0) || strings.Contains(base, "/") {
		return "", fmt.Errorf("invalid filename: %q", name)
	}
	return base, nil
}

// resolveSafeStorePathUnder resolves storeRoot/<sanitized chatJID>/<sanitized filename>
// and guarantees the target path (and symlink target, if it exists) stays strictly inside storeRoot.
func resolveSafeStorePathUnder(storeRoot, chatJID, filename string) (string, string, error) {
	if chatJID == "" || chatJID == "." || strings.ContainsRune(chatJID, 0) ||
		strings.Contains(chatJID, "/") || strings.Contains(chatJID, "\\") || strings.Contains(chatJID, "..") {
		return "", "", fmt.Errorf("invalid chat_jid: %q", chatJID)
	}
	safeName, err := sanitizeDownloadFilename(filename)
	if err != nil {
		return "", "", err
	}
	absRoot, err := filepath.Abs(storeRoot)
	if err != nil {
		return "", "", fmt.Errorf("failed to resolve store root: %w", err)
	}
	chatDirName := strings.ReplaceAll(chatJID, ":", "_")
	chatDir := filepath.Join(absRoot, chatDirName)
	localPath := filepath.Join(chatDir, safeName)

	relChat, err := filepath.Rel(absRoot, chatDir)
	if err != nil || relChat == "." || relChat == ".." || strings.HasPrefix(relChat, ".."+string(filepath.Separator)) || filepath.IsAbs(relChat) {
		return "", "", fmt.Errorf("chat directory escapes store root")
	}
	relFile, err := filepath.Rel(absRoot, localPath)
	if err != nil || relFile == "." || relFile == ".." || strings.HasPrefix(relFile, ".."+string(filepath.Separator)) || filepath.IsAbs(relFile) {
		return "", "", fmt.Errorf("file path escapes store root")
	}
	if filepath.Dir(localPath) != chatDir {
		return "", "", fmt.Errorf("file path escapes chat directory")
	}

	evalRoot := absRoot
	if resolvedRoot, err := filepath.EvalSymlinks(absRoot); err == nil {
		evalRoot = resolvedRoot
	}
	if _, err := os.Lstat(chatDir); err == nil {
		evalChat, err := filepath.EvalSymlinks(chatDir)
		if err != nil {
			return "", "", fmt.Errorf("failed to resolve chat directory: %w", err)
		}
		relEvalChat, err := filepath.Rel(evalRoot, evalChat)
		if err != nil || relEvalChat == "." || relEvalChat == ".." || strings.HasPrefix(relEvalChat, ".."+string(filepath.Separator)) || filepath.IsAbs(relEvalChat) {
			return "", "", fmt.Errorf("chat directory symlink escapes store root")
		}
	}
	if _, err := os.Lstat(localPath); err == nil {
		evalFile, err := filepath.EvalSymlinks(localPath)
		if err != nil {
			return "", "", fmt.Errorf("failed to resolve media path: %w", err)
		}
		relEvalFile, err := filepath.Rel(evalRoot, evalFile)
		if err != nil || relEvalFile == "." || relEvalFile == ".." || strings.HasPrefix(relEvalFile, ".."+string(filepath.Separator)) || filepath.IsAbs(relEvalFile) {
			return "", "", fmt.Errorf("media file symlink escapes store root")
		}
	}

	return chatDir, localPath, nil
}

func extractMediaInfo(msg *waProto.Message) (mediaType string, filename string, url string, mediaKey []byte, fileSHA256 []byte, fileEncSHA256 []byte, fileLength uint64) {
	msg = unwrapMessage(msg)
	if msg == nil {
		return "", "", "", nil, nil, nil, 0
	}

	// Check for image message
	if img := msg.GetImageMessage(); img != nil {
		return "image", "image_" + time.Now().Format("20060102_150405") + ".jpg",
			img.GetURL(), img.GetMediaKey(), img.GetFileSHA256(), img.GetFileEncSHA256(), img.GetFileLength()
	}

	// Check for video message
	if vid := msg.GetVideoMessage(); vid != nil {
		return "video", "video_" + time.Now().Format("20060102_150405") + ".mp4",
			vid.GetURL(), vid.GetMediaKey(), vid.GetFileSHA256(), vid.GetFileEncSHA256(), vid.GetFileLength()
	}

	// Check for audio message
	if aud := msg.GetAudioMessage(); aud != nil {
		return "audio", "audio_" + time.Now().Format("20060102_150405") + ".ogg",
			aud.GetURL(), aud.GetMediaKey(), aud.GetFileSHA256(), aud.GetFileEncSHA256(), aud.GetFileLength()
	}

	// Check for document message
	if doc := msg.GetDocumentMessage(); doc != nil {
		filename := doc.GetFileName()
		if safe, err := sanitizeDownloadFilename(filename); err == nil {
			filename = safe
		} else {
			filename = "document_" + time.Now().Format("20060102_150405")
		}
		if filepath.Ext(filename) == "" {
			if mt := doc.GetMimetype(); mt != "" {
				if exts, err := mime.ExtensionsByType(mt); err == nil && len(exts) > 0 {
					filename += exts[0]
				} else if strings.Contains(strings.ToLower(mt), "pdf") {
					filename += ".pdf"
				}
			}
		}
		return "document", filename,
			doc.GetURL(), doc.GetMediaKey(), doc.GetFileSHA256(), doc.GetFileEncSHA256(), doc.GetFileLength()
	}

	return "", "", "", nil, nil, nil, 0
}

// Handle regular incoming messages with media support
func handleMessage(client *whatsmeow.Client, messageStore *MessageStore, msg *events.Message, logger waLog.Logger) {
	// Save message to database
	chatJID := msg.Info.Chat.String()
	sender := msg.Info.Sender.User

	// Get appropriate chat name (pass nil for conversation since we don't have one for regular messages)
	name := GetChatName(client, messageStore, msg.Info.Chat, chatJID, nil, sender, logger)
	if (name == "" || name == msg.Info.Chat.User) && !msg.Info.IsFromMe && msg.Info.PushName != "" && msg.Info.Chat.Server != "g.us" {
		name = msg.Info.PushName
	}

	// Update chat in database with the message timestamp (keeps last message time updated)
	err := messageStore.StoreChat(chatJID, name, msg.Info.Timestamp)
	if err != nil {
		logger.Warnf("Failed to store chat: %v", err)
	} else if msg.Info.IsFromMe {
		if err := messageStore.SetUnreadCount(chatJID, 0); err != nil {
			logger.Warnf("Failed to reset unread count: %v", err)
		}
	} else if msg.Info.Chat.Server != types.BroadcastServer {
		if err := messageStore.IncrementUnreadCount(chatJID); err != nil {
			logger.Warnf("Failed to increment unread count: %v", err)
		}
	}

	// Extract member label/tag if present (can arrive via ProtocolMessage with no text/media)
	if msg.Info.Chat.Server == "g.us" {
		if label := extractMemberLabel(msg.Message); label != nil {
			ts := label.GetLabelTimestamp()
			if ts == 0 {
				ts = msg.Info.Timestamp.Unix()
			}
			_ = messageStore.UpsertGroupMemberTag(chatJID, msg.Info.Sender.ToNonAD().String(), label.GetLabel(), ts)
		}
	}

	// Handle incoming message edits
	var editPM *waE2E.ProtocolMessage
	if em := msg.Message.GetEditedMessage(); em != nil && em.GetMessage() != nil {
		editPM = em.GetMessage().GetProtocolMessage()
	} else if pm := msg.Message.GetProtocolMessage(); pm != nil {
		editPM = pm
	}
	if editPM != nil && editPM.GetType() == waE2E.ProtocolMessage_MESSAGE_EDIT && editPM.GetKey() != nil && editPM.GetEditedMessage() != nil {
		editedText := extractTextContent(editPM.GetEditedMessage())
		if editedText != "" {
			if err := messageStore.AppendMessageEdit(editPM.GetKey().GetID(), chatJID, editedText, msg.Info.Timestamp); err != nil {
				logger.Warnf("Failed to update edited message in DB: %v", err)
			}
		}
	}

	// Handle incoming message deletions ("Delete for everyone" / REVOKE) without removing original text
	if pm := unwrapMessage(msg.Message).GetProtocolMessage(); pm != nil && pm.GetType() == waE2E.ProtocolMessage_REVOKE && pm.GetKey() != nil {
		if err := messageStore.MarkMessageDeleted(pm.GetKey().GetID(), chatJID, msg.Info.Timestamp); err != nil {
			logger.Warnf("Failed to mark deleted message in DB: %v", err)
		}
	}

	// Download and ingest shared group history bundles (WhatsApp "Group Message History")
	if bundle := unwrapMessage(msg.Message).GetMessageHistoryBundle(); bundle != nil {
		go ingestGroupHistoryBundle(client, messageStore, chatJID, bundle, logger)
	}

	// Capture poll creation metadata (options, selectable count, secret)
	if extractPollCreation(msg.Message) != nil {
		storePollFromMessage(context.Background(), client, messageStore, msg.Info.ID, chatJID, msg.Info.Sender, msg.Message, nil, msg.Info.Timestamp, logger)
	}

	// Decrypt and store live poll votes (before the empty content/media skip)
	if pollUpdate := unwrapMessage(msg.Message).GetPollUpdateMessage(); pollUpdate != nil {
		handlePollUpdateEvent(context.Background(), client, messageStore, msg, pollUpdate, logger)
	}

	// Extract text content
	content := extractTextContent(msg.Message)

	// Extract media info
	mediaType, filename, url, mediaKey, fileSHA256, fileEncSHA256, fileLength := extractMediaInfo(msg.Message)

	// Skip if there's no content and no media
	if content == "" && mediaType == "" {
		return
	}

	// Store message in database
	err = messageStore.StoreMessage(
		msg.Info.ID,
		chatJID,
		sender,
		content,
		msg.Info.Timestamp,
		msg.Info.IsFromMe,
		mediaType,
		filename,
		url,
		mediaKey,
		fileSHA256,
		fileEncSHA256,
		fileLength,
	)

	if err != nil {
		logger.Warnf("Failed to store message: %v", err)
	} else {
		// Log message reception
		timestamp := msg.Info.Timestamp.Format("2006-01-02 15:04:05")
		direction := "←"
		if msg.Info.IsFromMe {
			direction = "→"
		}

		// Log based on message type
		if mediaType != "" {
			fmt.Printf("[%s] %s %s: [%s: %s] %s\n", timestamp, direction, sender, mediaType, filename, content)
		} else if content != "" {
			fmt.Printf("[%s] %s %s: %s\n", timestamp, direction, sender, content)
		}

		// Trigger Antigravity on "!agy <prompt>" from self on live messages
		if msg.Info.IsFromMe && msg.Info.Timestamp.After(bridgeStartTime.Add(-2*time.Second)) {
			if _, isBotReply := botSentIDs.LoadAndDelete(msg.Info.ID); !isBotReply {
				if prompt, ok := extractAgyPrompt(content); ok {
					go runAgyAndReply(client, chatJID, name, prompt, logger)
				}
			}
		}

		// Opt-in automatic voice transcription via Gemini API
		if mediaType == "audio" && isAutoTranscribeEnabled() {
			go func(id, chat string) {
				if _, err := transcribeAndStoreAudio(client, messageStore, id, chat, logger); err != nil && logger != nil {
					logger.Warnf("Auto-transcribe failed for %s in %s: %v", id, chat, err)
				}
			}(msg.Info.ID, chatJID)
		}
	}
}

// DownloadMediaRequest represents the request body for the download media API
type DownloadMediaRequest struct {
	MessageID string `json:"message_id"`
	ChatJID   string `json:"chat_jid"`
}

// DownloadMediaResponse represents the response for the download media API
type DownloadMediaResponse struct {
	Success  bool   `json:"success"`
	Message  string `json:"message"`
	Filename string `json:"filename,omitempty"`
	Path     string `json:"path,omitempty"`
}

// Store additional media info in the database
func (store *MessageStore) StoreMediaInfo(id, chatJID, url string, mediaKey, fileSHA256, fileEncSHA256 []byte, fileLength uint64) error {
	_, err := store.db.Exec(
		"UPDATE messages SET url = ?, media_key = ?, file_sha256 = ?, file_enc_sha256 = ?, file_length = ? WHERE id = ? AND chat_jid = ?",
		url, mediaKey, fileSHA256, fileEncSHA256, fileLength, id, chatJID,
	)
	return err
}

// Get media info from the database
func (store *MessageStore) GetMediaInfo(id, chatJID string) (string, string, string, []byte, []byte, []byte, uint64, error) {
	var mediaType, filename, url string
	var mediaKey, fileSHA256, fileEncSHA256 []byte
	var fileLength uint64

	err := store.db.QueryRow(
		"SELECT media_type, filename, url, media_key, file_sha256, file_enc_sha256, file_length FROM messages WHERE id = ? AND chat_jid = ?",
		id, chatJID,
	).Scan(&mediaType, &filename, &url, &mediaKey, &fileSHA256, &fileEncSHA256, &fileLength)

	return mediaType, filename, url, mediaKey, fileSHA256, fileEncSHA256, fileLength, err
}

// MediaDownloader implements the whatsmeow.DownloadableMessage interface
type MediaDownloader struct {
	URL           string
	DirectPath    string
	MediaKey      []byte
	FileLength    uint64
	FileSHA256    []byte
	FileEncSHA256 []byte
	MediaType     whatsmeow.MediaType
}

// GetDirectPath implements the DownloadableMessage interface
func (d *MediaDownloader) GetDirectPath() string {
	return d.DirectPath
}

// GetURL implements the DownloadableMessage interface
func (d *MediaDownloader) GetURL() string {
	return d.URL
}

// GetMediaKey implements the DownloadableMessage interface
func (d *MediaDownloader) GetMediaKey() []byte {
	return d.MediaKey
}

// GetFileLength implements the DownloadableMessage interface
func (d *MediaDownloader) GetFileLength() uint64 {
	return d.FileLength
}

// GetFileSHA256 implements the DownloadableMessage interface
func (d *MediaDownloader) GetFileSHA256() []byte {
	return d.FileSHA256
}

// GetFileEncSHA256 implements the DownloadableMessage interface
func (d *MediaDownloader) GetFileEncSHA256() []byte {
	return d.FileEncSHA256
}

// GetMediaType implements the DownloadableMessage interface
func (d *MediaDownloader) GetMediaType() whatsmeow.MediaType {
	return d.MediaType
}

// Function to download media from a message
func downloadMedia(client *whatsmeow.Client, messageStore *MessageStore, messageID, chatJID string) (bool, string, string, string, error) {
	// Query the database for the message
	var mediaType, filename, url string
	var mediaKey, fileSHA256, fileEncSHA256 []byte
	var fileLength uint64
	var err error

	// Get media info from the database
	mediaType, filename, url, mediaKey, fileSHA256, fileEncSHA256, fileLength, err = messageStore.GetMediaInfo(messageID, chatJID)

	if err != nil {
		// Try to get basic info if extended info isn't available
		err = messageStore.db.QueryRow(
			"SELECT media_type, filename FROM messages WHERE id = ? AND chat_jid = ?",
			messageID, chatJID,
		).Scan(&mediaType, &filename)

		if err != nil {
			return false, "", "", "", fmt.Errorf("failed to find message: %v", err)
		}
	}

	// Check if this is a media message
	if mediaType == "" {
		return false, "", "", "", fmt.Errorf("not a media message")
	}

	// Validate chatJID and filename stay strictly within store/
	chatDir, absPath, err := resolveSafeStorePathUnder("store", chatJID, filename)
	if err != nil {
		return false, "", "", "", fmt.Errorf("unsafe media path: %v", err)
	}
	localPath := absPath
	filename = filepath.Base(absPath)

	// Create directory for the chat if it doesn't exist
	if err := os.MkdirAll(chatDir, 0755); err != nil {
		return false, "", "", "", fmt.Errorf("failed to create chat directory: %v", err)
	}

	// Re-check after directory creation in case of symlink races
	if _, _, err := resolveSafeStorePathUnder("store", chatJID, filename); err != nil {
		return false, "", "", "", fmt.Errorf("unsafe media path: %v", err)
	}

	// Check if file already exists
	if _, err := os.Stat(localPath); err == nil {
		// File exists, return it
		return true, mediaType, filename, absPath, nil
	}

	// If we don't have all the media info we need, we can't download
	if url == "" || len(mediaKey) == 0 || len(fileSHA256) == 0 || len(fileEncSHA256) == 0 || fileLength == 0 {
		return false, "", "", "", fmt.Errorf("incomplete media information for download")
	}

	fmt.Printf("Attempting to download media for message %s in chat %s...\n", messageID, chatJID)

	// Extract direct path from URL
	directPath := extractDirectPathFromURL(url)

	// Create a downloader that implements DownloadableMessage
	var waMediaType whatsmeow.MediaType
	switch mediaType {
	case "image":
		waMediaType = whatsmeow.MediaImage
	case "video":
		waMediaType = whatsmeow.MediaVideo
	case "audio":
		waMediaType = whatsmeow.MediaAudio
	case "document":
		waMediaType = whatsmeow.MediaDocument
	default:
		return false, "", "", "", fmt.Errorf("unsupported media type: %s", mediaType)
	}

	downloader := &MediaDownloader{
		URL:           url,
		DirectPath:    directPath,
		MediaKey:      mediaKey,
		FileLength:    fileLength,
		FileSHA256:    fileSHA256,
		FileEncSHA256: fileEncSHA256,
		MediaType:     waMediaType,
	}

	// Download the media using whatsmeow client
	mediaData, err := client.Download(context.Background(), downloader)
	if err != nil {
		return false, "", "", "", fmt.Errorf("failed to download media: %v", err)
	}

	// Save the downloaded media to file
	if err := os.WriteFile(localPath, mediaData, 0644); err != nil {
		return false, "", "", "", fmt.Errorf("failed to save media file: %v", err)
	}

	fmt.Printf("Successfully downloaded %s media to %s (%d bytes)\n", mediaType, absPath, len(mediaData))
	return true, mediaType, filename, absPath, nil
}

// Extract direct path (including query auth params) from a WhatsApp media URL
func extractDirectPathFromURL(rawURL string) string {
	if parsed, err := url.Parse(rawURL); err == nil && parsed.Path != "" {
		return parsed.RequestURI()
	}

	// Fallback: find the path+query part after the domain
	parts := strings.SplitN(rawURL, ".net/", 2)
	if len(parts) < 2 {
		return rawURL // Return original URL if parsing fails
	}

	return "/" + parts[1]
}

type GroupParticipantInfo struct {
	JID         string `json:"jid"`
	PhoneNumber string `json:"phone_number"`
	LID         string `json:"lid,omitempty"`
	Name        string `json:"name"`
	Role        string `json:"role"`
	MemberTag   string `json:"member_tag,omitempty"`
}

type GroupParticipantsResponse struct {
	Success          bool                   `json:"success"`
	Message          string                 `json:"message,omitempty"`
	GroupJID         string                 `json:"group_jid,omitempty"`
	GroupName        string                 `json:"group_name,omitempty"`
	ParticipantCount int                    `json:"participant_count,omitempty"`
	Participants     []GroupParticipantInfo `json:"participants,omitempty"`
}

type ProfilePictureResponse struct {
	Success  bool   `json:"success"`
	Message  string `json:"message,omitempty"`
	JID      string `json:"jid,omitempty"`
	ID       string `json:"id,omitempty"`
	Type     string `json:"type,omitempty"`
	URL      string `json:"url,omitempty"`
	FilePath string `json:"file_path,omitempty"`
}

// extractMemberLabel extracts a Group Member Tag from ProtocolMessage or message ContextInfo
func extractMemberLabel(msg *waProto.Message) *waE2E.MemberLabel {
	msg = unwrapMessage(msg)
	if msg == nil {
		return nil
	}
	if pm := msg.GetProtocolMessage(); pm != nil && pm.GetMemberLabel() != nil {
		return pm.GetMemberLabel()
	}
	for _, ci := range []*waE2E.ContextInfo{
		msg.GetExtendedTextMessage().GetContextInfo(),
		msg.GetImageMessage().GetContextInfo(),
		msg.GetVideoMessage().GetContextInfo(),
		msg.GetAudioMessage().GetContextInfo(),
		msg.GetDocumentMessage().GetContextInfo(),
		msg.GetStickerMessage().GetContextInfo(),
	} {
		if ci != nil && ci.GetMemberLabel() != nil {
			return ci.GetMemberLabel()
		}
	}
	return nil
}

// GetMessageAnchor returns the stored message ID, is_from_me, and timestamp for a specific message in a chat.
func (store *MessageStore) GetMessageAnchor(chatJID, messageID string) (string, bool, time.Time, bool) {
	var msgID string
	var isFromMe bool
	var ts time.Time
	err := store.db.QueryRow(
		`SELECT id, is_from_me, timestamp FROM messages
		 WHERE chat_jid = ? AND id = ?`,
		chatJID, messageID,
	).Scan(&msgID, &isFromMe, &ts)
	if err != nil || msgID == "" {
		return "", false, time.Time{}, false
	}
	return msgID, isFromMe, ts, true
}

// requestGroupHistorySync asks the primary device for an on-demand history sync batch
// for chatJID so participant member_label entries, polls, and message ContextInfo labels are synced.
func requestGroupHistorySync(client *whatsmeow.Client, messageStore *MessageStore, chatJID string, logger waLog.Logger) error {
	return requestGroupHistorySyncWithAnchor(client, messageStore, chatJID, "", 50, logger)
}

func requestGroupHistorySyncWithAnchor(client *whatsmeow.Client, messageStore *MessageStore, chatJID, anchorMessageID string, count int, logger waLog.Logger) error {
	if client == nil || !client.IsConnected() {
		return fmt.Errorf("client not connected")
	}
	jid, err := types.ParseJID(chatJID)
	if err != nil || jid.Server != types.GroupServer {
		return fmt.Errorf("invalid group JID: %s", chatJID)
	}
	if count <= 0 {
		count = 50
	}
	var msgID string
	var isFromMe bool
	var ts time.Time
	var ok bool
	if anchorMessageID != "" {
		msgID, isFromMe, ts, ok = messageStore.GetMessageAnchor(chatJID, anchorMessageID)
	} else {
		msgID, isFromMe, ts, ok = messageStore.GetLatestMessageAnchor(chatJID)
	}
	if !ok {
		return fmt.Errorf("no message anchor in store for %s (anchor=%q)", chatJID, anchorMessageID)
	}
	anchor := &types.MessageInfo{
		MessageSource: types.MessageSource{
			Chat:     jid,
			IsFromMe: isFromMe,
			IsGroup:  true,
		},
		ID:        msgID,
		Timestamp: ts,
	}
	reqMsg := client.BuildHistorySyncRequest(anchor, count)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if _, err := client.SendPeerMessage(ctx, reqMsg); err != nil {
		return err
	}
	if logger != nil {
		logger.Infof("Requested on-demand history sync for %s (anchor=%s, count=%d)", chatJID, msgID, count)
	}
	return nil
}

func maybeTriggerGroupTagSync(client *whatsmeow.Client, messageStore *MessageStore, chatJID string, logger waLog.Logger, force bool) bool {
	if !force {
		if lastVal, ok := groupTagSyncCooldown.Load(chatJID); ok {
			if lastTime, ok := lastVal.(time.Time); ok && time.Since(lastTime) < 10*time.Minute {
				return false
			}
		}
	}
	groupTagSyncCooldown.Store(chatJID, time.Now())
	if err := requestGroupHistorySync(client, messageStore, chatJID, logger); err != nil {
		if logger != nil {
			logger.Warnf("On-demand history sync request failed for %s: %v", chatJID, err)
		}
		return false
	}
	return true
}

func backfillUntaggedGroups(client *whatsmeow.Client, messageStore *MessageStore, logger waLog.Logger) {
	time.Sleep(5 * time.Second)
	jids, err := messageStore.ListGroupsNeedingTagBackfill()
	if err != nil {
		if logger != nil {
			logger.Warnf("Failed to list groups for tag backfill: %v", err)
		}
		return
	}
	if len(jids) == 0 {
		return
	}
	if logger != nil {
		logger.Infof("Starting background member_tag backfill for %d group(s)", len(jids))
	}
	for _, chatJID := range jids {
		if !client.IsConnected() {
			return
		}
		maybeTriggerGroupTagSync(client, messageStore, chatJID, logger, false)
		time.Sleep(500 * time.Millisecond)
	}
}

func getGeminiAPIKey() string {
	if k := strings.TrimSpace(os.Getenv("GEMINI_API_KEY")); k != "" {
		return k
	}
	return strings.TrimSpace(os.Getenv("GOOGLE_API_KEY"))
}

func isAutoTranscribeEnabled() bool {
	v := strings.ToLower(strings.TrimSpace(os.Getenv("AUTO_TRANSCRIBE_AUDIO")))
	if v != "1" && v != "true" && v != "yes" {
		return false
	}
	return getGeminiAPIKey() != ""
}

func transcribeAudioWithGemini(filePath string) (string, error) {
	apiKey := getGeminiAPIKey()
	if apiKey == "" {
		return "", fmt.Errorf("GEMINI_API_KEY is not set")
	}
	data, err := os.ReadFile(filePath)
	if err != nil {
		return "", fmt.Errorf("read audio file: %w", err)
	}
	if len(data) == 0 {
		return "", fmt.Errorf("audio file is empty")
	}
	if len(data) > 15*1024*1024 {
		return "", fmt.Errorf("audio file exceeds 15MB inline limit (%d bytes)", len(data))
	}

	mimeType := "audio/ogg"
	switch strings.ToLower(filepath.Ext(filePath)) {
	case ".mp3":
		mimeType = "audio/mpeg"
	case ".m4a", ".mp4":
		mimeType = "audio/mp4"
	case ".wav":
		mimeType = "audio/wav"
	case ".aac":
		mimeType = "audio/aac"
	}

	model := strings.TrimSpace(os.Getenv("GEMINI_TRANSCRIBE_MODEL"))
	if model == "" {
		model = "gemini-flash-lite-latest"
	}

	reqBody := map[string]any{
		"contents": []map[string]any{
			{
				"parts": []map[string]any{
					{
						"inline_data": map[string]string{
							"mime_type": mimeType,
							"data":      base64.StdEncoding.EncodeToString(data),
						},
					},
					{
						"text": "Transcribe this voice message accurately in its original language (e.g. Hebrew, Russian, English, or mixed). Return only the transcript text, with no extra commentary.",
					},
				},
			},
		},
	}
	payload, err := json.Marshal(reqBody)
	if err != nil {
		return "", err
	}

	endpoint := fmt.Sprintf("https://generativelanguage.googleapis.com/v1beta/models/%s:generateContent", url.PathEscape(model))
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-goog-api-key", apiKey)

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	respBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", err
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("gemini API HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(respBytes)))
	}

	var parsed struct {
		Candidates []struct {
			Content struct {
				Parts []struct {
					Text string `json:"text"`
				} `json:"parts"`
			} `json:"content"`
		} `json:"candidates"`
	}
	if err := json.Unmarshal(respBytes, &parsed); err != nil {
		return "", fmt.Errorf("parse gemini response: %w", err)
	}

	var parts []string
	if len(parsed.Candidates) > 0 {
		for _, p := range parsed.Candidates[0].Content.Parts {
			if t := strings.TrimSpace(p.Text); t != "" {
				parts = append(parts, t)
			}
		}
	}
	transcript := strings.TrimSpace(strings.Join(parts, " "))
	if transcript == "" {
		return "", fmt.Errorf("gemini returned an empty transcript")
	}
	return transcript, nil
}

func transcribeAndStoreAudio(client *whatsmeow.Client, messageStore *MessageStore, messageID, chatJID string, logger waLog.Logger) (string, error) {
	ok, mediaType, _, absPath, err := downloadMedia(client, messageStore, messageID, chatJID)
	if err != nil || !ok {
		if err == nil {
			err = fmt.Errorf("failed to download audio media")
		}
		return "", err
	}
	if mediaType != "audio" && !strings.HasSuffix(strings.ToLower(absPath), ".ogg") {
		return "", fmt.Errorf("message %s is not audio (media_type=%s)", messageID, mediaType)
	}

	transcript, err := transcribeAudioWithGemini(absPath)
	if err != nil {
		return "", err
	}

	var existing string
	_ = messageStore.db.QueryRow(
		"SELECT COALESCE(content, '') FROM messages WHERE id = ? AND chat_jid = ?",
		messageID, chatJID,
	).Scan(&existing)

	newContent := "[Transcript]: " + transcript
	if trimmed := strings.TrimSpace(existing); trimmed != "" && !strings.Contains(trimmed, "[Transcript]:") {
		newContent = trimmed + "\n[Transcript]: " + transcript
	}
	if err := messageStore.UpdateMessageContent(messageID, chatJID, newContent); err != nil {
		return "", err
	}
	if logger != nil {
		logger.Infof("Transcribed audio %s in %s (%d chars)", messageID, chatJID, len(transcript))
	}
	return transcript, nil
}

// Start a REST API server to expose the WhatsApp client functionality
func startRESTServer(client *whatsmeow.Client, messageStore *MessageStore, port int) {
	// Handler for sending messages
	http.HandleFunc("/api/send", func(w http.ResponseWriter, r *http.Request) {
		// Only allow POST requests
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		// Enforce generous request size limit for base64-encoded media uploads
		r.Body = http.MaxBytesReader(w, r.Body, maxSendRequestBodyBytes)

		// Parse the request body
		var req SendMessageRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			w.Header().Set("Content-Type", "application/json")
			if strings.Contains(err.Error(), "http: request body too large") {
				w.WriteHeader(http.StatusRequestEntityTooLarge)
				json.NewEncoder(w).Encode(SendMessageResponse{
					Success: false,
					Message: fmt.Sprintf("Request body exceeds %d byte limit", maxSendRequestBodyBytes),
				})
				return
			}
			w.WriteHeader(http.StatusBadRequest)
			json.NewEncoder(w).Encode(SendMessageResponse{
				Success: false,
				Message: fmt.Sprintf("Invalid request format: %v", err),
			})
			return
		}

		// Validate request
		if req.Recipient == "" {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			json.NewEncoder(w).Encode(SendMessageResponse{
				Success: false,
				Message: "Recipient is required",
			})
			return
		}

		if req.Message == "" && req.Caption == "" && req.MediaPath == "" && req.MediaBase64 == "" && req.MediaURL == "" {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			json.NewEncoder(w).Encode(SendMessageResponse{
				Success: false,
				Message: "Message, caption, or media source (media_path, media_base64, media_url) is required",
			})
			return
		}

		fmt.Printf("Received request to send message recipient=%s has_path=%t has_b64=%t has_url=%t filename=%s mime=%s reply_to=%s\n",
			req.Recipient, req.MediaPath != "", req.MediaBase64 != "", req.MediaURL != "", req.Filename, req.MimeType, req.ReplyTo)

		// Send the message
		success, message, messageID := sendWhatsAppMessage(client, messageStore, req)
		fmt.Println("Message sent", success, message)
		// Set response headers
		w.Header().Set("Content-Type", "application/json")

		// Set appropriate status code
		if !success {
			w.WriteHeader(http.StatusInternalServerError)
		}

		// Send response
		json.NewEncoder(w).Encode(SendMessageResponse{
			Success:   success,
			Message:   message,
			MessageID: messageID,
		})
	})

	// Handler for downloading media
	http.HandleFunc("/api/download", func(w http.ResponseWriter, r *http.Request) {
		// Only allow POST requests
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		// Parse the request body
		var req DownloadMediaRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "Invalid request format", http.StatusBadRequest)
			return
		}

		// Validate request
		if req.MessageID == "" || req.ChatJID == "" {
			http.Error(w, "Message ID and Chat JID are required", http.StatusBadRequest)
			return
		}

		// Download the media
		success, mediaType, filename, path, err := downloadMedia(client, messageStore, req.MessageID, req.ChatJID)

		// Set response headers
		w.Header().Set("Content-Type", "application/json")

		// Handle download result
		if !success || err != nil {
			errMsg := "Unknown error"
			if err != nil {
				errMsg = err.Error()
			}

			w.WriteHeader(http.StatusInternalServerError)
			json.NewEncoder(w).Encode(DownloadMediaResponse{
				Success: false,
				Message: fmt.Sprintf("Failed to download media: %s", errMsg),
			})
			return
		}

		// Send successful response
		json.NewEncoder(w).Encode(DownloadMediaResponse{
			Success:  true,
			Message:  fmt.Sprintf("Successfully downloaded %s media", mediaType),
			Filename: filename,
			Path:     path,
		})
	})

	// Handler for listing group participants and their group member tags
	http.HandleFunc("/api/group-participants", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		chatJID := r.URL.Query().Get("chat_jid")
		if chatJID == "" && r.Method == http.MethodPost {
			var body struct {
				ChatJID string `json:"chat_jid"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			chatJID = body.ChatJID
		}

		w.Header().Set("Content-Type", "application/json")
		if chatJID == "" {
			w.WriteHeader(http.StatusBadRequest)
			json.NewEncoder(w).Encode(GroupParticipantsResponse{
				Success: false,
				Message: "chat_jid is required",
			})
			return
		}

		jid, err := types.ParseJID(chatJID)
		if err != nil || jid.Server != types.GroupServer {
			w.WriteHeader(http.StatusBadRequest)
			json.NewEncoder(w).Encode(GroupParticipantsResponse{
				Success: false,
				Message: "chat_jid must be a valid group JID ending in @g.us",
			})
			return
		}

		groupInfo, err := client.GetGroupInfo(context.Background(), jid)
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			json.NewEncoder(w).Encode(GroupParticipantsResponse{
				Success: false,
				Message: fmt.Sprintf("Failed to get group info: %v", err),
			})
			return
		}

		tags, _ := messageStore.GetGroupMemberTags(chatJID)
		forceRefresh := r.URL.Query().Get("refresh") == "true"
		if len(tags) == 0 || forceRefresh {
			if requested := maybeTriggerGroupTagSync(client, messageStore, chatJID, client.Log, forceRefresh); requested && len(tags) == 0 {
				deadline := time.Now().Add(2500 * time.Millisecond)
				for time.Now().Before(deadline) {
					time.Sleep(250 * time.Millisecond)
					if refreshed, err := messageStore.GetGroupMemberTags(chatJID); err == nil && len(refreshed) > 0 {
						tags = refreshed
						break
					}
				}
			}
		}
		participants := make([]GroupParticipantInfo, 0, len(groupInfo.Participants))
		for _, p := range groupInfo.Participants {
			pnJID := p.PhoneNumber
			lidJID := p.LID
			if lidJID.IsEmpty() && p.JID.Server == types.HiddenUserServer {
				lidJID = p.JID
			}
			if pnJID.IsEmpty() && !lidJID.IsEmpty() && client.Store != nil && client.Store.LIDs != nil {
				if resolved, err := client.Store.LIDs.GetPNForLID(context.Background(), lidJID); err == nil && !resolved.IsEmpty() {
					pnJID = resolved
				}
			}
			if pnJID.IsEmpty() && p.JID.Server == types.DefaultUserServer {
				pnJID = p.JID
			}

			resolvedJID := p.JID.String()
			if !pnJID.IsEmpty() {
				resolvedJID = pnJID.String()
			}
			phoneNumber := ""
			if !pnJID.IsEmpty() {
				phoneNumber = pnJID.User
			} else {
				phoneNumber = p.JID.User
			}

			name := ""
			var lookupJIDs []types.JID
			if !pnJID.IsEmpty() {
				lookupJIDs = append(lookupJIDs, pnJID)
			}
			lookupJIDs = append(lookupJIDs, p.JID)
			if !lidJID.IsEmpty() && lidJID != p.JID {
				lookupJIDs = append(lookupJIDs, lidJID)
			}
			for _, candidate := range lookupJIDs {
				contact, err := client.Store.Contacts.GetContact(context.Background(), candidate)
				if err != nil {
					continue
				}
				if contact.FullName != "" {
					name = contact.FullName
					break
				}
				if contact.FirstName != "" {
					name = contact.FirstName
					break
				}
				if contact.PushName != "" {
					name = contact.PushName
					break
				}
				if contact.BusinessName != "" {
					name = contact.BusinessName
					break
				}
			}
			if name == "" && p.DisplayName != "" {
				name = p.DisplayName
			}
			if name == "" {
				name = phoneNumber
			}

			role := "member"
			if p.IsSuperAdmin {
				role = "superadmin"
			} else if p.IsAdmin {
				role = "admin"
			}

			memberTag := ""
			for _, key := range []string{p.JID.String(), lidJID.String(), pnJID.String(), p.JID.User, lidJID.User, pnJID.User} {
				if key != "" {
					if t, ok := tags[key]; ok {
						memberTag = t
						break
					}
				}
			}

			participants = append(participants, GroupParticipantInfo{
				JID:         resolvedJID,
				PhoneNumber: phoneNumber,
				LID:         lidJID.String(),
				Name:        name,
				Role:        role,
				MemberTag:   memberTag,
			})
		}

		json.NewEncoder(w).Encode(GroupParticipantsResponse{
			Success:          true,
			GroupJID:         chatJID,
			GroupName:        groupInfo.Name,
			ParticipantCount: len(participants),
			Participants:     participants,
		})
	})

	// Handler to trigger on-demand member_tag backfill via HistorySync
	http.HandleFunc("/api/backfill-group-tags", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req struct {
			ChatJID         string `json:"chat_jid"`
			AnchorMessageID string `json:"anchor_message_id"`
			Count           int    `json:"count"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")
		if req.ChatJID != "" {
			err := requestGroupHistorySyncWithAnchor(client, messageStore, req.ChatJID, req.AnchorMessageID, req.Count, client.Log)
			if err != nil {
				w.WriteHeader(http.StatusBadRequest)
				json.NewEncoder(w).Encode(map[string]any{"success": false, "message": err.Error()})
				return
			}
			json.NewEncoder(w).Encode(map[string]any{"success": true, "message": "Requested on-demand history sync", "chat_jid": req.ChatJID, "anchor_message_id": req.AnchorMessageID, "count": req.Count})
			return
		}
		go backfillUntaggedGroups(client, messageStore, client.Log)
		json.NewEncoder(w).Encode(map[string]any{"success": true, "message": "Started background backfill for untagged groups"})
	})

	// Handler to transcribe a specific audio message on demand via Gemini API
	http.HandleFunc("/api/transcribe", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req struct {
			MessageID string `json:"message_id"`
			ChatJID   string `json:"chat_jid"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.MessageID == "" || req.ChatJID == "" {
			http.Error(w, "message_id and chat_jid are required", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		transcript, err := transcribeAndStoreAudio(client, messageStore, req.MessageID, req.ChatJID, client.Log)
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			json.NewEncoder(w).Encode(map[string]any{"success": false, "message": err.Error()})
			return
		}
		json.NewEncoder(w).Encode(map[string]any{
			"success":    true,
			"message_id": req.MessageID,
			"chat_jid":   req.ChatJID,
			"transcript": transcript,
		})
	})

	// Handler for editing a previously sent message
	http.HandleFunc("/api/edit", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		var req EditMessageRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "Invalid request format", http.StatusBadRequest)
			return
		}

		if req.ChatJID == "" || req.MessageID == "" || req.NewMessage == "" {
			http.Error(w, "chat_jid, message_id, and new_message are required", http.StatusBadRequest)
			return
		}

		success, message := editWhatsAppMessage(client, messageStore, req.ChatJID, req.MessageID, req.NewMessage)
		w.Header().Set("Content-Type", "application/json")
		if !success {
			w.WriteHeader(http.StatusInternalServerError)
		}
		json.NewEncoder(w).Encode(SendMessageResponse{
			Success: success,
			Message: message,
		})
	})

	// Handler for fetching (and optionally downloading) a user's or group's profile picture
	http.HandleFunc("/api/profile-picture", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		target := r.URL.Query().Get("jid")
		preview := r.URL.Query().Get("preview") == "true"
		download := r.URL.Query().Get("download") != "false"

		if target == "" && r.Method == http.MethodPost {
			var body struct {
				JID      string `json:"jid"`
				Preview  bool   `json:"preview"`
				Download *bool  `json:"download"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err == nil {
				target = body.JID
				preview = body.Preview
				if body.Download != nil {
					download = *body.Download
				}
			}
		}

		w.Header().Set("Content-Type", "application/json")
		if target == "" {
			w.WriteHeader(http.StatusBadRequest)
			json.NewEncoder(w).Encode(ProfilePictureResponse{
				Success: false,
				Message: "jid is required",
			})
			return
		}

		if !client.IsConnected() {
			w.WriteHeader(http.StatusServiceUnavailable)
			json.NewEncoder(w).Encode(ProfilePictureResponse{
				Success: false,
				Message: "Not connected to WhatsApp",
			})
			return
		}

		targetJID, err := parseRecipientJID(target)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			json.NewEncoder(w).Encode(ProfilePictureResponse{
				Success: false,
				Message: fmt.Sprintf("Error parsing JID: %v", err),
			})
			return
		}

		params := &whatsmeow.GetProfilePictureParams{Preview: preview}
		picInfo, err := client.GetProfilePictureInfo(context.Background(), targetJID, params)
		if (err != nil || picInfo == nil) && targetJID.Server == types.HiddenUserServer && client.Store != nil && client.Store.LIDs != nil {
			if pnJID, lidErr := client.Store.LIDs.GetPNForLID(context.Background(), targetJID); lidErr == nil && !pnJID.IsEmpty() {
				if altInfo, altErr := client.GetProfilePictureInfo(context.Background(), pnJID, params); altErr == nil && altInfo != nil {
					picInfo = altInfo
					err = nil
					targetJID = pnJID
				}
			}
		}

		if err != nil {
			json.NewEncoder(w).Encode(ProfilePictureResponse{
				Success: false,
				JID:     targetJID.String(),
				Message: fmt.Sprintf("Could not retrieve profile picture: %v", err),
			})
			return
		}
		if picInfo == nil || picInfo.URL == "" {
			json.NewEncoder(w).Encode(ProfilePictureResponse{
				Success: false,
				JID:     targetJID.String(),
				Message: "No profile picture available",
			})
			return
		}

		filePath := ""
		if download {
			picDir := filepath.Join("store", "profile_pictures")
			if mkErr := os.MkdirAll(picDir, 0755); mkErr != nil {
				w.WriteHeader(http.StatusInternalServerError)
				json.NewEncoder(w).Encode(ProfilePictureResponse{
					Success: false,
					JID:     targetJID.String(),
					Message: fmt.Sprintf("Failed to create profile_pictures directory: %v", mkErr),
				})
				return
			}
			safeJID := strings.NewReplacer("@", "_", ":", "_").Replace(targetJID.String())
			suffix := "full"
			if preview {
				suffix = "preview"
			}
			localPath := filepath.Join(picDir, fmt.Sprintf("%s_%s_%s.jpg", safeJID, picInfo.ID, suffix))
			absPath, absErr := filepath.Abs(localPath)
			if absErr == nil {
				localPath = absPath
			}

			if _, statErr := os.Stat(localPath); statErr != nil {
				httpResp, httpErr := http.Get(picInfo.URL)
				if httpErr != nil {
					w.WriteHeader(http.StatusInternalServerError)
					json.NewEncoder(w).Encode(ProfilePictureResponse{
						Success: false,
						JID:     targetJID.String(),
						URL:     picInfo.URL,
						Message: fmt.Sprintf("Failed to download profile picture: %v", httpErr),
					})
					return
				}
				imgBytes, readErr := io.ReadAll(httpResp.Body)
				httpResp.Body.Close()
				if readErr != nil || httpResp.StatusCode != http.StatusOK {
					w.WriteHeader(http.StatusInternalServerError)
					json.NewEncoder(w).Encode(ProfilePictureResponse{
						Success: false,
						JID:     targetJID.String(),
						URL:     picInfo.URL,
						Message: fmt.Sprintf("Failed to read profile picture (HTTP %d): %v", httpResp.StatusCode, readErr),
					})
					return
				}
				if writeErr := os.WriteFile(localPath, imgBytes, 0644); writeErr != nil {
					w.WriteHeader(http.StatusInternalServerError)
					json.NewEncoder(w).Encode(ProfilePictureResponse{
						Success: false,
						JID:     targetJID.String(),
						URL:     picInfo.URL,
						Message: fmt.Sprintf("Failed to save profile picture: %v", writeErr),
					})
					return
				}
			}
			filePath = localPath
		}

		json.NewEncoder(w).Encode(ProfilePictureResponse{
			Success:  true,
			Message:  "Profile picture retrieved",
			JID:      targetJID.String(),
			ID:       picInfo.ID,
			Type:     picInfo.Type,
			URL:      picInfo.URL,
			FilePath: filePath,
		})
	})

	// Handler for querying stored polls and decrypted votes
	http.HandleFunc("/api/poll-results", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		chatJID := strings.TrimSpace(r.URL.Query().Get("chat_jid"))
		pollMessageID := strings.TrimSpace(r.URL.Query().Get("poll_message_id"))
		query := strings.TrimSpace(r.URL.Query().Get("query"))

		if r.Method == http.MethodPost && r.Body != nil {
			var body struct {
				ChatJID       string `json:"chat_jid"`
				PollMessageID string `json:"poll_message_id"`
				Query         string `json:"query"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err == nil {
				if chatJID == "" {
					chatJID = strings.TrimSpace(body.ChatJID)
				}
				if pollMessageID == "" {
					pollMessageID = strings.TrimSpace(body.PollMessageID)
				}
				if query == "" {
					query = strings.TrimSpace(body.Query)
				}
			}
		}

		w.Header().Set("Content-Type", "application/json")
		resp, err := buildPollResultsResponse(r.Context(), client, messageStore, chatJID, pollMessageID, query)
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
		}
		json.NewEncoder(w).Encode(resp)
	})

	// Start the server
	serverAddr := fmt.Sprintf(":%d", port)
	fmt.Printf("Starting REST API server on %s...\n", serverAddr)

	// Run server in a goroutine so it doesn't block
	go func() {
		if err := http.ListenAndServe(serverAddr, nil); err != nil {
			fmt.Printf("REST API server error: %v\n", err)
		}
	}()
}

func main() {
	// Set up logger
	logger := waLog.Stdout("Client", "INFO", true)
	logger.Infof("Starting WhatsApp client...")

	// Create database connection for storing session data
	dbLog := waLog.Stdout("Database", "INFO", true)

	// Create directory for database if it doesn't exist
	if err := os.MkdirAll("store", 0755); err != nil {
		logger.Errorf("Failed to create store directory: %v", err)
		return
	}

	container, err := sqlstore.New(context.Background(), "sqlite3", "file:store/whatsapp.db?_foreign_keys=on", dbLog)
	if err != nil {
		logger.Errorf("Failed to connect to database: %v", err)
		return
	}

	// Get device store - This contains session information
	deviceStore, err := container.GetFirstDevice(context.Background())
	if err != nil {
		if err == sql.ErrNoRows {
			// No device exists, create one
			deviceStore = container.NewDevice()
			logger.Infof("Created new device")
		} else {
			logger.Errorf("Failed to get device: %v", err)
			return
		}
	}

	// Create client instance
	client := whatsmeow.NewClient(deviceStore, logger)
	if client == nil {
		logger.Errorf("Failed to create WhatsApp client")
		return
	}

	// Initialize message store
	messageStore, err := NewMessageStore()
	if err != nil {
		logger.Errorf("Failed to initialize message store: %v", err)
		return
	}
	defer messageStore.Close()

	// Setup event handling for messages and history sync
	client.AddEventHandler(func(evt interface{}) {
		switch v := evt.(type) {
		case *events.Message:
			// Process regular messages
			handleMessage(client, messageStore, v, logger)

		case *events.HistorySync:
			// Process history sync events
			handleHistorySync(client, messageStore, v, logger)

		case *events.MarkChatAsRead:
			if v.Action != nil {
				if v.Action.GetRead() {
					_ = messageStore.SetUnreadCount(v.JID.String(), 0)
				} else {
					_ = messageStore.MarkUnreadIfZero(v.JID.String())
				}
			}

		case *events.Receipt:
			if v.Type == types.ReceiptTypeReadSelf {
				_ = messageStore.SetUnreadCount(v.Chat.String(), 0)
			}

		case *events.Connected:
			logger.Infof("Connected to WhatsApp")

		case *events.LoggedOut:
			logger.Warnf("Device logged out, please scan QR code to log in again")
		}
	})

	// Create channel to track connection success
	connected := make(chan bool, 1)

	// Connect to WhatsApp
	if client.Store.ID == nil {
		// No ID stored, this is a new client, need to pair with phone
		qrChan, _ := client.GetQRChannel(context.Background())
		err = client.Connect()
		if err != nil {
			logger.Errorf("Failed to connect: %v", err)
			return
		}

		// Print QR code for pairing with phone
		for evt := range qrChan {
			if evt.Event == "code" {
				fmt.Println("\nScan this QR code with your WhatsApp app:")
				qrterminal.GenerateHalfBlock(evt.Code, qrterminal.L, os.Stdout)
			} else if evt.Event == "success" {
				connected <- true
				break
			}
		}

		// Wait for connection
		select {
		case <-connected:
			fmt.Println("\nSuccessfully connected and authenticated!")
		case <-time.After(3 * time.Minute):
			logger.Errorf("Timeout waiting for QR code scan")
			return
		}
	} else {
		// Already logged in, just connect
		err = client.Connect()
		if err != nil {
			logger.Errorf("Failed to connect: %v", err)
			return
		}
		connected <- true
	}

	// Wait a moment for connection to stabilize
	time.Sleep(2 * time.Second)

	if !client.IsConnected() {
		logger.Errorf("Failed to establish stable connection")
		return
	}

	fmt.Println("\n✓ Connected to WhatsApp! Type 'help' for commands.")

	// Backfill group member tags in background for groups with no stored tags yet
	go backfillUntaggedGroups(client, messageStore, logger)

	// Start REST API server
	startRESTServer(client, messageStore, 8080)

	// Create a channel to keep the main goroutine alive
	exitChan := make(chan os.Signal, 1)
	signal.Notify(exitChan, syscall.SIGINT, syscall.SIGTERM)

	fmt.Println("REST server is running. Press Ctrl+C to disconnect and exit.")

	// Wait for termination signal
	<-exitChan

	fmt.Println("Disconnecting...")
	// Disconnect client
	client.Disconnect()
}

// GetChatName determines the appropriate name for a chat based on JID and other info
func GetChatName(client *whatsmeow.Client, messageStore *MessageStore, jid types.JID, chatJID string, conversation interface{}, sender string, logger waLog.Logger) string {
	// First, check if chat already exists in database with a name
	var existingName string
	err := messageStore.db.QueryRow("SELECT name FROM chats WHERE jid = ?", chatJID).Scan(&existingName)
	if err == nil && existingName != "" {
		// Chat exists with a name, use that
		logger.Infof("Using existing chat name for %s: %s", chatJID, existingName)
		return existingName
	}

	// Need to determine chat name
	var name string

	if jid.Server == "g.us" {
		// This is a group chat
		logger.Infof("Getting name for group: %s", chatJID)

		// Use conversation data if provided (from history sync)
		if conversation != nil {
			// Extract name from conversation if available
			// This uses type assertions to handle different possible types
			var displayName, convName *string
			// Try to extract the fields we care about regardless of the exact type
			v := reflect.ValueOf(conversation)
			if v.Kind() == reflect.Ptr && !v.IsNil() {
				v = v.Elem()

				// Try to find DisplayName field
				if displayNameField := v.FieldByName("DisplayName"); displayNameField.IsValid() && displayNameField.Kind() == reflect.Ptr && !displayNameField.IsNil() {
					dn := displayNameField.Elem().String()
					displayName = &dn
				}

				// Try to find Name field
				if nameField := v.FieldByName("Name"); nameField.IsValid() && nameField.Kind() == reflect.Ptr && !nameField.IsNil() {
					n := nameField.Elem().String()
					convName = &n
				}
			}

			// Use the name we found
			if displayName != nil && *displayName != "" {
				name = *displayName
			} else if convName != nil && *convName != "" {
				name = *convName
			}
		}

		// If we didn't get a name, try group info
		if name == "" {
			groupInfo, err := client.GetGroupInfo(context.Background(), jid)
			if err == nil && groupInfo.Name != "" {
				name = groupInfo.Name
			} else {
				// Fallback name for groups
				name = fmt.Sprintf("Group %s", jid.User)
			}
		}

		logger.Infof("Using group name: %s", name)
	} else {
		// This is an individual contact
		logger.Infof("Getting name for contact: %s", chatJID)

		// Resolve @lid to phone-number JID when available
		lookupJIDs := []types.JID{jid}
		var resolvedPN string
		if jid.Server == types.HiddenUserServer && client.Store != nil && client.Store.LIDs != nil {
			if pnJID, err := client.Store.LIDs.GetPNForLID(context.Background(), jid); err == nil && !pnJID.IsEmpty() {
				resolvedPN = pnJID.User
				lookupJIDs = append([]types.JID{pnJID}, lookupJIDs...)
			}
		}

		// Try saved contact name -> push name -> business name
		for _, candidateJID := range lookupJIDs {
			contact, err := client.Store.Contacts.GetContact(context.Background(), candidateJID)
			if err != nil {
				continue
			}
			if contact.FullName != "" {
				name = contact.FullName
				break
			}
			if contact.FirstName != "" {
				name = contact.FirstName
				break
			}
			if contact.PushName != "" {
				name = contact.PushName
				break
			}
			if contact.BusinessName != "" {
				name = contact.BusinessName
				break
			}
		}

		if name == "" {
			if resolvedPN != "" {
				name = resolvedPN
			} else if sender != "" {
				// Fallback to sender
				name = sender
			} else {
				// Last fallback to JID
				name = jid.User
			}
		}

		logger.Infof("Using contact name: %s", name)
	}

	return name
}

// parseGroupHistoryBundle decodes a downloaded MessageHistoryBundle payload into a HistorySync proto.
func parseGroupHistoryBundle(data []byte, fallbackChatJID string) (*waHistorySync.HistorySync, error) {
	rawData := data
	if reader, err := zlib.NewReader(bytes.NewReader(data)); err == nil {
		decompressed, readErr := io.ReadAll(reader)
		_ = reader.Close()
		if readErr != nil {
			return nil, fmt.Errorf("failed to decompress group history bundle: %w", readErr)
		}
		rawData = decompressed
	}

	var hs waHistorySync.HistorySync
	if err := proto.Unmarshal(rawData, &hs); err == nil && len(hs.GetConversations()) > 0 {
		for _, conv := range hs.GetConversations() {
			if conv != nil && (conv.ID == nil || *conv.ID == "") && fallbackChatJID != "" {
				id := fallbackChatJID
				conv.ID = &id
			}
		}
		return &hs, nil
	}

	var conv waHistorySync.Conversation
	if err := proto.Unmarshal(rawData, &conv); err == nil && len(conv.GetMessages()) > 0 {
		if (conv.ID == nil || *conv.ID == "") && fallbackChatJID != "" {
			id := fallbackChatJID
			conv.ID = &id
		}
		return &waHistorySync.HistorySync{
			Conversations: []*waHistorySync.Conversation{&conv},
		}, nil
	}

	return nil, fmt.Errorf("group history bundle contained no conversations or messages")
}

// ingestGroupHistoryBundle downloads, parses, and stores a shared group history bundle.
func ingestGroupHistoryBundle(client *whatsmeow.Client, messageStore *MessageStore, chatJID string, bundle *waE2E.MessageHistoryBundle, logger waLog.Logger) {
	if client == nil || messageStore == nil || bundle == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	data, err := client.Download(ctx, bundle)
	if err != nil {
		logger.Warnf("Failed to download group history bundle for %s: %v", chatJID, err)
		return
	}

	hs, err := parseGroupHistoryBundle(data, chatJID)
	if err != nil {
		logger.Warnf("Failed to parse group history bundle for %s: %v", chatJID, err)
		return
	}

	logger.Infof("Ingesting group history bundle for %s (%d conversations)", chatJID, len(hs.GetConversations()))
	handleHistorySync(client, messageStore, &events.HistorySync{Data: hs}, logger)
}

// Handle history sync events
func handleHistorySync(client *whatsmeow.Client, messageStore *MessageStore, historySync *events.HistorySync, logger waLog.Logger) {
	fmt.Printf("Received history sync event with %d conversations\n", len(historySync.Data.Conversations))

	syncedCount := 0
	for _, conversation := range historySync.Data.Conversations {
		// Parse JID from the conversation
		if conversation.ID == nil {
			continue
		}

		chatJID := *conversation.ID

		// Try to parse the JID
		jid, err := types.ParseJID(chatJID)
		if err != nil {
			logger.Warnf("Failed to parse JID %s: %v", chatJID, err)
			continue
		}

		// Get appropriate chat name by passing the history sync conversation directly
		name := GetChatName(client, messageStore, jid, chatJID, conversation, "", logger)

		// Store any group member tags synced in conversation participant list
		if jid.Server == types.GroupServer {
			for _, gp := range conversation.GetParticipant() {
				if gp == nil || gp.GetMemberLabel() == nil {
					continue
				}
				label := gp.GetMemberLabel()
				_ = messageStore.UpsertGroupMemberTag(chatJID, gp.GetUserJID(), label.GetLabel(), label.GetLabelTimestamp())
			}
		}

		// Process messages
		messages := conversation.Messages
		if len(messages) > 0 {
			// Update chat with latest message timestamp
			latestMsg := messages[0]
			if latestMsg == nil || latestMsg.Message == nil {
				continue
			}

			// Get timestamp from message info
			timestamp := time.Time{}
			if ts := latestMsg.Message.GetMessageTimestamp(); ts != 0 {
				timestamp = time.Unix(int64(ts), 0)
			} else {
				continue
			}

			messageStore.StoreChat(chatJID, name, timestamp)
			if conversation.UnreadCount != nil {
				_ = messageStore.SetUnreadCount(chatJID, int(conversation.GetUnreadCount()))
			}

			// Store messages
			for _, msg := range messages {
				if msg == nil || msg.Message == nil {
					continue
				}

				// Determine sender and timestamp early so member labels and poll metadata can be extracted even without text/media
				var sender string
				var senderJID types.JID
				isFromMe := false
				if msg.Message.Key != nil {
					if msg.Message.Key.FromMe != nil {
						isFromMe = *msg.Message.Key.FromMe
					}
					if !isFromMe && msg.Message.Key.Participant != nil && *msg.Message.Key.Participant != "" {
						sender = *msg.Message.Key.Participant
						senderJID, _ = types.ParseJID(sender)
					} else if !isFromMe && msg.Message.GetParticipant() != "" {
						sender = msg.Message.GetParticipant()
						senderJID, _ = types.ParseJID(sender)
					} else if isFromMe && client != nil && client.Store != nil && client.Store.ID != nil {
						sender = client.Store.ID.User
						senderJID = client.Store.ID.ToNonAD()
					} else {
						sender = jid.User
						senderJID = jid.ToNonAD()
					}
				} else {
					sender = jid.User
					senderJID = jid.ToNonAD()
				}

				msgID := ""
				if msg.Message.Key != nil && msg.Message.Key.ID != nil {
					msgID = *msg.Message.Key.ID
				}

				timestamp := time.Time{}
				if ts := msg.Message.GetMessageTimestamp(); ts != 0 {
					timestamp = time.Unix(int64(ts), 0)
				}

				if jid.Server == types.GroupServer && msg.Message.Message != nil && sender != "" {
					if label := extractMemberLabel(msg.Message.Message); label != nil && label.GetLabel() != "" {
						labelTS := label.GetLabelTimestamp()
						if labelTS == 0 && !timestamp.IsZero() {
							labelTS = timestamp.Unix()
						}
						_ = messageStore.UpsertGroupMemberTag(chatJID, sender, label.GetLabel(), labelTS)
					}
				}

				// Capture poll creation metadata and any decrypted PollUpdates attached in history sync
				if msg.Message.Message != nil && extractPollCreation(msg.Message.Message) != nil {
					pollRec := storePollFromMessage(
						context.Background(),
						client,
						messageStore,
						msgID,
						chatJID,
						senderJID,
						msg.Message.Message,
						msg.Message.GetMessageSecret(),
						timestamp,
						logger,
					)
					if len(msg.Message.GetPollUpdates()) > 0 {
						storeHistoryPollUpdates(context.Background(), client, messageStore, pollRec, chatJID, msg.Message.GetPollUpdates(), timestamp, logger)
					}
				} else if len(msg.Message.GetPollUpdates()) > 0 && msgID != "" {
					if pollRec, err := messageStore.GetPoll(msgID); err == nil {
						storeHistoryPollUpdates(context.Background(), client, messageStore, pollRec, chatJID, msg.Message.GetPollUpdates(), timestamp, logger)
					}
				}

				// Capture standalone encrypted PollUpdateMessage in history sync (before empty content/media skip)
				if msg.Message.Message != nil {
					if pollUpdate := unwrapMessage(msg.Message.Message).GetPollUpdateMessage(); pollUpdate != nil {
						evt := &events.Message{
							Info: types.MessageInfo{
								MessageSource: types.MessageSource{
									Chat:     jid,
									Sender:   senderJID,
									IsFromMe: isFromMe,
									IsGroup:  jid.Server == types.GroupServer,
								},
								ID:        msgID,
								Timestamp: timestamp,
							},
							Message: msg.Message.Message,
						}
						handlePollUpdateEvent(context.Background(), client, messageStore, evt, pollUpdate, logger)
					}
				}

				// Extract text content
				var content string
				if msg.Message.Message != nil {
					content = extractTextContent(msg.Message.Message)
				}

				// Extract media info
				var mediaType, filename, url string
				var mediaKey, fileSHA256, fileEncSHA256 []byte
				var fileLength uint64

				if msg.Message.Message != nil {
					mediaType, filename, url, mediaKey, fileSHA256, fileEncSHA256, fileLength = extractMediaInfo(msg.Message.Message)
				}

				// Skip messages with no content and no media
				if content == "" && mediaType == "" {
					continue
				}

				if timestamp.IsZero() {
					continue
				}

				err = messageStore.StoreMessage(
					msgID,
					chatJID,
					sender,
					content,
					timestamp,
					isFromMe,
					mediaType,
					filename,
					url,
					mediaKey,
					fileSHA256,
					fileEncSHA256,
					fileLength,
				)
				if err != nil {
					logger.Warnf("Failed to store history message: %v", err)
				} else {
					syncedCount++
					// Log successful message storage
					if mediaType != "" {
						logger.Infof("Stored message: [%s] %s -> %s: [%s: %s] %s",
							timestamp.Format("2006-01-02 15:04:05"), sender, chatJID, mediaType, filename, content)
					} else {
						logger.Infof("Stored message: [%s] %s -> %s: %s",
							timestamp.Format("2006-01-02 15:04:05"), sender, chatJID, content)
					}
				}
			}
		}
	}

	fmt.Printf("History sync complete. Stored %d messages.\n", syncedCount)
}

// Request history sync from the server
func requestHistorySync(client *whatsmeow.Client) {
	if client == nil {
		fmt.Println("Client is not initialized. Cannot request history sync.")
		return
	}

	if !client.IsConnected() {
		fmt.Println("Client is not connected. Please ensure you are connected to WhatsApp first.")
		return
	}

	if client.Store.ID == nil {
		fmt.Println("Client is not logged in. Please scan the QR code first.")
		return
	}

	// Build and send a history sync request
	historyMsg := client.BuildHistorySyncRequest(nil, 100)
	if historyMsg == nil {
		fmt.Println("Failed to build history sync request.")
		return
	}

	_, err := client.SendMessage(context.Background(), types.JID{
		Server: "s.whatsapp.net",
		User:   "status",
	}, historyMsg)

	if err != nil {
		fmt.Printf("Failed to request history sync: %v\n", err)
	} else {
		fmt.Println("History sync requested. Waiting for server response...")
	}
}

// analyzeOggOpus tries to extract duration and generate a simple waveform from an Ogg Opus file
func analyzeOggOpus(data []byte) (duration uint32, waveform []byte, err error) {
	// Try to detect if this is a valid Ogg file by checking for the "OggS" signature
	// at the beginning of the file
	if len(data) < 4 || string(data[0:4]) != "OggS" {
		return 0, nil, fmt.Errorf("not a valid Ogg file (missing OggS signature)")
	}

	// Parse Ogg pages to find the last page with a valid granule position
	var lastGranule uint64
	var sampleRate uint32 = 48000 // Default Opus sample rate
	var preSkip uint16 = 0
	var foundOpusHead bool

	// Scan through the file looking for Ogg pages
	for i := 0; i < len(data); {
		// Check if we have enough data to read Ogg page header
		if i+27 >= len(data) {
			break
		}

		// Verify Ogg page signature
		if string(data[i:i+4]) != "OggS" {
			// Skip until next potential page
			i++
			continue
		}

		// Extract header fields
		granulePos := binary.LittleEndian.Uint64(data[i+6 : i+14])
		pageSeqNum := binary.LittleEndian.Uint32(data[i+18 : i+22])
		numSegments := int(data[i+26])

		// Extract segment table
		if i+27+numSegments >= len(data) {
			break
		}
		segmentTable := data[i+27 : i+27+numSegments]

		// Calculate page size
		pageSize := 27 + numSegments
		for _, segLen := range segmentTable {
			pageSize += int(segLen)
		}

		// Check if we're looking at an OpusHead packet (should be in first few pages)
		if !foundOpusHead && pageSeqNum <= 1 {
			// Look for "OpusHead" marker in this page
			pageData := data[i : i+pageSize]
			headPos := bytes.Index(pageData, []byte("OpusHead"))
			if headPos >= 0 && headPos+12 < len(pageData) {
				// Found OpusHead, extract sample rate and pre-skip
				// OpusHead format: Magic(8) + Version(1) + Channels(1) + PreSkip(2) + SampleRate(4) + ...
				headPos += 8 // Skip "OpusHead" marker
				// PreSkip is 2 bytes at offset 10
				if headPos+12 <= len(pageData) {
					preSkip = binary.LittleEndian.Uint16(pageData[headPos+10 : headPos+12])
					sampleRate = binary.LittleEndian.Uint32(pageData[headPos+12 : headPos+16])
					foundOpusHead = true
					fmt.Printf("Found OpusHead: sampleRate=%d, preSkip=%d\n", sampleRate, preSkip)
				}
			}
		}

		// Keep track of last valid granule position
		if granulePos != 0 {
			lastGranule = granulePos
		}

		// Move to next page
		i += pageSize
	}

	if !foundOpusHead {
		fmt.Println("Warning: OpusHead not found, using default values")
	}

	// Calculate duration based on granule position
	if lastGranule > 0 {
		// Formula for duration: (lastGranule - preSkip) / sampleRate
		durationSeconds := float64(lastGranule-uint64(preSkip)) / float64(sampleRate)
		duration = uint32(math.Ceil(durationSeconds))
		fmt.Printf("Calculated Opus duration from granule: %f seconds (lastGranule=%d)\n",
			durationSeconds, lastGranule)
	} else {
		// Fallback to rough estimation if granule position not found
		fmt.Println("Warning: No valid granule position found, using estimation")
		durationEstimate := float64(len(data)) / 2000.0 // Very rough approximation
		duration = uint32(durationEstimate)
	}

	// Make sure we have a reasonable duration (at least 1 second, at most 300 seconds)
	if duration < 1 {
		duration = 1
	} else if duration > 300 {
		duration = 300
	}

	// Generate waveform
	waveform = placeholderWaveform(duration)

	fmt.Printf("Ogg Opus analysis: size=%d bytes, calculated duration=%d sec, waveform=%d bytes\n",
		len(data), duration, len(waveform))

	return duration, waveform, nil
}

// min returns the smaller of x or y
func min(x, y int) int {
	if x < y {
		return x
	}
	return y
}

// placeholderWaveform generates a synthetic waveform for WhatsApp voice messages
// that appears natural with some variability based on the duration
func placeholderWaveform(duration uint32) []byte {
	// WhatsApp expects a 64-byte waveform for voice messages
	const waveformLength = 64
	waveform := make([]byte, waveformLength)

	// Seed the random number generator for consistent results with the same duration
	rand.Seed(int64(duration))

	// Create a more natural looking waveform with some patterns and variability
	// rather than completely random values

	// Base amplitude and frequency - longer messages get faster frequency
	baseAmplitude := 35.0
	frequencyFactor := float64(min(int(duration), 120)) / 30.0

	for i := range waveform {
		// Position in the waveform (normalized 0-1)
		pos := float64(i) / float64(waveformLength)

		// Create a wave pattern with some randomness
		// Use multiple sine waves of different frequencies for more natural look
		val := baseAmplitude * math.Sin(pos*math.Pi*frequencyFactor*8)
		val += (baseAmplitude / 2) * math.Sin(pos*math.Pi*frequencyFactor*16)

		// Add some randomness to make it look more natural
		val += (rand.Float64() - 0.5) * 15

		// Add some fade-in and fade-out effects
		fadeInOut := math.Sin(pos * math.Pi)
		val = val * (0.7 + 0.3*fadeInOut)

		// Center around 50 (typical voice baseline)
		val = val + 50

		// Ensure values stay within WhatsApp's expected range (0-100)
		if val < 0 {
			val = 0
		} else if val > 100 {
			val = 100
		}

		waveform[i] = byte(val)
	}

	return waveform
}
