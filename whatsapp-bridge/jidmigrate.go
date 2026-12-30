package main

import (
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"go.mau.fi/whatsmeow/types"
)

// bareJID drops the device suffix from a JID string ("44…:7@s.whatsapp.net"),
// so a caller still holding a device-suffixed JID finds the contact's one
// chat. Anything else is returned unchanged.
func bareJID(s string) string {
	if !strings.Contains(s, ":") || !strings.Contains(s, "@") {
		return s
	}
	jid, err := types.ParseJID(s)
	if err != nil || jid.User == "" {
		return s
	}
	return jid.ToNonAD().String()
}

// mergeDeviceChats folds chats stored under a device-suffixed JID, as older
// versions did, into the contact's bare-JID chat. The event log is history and
// keeps the JIDs it was written with.
func mergeDeviceChats(db *sql.DB) error {
	rows, err := db.Query(`
		SELECT jid FROM chats WHERE jid LIKE '%:%@%'
		UNION SELECT chat_jid FROM chat_disappearing WHERE chat_jid LIKE '%:%@%'
		UNION SELECT chat_jid FROM webhook_subscriptions WHERE chat_jid LIKE '%:%@%'
		UNION SELECT reply_to_chat_jid FROM messages WHERE reply_to_chat_jid LIKE '%:%@%'`)
	if err != nil {
		return fmt.Errorf("failed to look for device-suffixed chats: %v", err)
	}
	defer rows.Close()
	var suffixed []string
	for rows.Next() {
		var jid string
		if err := rows.Scan(&jid); err != nil {
			return err
		}
		if bareJID(jid) != jid {
			suffixed = append(suffixed, jid)
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	rows.Close()
	if len(suffixed) == 0 {
		return nil
	}

	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, old := range suffixed {
		if err := mergeDeviceChat(tx, old, bareJID(old)); err != nil {
			return fmt.Errorf("failed to merge chat %s: %v", old, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	fmt.Printf("Merged %d device-suffixed chat(s) into their contacts' chats\n", len(suffixed))
	return nil
}

func mergeDeviceChat(tx *sql.Tx, old, bare string) error {
	// Reading a chat reads it on every device, so the later read marker wins.
	later := func(col string) string {
		return fmt.Sprintf(`%[1]s = CASE
			WHEN chats.%[1]s IS NULL OR julianday(excluded.%[1]s) > julianday(chats.%[1]s)
			THEN excluded.%[1]s ELSE chats.%[1]s END`, col)
	}
	statements := []string{
		`INSERT INTO chats (jid, name, last_message_time, last_read_timestamp)
		 SELECT @bare, name, last_message_time, last_read_timestamp FROM chats WHERE jid = @old
		 ON CONFLICT(jid) DO UPDATE SET ` + later("last_message_time") + `, ` + later("last_read_timestamp") + `,
		 name = COALESCE(NULLIF(chats.name, ''), excluded.name)`,

		`UPDATE OR IGNORE messages SET chat_jid = @bare WHERE chat_jid = @old`,
		`DELETE FROM messages WHERE chat_jid = @old`,
		`UPDATE messages SET reply_to_chat_jid = CASE WHEN chat_jid = @bare THEN '' ELSE @bare END WHERE reply_to_chat_jid = @old`,

		`UPDATE OR IGNORE poll_votes SET chat_jid = @bare WHERE chat_jid = @old`,
		`DELETE FROM poll_votes WHERE chat_jid = @old`,

		`UPDATE OR IGNORE api_sent_messages SET chat_jid = @bare WHERE chat_jid = @old`,
		`DELETE FROM api_sent_messages WHERE chat_jid = @old`,

		`DELETE FROM chat_disappearing WHERE chat_jid = @bare AND observed_at < (SELECT observed_at FROM chat_disappearing WHERE chat_jid = @old)`,
		`UPDATE OR IGNORE chat_disappearing SET chat_jid = @bare WHERE chat_jid = @old`,
		`DELETE FROM chat_disappearing WHERE chat_jid = @old`,

		// Two live subscriptions to one URL would wake two agents per message.
		`DELETE FROM webhook_subscriptions WHERE chat_jid = @old AND EXISTS (
			SELECT 1 FROM webhook_subscriptions b WHERE b.chat_jid = @bare AND b.url = webhook_subscriptions.url AND b.enabled = 1)`,
		`UPDATE webhook_subscriptions SET chat_jid = @bare WHERE chat_jid = @old`,

		`DELETE FROM chats WHERE jid = @old`,
	}
	for _, stmt := range statements {
		if _, err := tx.Exec(stmt, sql.Named("bare", bare), sql.Named("old", old)); err != nil {
			return err
		}
	}
	return nil
}

var deviceMediaDir = regexp.MustCompile(`^(\d+)_\d+@(s\.whatsapp\.net|lid)$`)

// mergeDeviceMediaDirs moves media already downloaded for device-suffixed
// chats (whose directory has "_" for ":") to where downloadMedia now looks:
// WhatsApp's own copy may have expired. A name already taken is left behind.
func mergeDeviceMediaDirs(storeDir string) error {
	entries, err := os.ReadDir(storeDir)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		m := deviceMediaDir.FindStringSubmatch(entry.Name())
		if m == nil || !entry.IsDir() {
			continue
		}
		from := filepath.Join(storeDir, entry.Name())
		to := filepath.Join(storeDir, m[1]+"@"+m[2])
		if err := os.MkdirAll(to, 0o755); err != nil {
			return err
		}
		files, err := os.ReadDir(from)
		if err != nil {
			return err
		}
		for _, file := range files {
			target := filepath.Join(to, file.Name())
			if _, err := os.Lstat(target); err == nil {
				fmt.Printf("Leaving %s in place: %s already exists\n", filepath.Join(from, file.Name()), target)
				continue
			}
			if err := os.Rename(filepath.Join(from, file.Name()), target); err != nil {
				return err
			}
		}
		os.Remove(from) // fails, harmlessly, if anything was left behind
	}
	return nil
}
