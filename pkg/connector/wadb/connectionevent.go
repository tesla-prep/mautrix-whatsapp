package wadb

import (
	"context"
	"database/sql"
	"errors"

	"maunium.net/go/mautrix/bridgev2/networkid"
)

// LatestConnectionEvent returns only the newest row for the account. Never
// search past a later connection or another session for an old logout.
func (db *Database) LatestConnectionEvent(ctx context.Context, bridgeID networkid.BridgeID, account string) (session, kind, details string, err error) {
	err = db.QueryRow(ctx, `
		SELECT session_ref, event_type, details FROM whatsapp_connection_event
		WHERE bridge_id = $1 AND account_ref = $2
		ORDER BY occurred_ms DESC, rowid DESC LIMIT 1
	`, bridgeID, account).Scan(&session, &kind, &details)
	if errors.Is(err, sql.ErrNoRows) {
		err = nil
	}
	return
}

func (db *Database) InsertConnectionEvent(ctx context.Context, bridgeID networkid.BridgeID, account, session string, at int64, kind, details string) error {
	_, err := db.Exec(ctx, `
		INSERT INTO whatsapp_connection_event (bridge_id, account_ref, session_ref, occurred_ms, event_type, details)
		VALUES ($1, $2, $3, $4, $5, $6)
	`, bridgeID, account, session, at, kind, details)
	return err
}
