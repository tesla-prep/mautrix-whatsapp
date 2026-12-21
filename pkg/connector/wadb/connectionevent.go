package wadb

import (
	"context"

	"maunium.net/go/mautrix/bridgev2/networkid"
)

func (db *Database) InsertConnectionEvent(ctx context.Context, bridgeID networkid.BridgeID, account, session string, at int64, kind, details string) error {
	_, err := db.Exec(ctx, `
		INSERT INTO whatsapp_connection_event (bridge_id, account_ref, session_ref, occurred_ms, event_type, details)
		VALUES ($1, $2, $3, $4, $5, $6)
	`, bridgeID, account, session, at, kind, details)
	return err
}
