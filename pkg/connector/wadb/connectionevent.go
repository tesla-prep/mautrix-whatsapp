package wadb

import (
	"context"
	"time"

	"maunium.net/go/mautrix/bridgev2/networkid"
)

// Query only the presence of older rows, never their payload or metadata.
func (db *Database) HasEarlierMessage(ctx context.Context, bridgeID networkid.BridgeID, portal networkid.PortalKey, before time.Time) (bool, error) {
	var found bool
	err := db.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM message
			WHERE bridge_id=$1 AND room_id=$2 AND room_receiver=$3 AND timestamp<$4
		)
	`, bridgeID, portal.ID, portal.Receiver, before.UnixNano()).Scan(&found)
	return found, err
}

func (db *Database) InsertConnectionEvent(ctx context.Context, bridgeID networkid.BridgeID, account, session string, at int64, kind, details string) error {
	_, err := db.Exec(ctx, `
		INSERT INTO whatsapp_connection_event (bridge_id, account_ref, session_ref, occurred_ms, event_type, details)
		VALUES ($1, $2, $3, $4, $5, $6)
	`, bridgeID, account, session, at, kind, details)
	return err
}
