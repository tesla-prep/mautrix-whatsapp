package connector

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/util/dbutil"
	_ "go.mau.fi/util/dbutil/litestream"
	"go.mau.fi/util/jsontime"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/wadb"
	"go.mau.fi/mautrix-whatsapp/pkg/waid"
)

func newJournalTestConnector(t *testing.T) (*WhatsAppConnector, *dbutil.Database) {
	t.Helper()
	ctx := context.Background()
	raw, err := dbutil.NewWithDialect("file:"+filepath.Join(t.TempDir(), "bridge.db")+"?_txlock=immediate", "sqlite3-fk-wal")
	if err != nil {
		t.Fatal(err)
	}
	raw.Owner = "mautrix-whatsapp"
	log := zerolog.New(zerolog.NewTestWriter(t))
	wa := &WhatsAppConnector{BridgeVersion: "test"}
	bridgeDB := database.New("wa", wa.GetDBMetaTypes(), raw)
	if err = bridgeDB.Upgrade(ctx); err != nil {
		t.Fatal(err)
	}
	wa.Bridge = &bridgev2.Bridge{ID: "wa", Log: log, DB: bridgeDB}
	wa.DB = wadb.New("wa", raw, log)
	if err = wa.DB.Upgrade(ctx); err != nil {
		t.Fatal(err)
	}
	if err = wa.DB.Cirqle.Upgrade(ctx); err != nil {
		t.Fatal(err)
	}
	return wa, raw
}

func TestConnectionJournalMigration(t *testing.T) {
	wa, raw := newJournalTestConnector(t)
	ctx := context.Background()
	if err := wa.DB.Cirqle.Upgrade(ctx); err != nil {
		t.Fatalf("second upgrade: %v", err)
	}
	var upstream, cirqle int
	if err := raw.QueryRow(ctx, "SELECT version FROM whatsapp_version").Scan(&upstream); err != nil {
		t.Fatal(err)
	}
	if err := raw.QueryRow(ctx, "SELECT version FROM cirqle_whatsapp_version").Scan(&cirqle); err != nil {
		t.Fatal(err)
	}
	if upstream != len(wa.DB.UpgradeTable) || cirqle != 1 {
		t.Errorf("whatsapp_version=%d (want upstream's %d), cirqle_whatsapp_version=%d (want 1)", upstream, len(wa.DB.UpgradeTable), cirqle)
	}
	if _, err := raw.Exec(ctx, "SELECT event_type, details FROM whatsapp_connection_event"); err != nil {
		t.Fatalf("journal table: %v", err)
	}
}

func TestConnectionJournalWritesNoIdentifiers(t *testing.T) {
	wa, raw := newJournalTestConnector(t)
	ctx := context.Background()
	const phone, msgID, chatID, text = "84901234567", "3EB0SECRETMESSAGEID", "120363000000000001", "qa-secret-text"
	wa.journal.start(wa)
	cli := &WhatsAppClient{Main: wa}
	loginID := waid.MakeUserLoginID(types.NewJID(phone, types.DefaultUserServer))
	cli.diagnostics.init(loginID, &waid.UserLoginMetadata{WADeviceID: 7, LoggedInAt: jsontime.U(time.Now().Add(-time.Hour))})

	cli.observeConnectionEvent(&events.Connected{})
	msg := &bridgev2.MatrixMessage{MatrixEventBase: bridgev2.MatrixEventBase[*event.MessageEventContent]{
		Content: &event.MessageEventContent{MsgType: event.MsgText, Body: text},
		Portal:  &bridgev2.Portal{Portal: &database.Portal{PortalKey: networkid.PortalKey{ID: chatID}}},
	}}
	send := cli.diagnostics.startSend(msg, types.NewJID(chatID, types.GroupServer), msgID)
	cli.diagnostics.finishSend(send, time.Now(), nil)
	cli.observeConnectionEvent(&events.LoggedOut{Reason: events.ConnectFailureLoggedOut})
	cli.observeConnectionEvent(&events.TemporaryBan{Code: 101, Expire: time.Hour})
	cli.observeConnectionEvent(&events.Disconnected{})
	wa.journal.stop()

	rows, err := raw.Query(ctx, "SELECT account_ref, session_ref, event_type, details FROM whatsapp_connection_event ORDER BY rowid")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var kinds []string
	for rows.Next() {
		var account, session, kind, details string
		if err = rows.Scan(&account, &session, &kind, &details); err != nil {
			t.Fatal(err)
		}
		kinds = append(kinds, kind)
		for _, forbidden := range []string{phone, msgID, chatID, text, string(loginID), `"account_ref"`, `"session_ref"`, `"occurred_ms"`, `"event"`} {
			if strings.Contains(account+session+details, forbidden) {
				t.Errorf("%s row contains %q: %s", kind, forbidden, details)
			}
		}
		if kind == "device_removed" && !strings.Contains(details, `"prior_history":false`) {
			t.Errorf("device_removed row lacks the last send's history check: %s", details)
		}
	}
	if want := "connected,device_removed,temporary_ban,disconnected"; strings.Join(kinds, ",") != want {
		t.Errorf("events = %v, want %s", kinds, want)
	}
}
