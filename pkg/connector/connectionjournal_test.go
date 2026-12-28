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
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/status"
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

func TestRecoverLogoutReason(t *testing.T) {
	wa, _ := newJournalTestConnector(t)
	ctx := context.Background()
	meta := waid.UserLoginMetadata{WADeviceID: 7, LoggedInAt: jsontime.UnixNow()}
	cli := &WhatsAppClient{Main: wa}
	cli.diagnostics.init("15550000001", &meta)
	d := &cli.diagnostics
	check := func(want status.BridgeStateErrorCode, onConnect bool) {
		t.Helper()
		copyMeta := meta
		cli.recoverLogoutReason(ctx, &copyMeta)
		if copyMeta.LogoutError != string(want) || (want == "") != (copyMeta.LogoutOnConnect == nil) ||
			(copyMeta.LogoutOnConnect != nil && *copyMeta.LogoutOnConnect != onConnect) {
			t.Fatalf("unexpected recovered logout: %s, %v", copyMeta.LogoutError, copyMeta.LogoutOnConnect)
		}
	}
	add := func(session, kind, details string) {
		t.Helper()
		if err := wa.DB.InsertConnectionEvent(ctx, wa.Bridge.ID, d.account, session, 123, kind, details); err != nil {
			t.Fatal(err)
		}
	}
	check("", false)
	add(d.session, "device_removed", `{"code":401,"on_connect":false}`)
	check(WALoggedOut, false)
	add(d.session, "connected", "{}")
	check("", false)
	add("another-session", "logged_out", `{"code":401,"on_connect":true}`)
	check("", false)
	add(d.session, "logged_out", `{"code":401,"on_connect":false}`)
	check("", false)
	add(d.session, "logged_out", `{"code":401}`)
	check("", false)
	add(d.session, "logged_out", `{"code":401,"on_connect":true}`)
	check(WALoginRejected, true)
	meta.LogoutError, meta.LogoutOnConnect = string(WALoggedOut), new(false)
	check(WALoggedOut, false)
}

func TestConnectionState(t *testing.T) {
	if logoutError(events.ConnectFailureLoggedOut, true) != WALoginRejected ||
		logoutError(events.ConnectFailureLoggedOut, false) != WALoggedOut ||
		logoutError(events.ConnectFailureMainDeviceGone, true) != WAMainDeviceGone {
		t.Fatal("incorrect logout classification")
	}
	meta := &waid.UserLoginMetadata{LogoutOnConnect: new(false), ReachoutTimelockUntil: time.Now().Add(time.Hour), ReachoutEnforcement: "RESTRICT_ALL_COMPANIONS"}
	cli := &WhatsAppClient{UserLogin: &bridgev2.UserLogin{UserLogin: &database.UserLogin{Metadata: meta}}}
	state := cli.FillBridgeState(status.BridgeState{StateEvent: status.StateBadCredentials})
	if state.Info["on_connect"] != false || state.Info["enforcement_type"] != meta.ReachoutEnforcement {
		t.Fatal("missing connection details")
	}
	meta.ReachoutTimelockUntil = time.Now().Add(-time.Minute)
	state = cli.FillBridgeState(state)
	if state.Info["reachout_timelock_until"] != nil || state.Info["enforcement_type"] != nil {
		t.Fatal("expired restriction exposed")
	}
}

func TestConnectionRoutes(t *testing.T) {
	const owner = "@owner:test"
	wa := &WhatsAppConnector{Config: Config{
		Proxy:        "https://default.invalid",
		LoginProxies: map[string]string{"123": "socks5://number.invalid:1080", owner: "http://owner.invalid"},
	}}
	for _, tc := range []struct{ login, mxid, want string }{
		{"+123", owner, "socks5://number.invalid:1080"},
		{"", owner, "http://owner.invalid"},
		{"456", "", wa.Config.Proxy},
	} {
		got, err := wa.getProxy(t.Context(), "login", tc.login, tc.mxid)
		if err != nil || got != tc.want {
			t.Fatal("wrong connection route")
		}
	}
	if _, err := parseProxy("bad://private.invalid"); err == nil || strings.Contains(err.Error(), "private") {
		t.Fatal("expected a redacted proxy error")
	}
}

func TestTunnelRoutes(t *testing.T) {
	const owner = "@owner:test"
	cfg := Config{
		ProxyTunnel: true, TunnelDNS: "1.1.1.1", BridgeProxy: "login:123",
		LoginProxies: map[string]string{"456": "socks5://192.0.2.2:1080", "123": "socks5://192.0.2.1:1080", owner: "socks5://192.0.2.1:1080"},
	}
	raw, err := cfg.bridgeProxyURL()
	if err != nil || raw != cfg.LoginProxies["123"] {
		t.Fatal("incorrect bridge proxy")
	}
	config, addresses, err := cfg.tunnelPlan()
	again, _, err2 := cfg.tunnelPlan()
	if err != nil || err2 != nil || string(config) != string(again) || strings.Count(string(addresses), "\n") != 3 || cfg.tunnelSources["123"] == cfg.tunnelSources["456"] {
		t.Fatalf("unstable tunnel routes: %v %v", err, err2)
	}
	t.Setenv("WA_TUNNEL_PLAN", "wrong")
	if cfg.validateTunnel() == nil {
		t.Fatal("missing or mismatched router accepted")
	}
	client := &whatsmeow.Client{}
	if err := cfg.setLoginTunnel(client, proxyLogin, "999", owner); err == nil {
		t.Fatal("unmapped login used the owner route")
	}
	if err := cfg.setLoginTunnel(client, proxyLogin, "", owner); err != nil {
		t.Fatal(err)
	}
	if !client.PrePairCallback(types.NewJID("123", types.DefaultUserServer), "", "") ||
		client.PrePairCallback(types.NewJID("456", types.DefaultUserServer), "", "") {
		t.Fatal("QR route mismatch")
	}
	cfg.ProxyOnlyLogin = true
	if _, _, err := cfg.tunnelPlan(); err == nil {
		t.Fatal("accepted login-only tunnel")
	}
	cfg.ProxyOnlyLogin = false
	cfg.BridgeProxy = "login:999"
	if _, _, err := cfg.tunnelPlan(); err == nil {
		t.Fatal("accepted unknown default route")
	}
	for _, bad := range []string{"http://192.0.2.1:80", "socks5://unresolved.invalid:1080", "socks5://192.0.2.1:0", "socks5://private@192.0.2.1:1234"} {
		if _, err := tunnelOutbound(bad, "test"); err == nil || strings.Contains(err.Error(), "private") {
			t.Fatal("expected redacted tunnel error")
		}
	}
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
	if upstream != len(wa.DB.UpgradeTable) || cirqle != 2 {
		t.Errorf("whatsapp_version=%d (want upstream's %d), cirqle_whatsapp_version=%d (want 2)", upstream, len(wa.DB.UpgradeTable), cirqle)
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
	cli.observeConnectionEvent(&events.NotifyAccountReachoutTimelock{IsActive: true, EnforcementType: "RESTRICT_ALL_COMPANIONS", TimeEnforcementEnds: jsontime.UnixString(jsontime.U(time.Now().Add(time.Hour)))})
	cli.observeConnectionEvent(&events.LoggedOut{Reason: events.ConnectFailureLoggedOut})
	cli.observeConnectionEvent(&events.LoggedOut{Reason: events.ConnectFailureLoggedOut, OnConnect: true})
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
		if kind == "reachout_timelock" && !strings.Contains(details, `"enforcement_type":"RESTRICT_ALL_COMPANIONS"`) {
			t.Errorf("missing enforcement type: %s", details)
		}
		if kind == "logged_out" && !strings.Contains(details, `"on_connect":true`) {
			t.Errorf("missing handshake flag: %s", details)
		}
		if kind == "device_removed" && !strings.Contains(details, `"prior_history":false`) {
			t.Errorf("device_removed row lacks the last send's history check: %s", details)
		}
	}
	if want := "connected,reachout_timelock,device_removed,logged_out,temporary_ban,disconnected"; strings.Join(kinds, ",") != want {
		t.Errorf("events = %v, want %s", kinds, want)
	}
}
