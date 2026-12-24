package connector

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/util/dbutil"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/status"

	"go.mau.fi/mautrix-whatsapp/pkg/waid"
)

type stateRecorder struct {
	bridgev2.MatrixConnector
	states chan status.BridgeState
}

func (r *stateRecorder) Init(*bridgev2.Bridge)         {}
func (r *stateRecorder) BotIntent() bridgev2.MatrixAPI { return nil }
func (r *stateRecorder) SendBridgeStatus(_ context.Context, state *status.BridgeState) error {
	r.states <- *state
	return nil
}

// startTestBridge starts a bridge on the database at path, as the process does after a restart.
func startTestBridge(t *testing.T, path string) (*WhatsAppConnector, *stateRecorder) {
	t.Helper()
	raw, err := dbutil.NewWithDialect("file:"+path+"?_txlock=immediate", "sqlite3-fk-wal")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = raw.Close() })
	raw.Owner = "mautrix-whatsapp"
	matrix := &stateRecorder{states: make(chan status.BridgeState, 4)}
	wa := &WhatsAppConnector{BridgeVersion: "test"}
	br := bridgev2.NewBridge("wa", raw, zerolog.New(zerolog.NewTestWriter(t)), nil, matrix, wa, commands.NewProcessor)
	ctx := context.Background()
	if err = br.DB.Upgrade(ctx); err != nil {
		t.Fatal(err)
	}
	if err = wa.DB.Upgrade(ctx); err != nil {
		t.Fatal(err)
	}
	return wa, matrix
}

func insertTestLogin(t *testing.T, wa *WhatsAppConnector, id networkid.UserLoginID, meta *waid.UserLoginMetadata) *database.UserLogin {
	t.Helper()
	ctx := context.Background()
	user := &database.User{BridgeID: wa.Bridge.ID, MXID: "@alice:example.com"}
	login := &database.UserLogin{BridgeID: wa.Bridge.ID, UserMXID: user.MXID, ID: id, Metadata: meta}
	if err := wa.Bridge.DB.User.Insert(ctx, user); err != nil {
		t.Fatal(err)
	}
	if err := wa.Bridge.DB.UserLogin.Insert(ctx, login); err != nil {
		t.Fatal(err)
	}
	return login
}

// The relay stops relinking on wa-login-rejected and on_connect, so both must outlive a bridge restart.
func TestLogoutReasonSurvivesRestart(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "bridge.db")
	wa, _ := startTestBridge(t, path)
	login := insertTestLogin(t, wa, "15550001234", &waid.UserLoginMetadata{WADeviceID: 7})
	cli := &WhatsAppClient{Main: wa, UserLogin: &bridgev2.UserLogin{UserLogin: login, Bridge: wa.Bridge}}
	cli.handleWALogout(ctx, events.ConnectFailureLoggedOut, true)

	restarted, states := startTestBridge(t, path)
	ul, err := restarted.Bridge.GetExistingUserLoginByID(ctx, login.ID)
	if err != nil || ul == nil {
		t.Fatalf("login not loaded after restart: %v", err)
	}
	ul.Client.Connect(ctx)
	select {
	case state := <-states.states:
		if state.StateEvent != status.StateBadCredentials || state.Error != WALoginRejected || state.Info["on_connect"] != true {
			t.Fatalf("logout reason lost after restart: %s %s %v", state.StateEvent, state.Error, state.Info)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no bridge state after restart")
	}
}

// A relink reached through onLoginComplete keeps the running restriction of the login it replaces.
func TestNewLoginKeepsRunningRestriction(t *testing.T) {
	ctx := context.Background()
	wa, _ := startTestBridge(t, filepath.Join(t.TempDir(), "bridge.db"))
	until := time.Now().Add(time.Hour).Truncate(time.Second)
	insertTestLogin(t, wa, "15550001234", &waid.UserLoginMetadata{ReachoutTimelockUntil: until, ReachoutEnforcement: "RESTRICT_ALL_COMPANIONS", LogoutError: string(WALoginRejected)})
	wl := &WALogin{Main: wa, LoginSuccess: &events.PairSuccess{ID: types.NewADJID("15550001234", 0, 3)}}

	meta := wl.newLoginMetadata(ctx, "15550001234")
	if !meta.ReachoutTimelockUntil.Equal(until) || meta.ReachoutEnforcement != "RESTRICT_ALL_COMPANIONS" || meta.WADeviceID != 3 {
		t.Fatalf("restriction not kept: %+v", meta)
	}
	if meta.LogoutError != "" {
		t.Fatal("the old logout reason was carried to the new login")
	}
	if other := wl.newLoginMetadata(ctx, "15550009999"); !other.ReachoutTimelockUntil.IsZero() {
		t.Fatal("a new number got a restriction")
	}
}

func TestLookupNumberCachesAndCoalesces(t *testing.T) {
	isOnWhatsappCache.Clear()
	t.Cleanup(isOnWhatsappCache.Clear)
	ctx := context.Background()
	var calls atomic.Int32
	query := func(_ context.Context, phones []string) ([]types.IsOnWhatsAppResponse, error) {
		calls.Add(1)
		time.Sleep(20 * time.Millisecond)
		return []types.IsOnWhatsAppResponse{{Query: phones[0], JID: types.NewJID(phones[0][1:], types.DefaultUserServer), IsIn: phones[0] != "+15550000002"}}, nil
	}
	var wg sync.WaitGroup
	for range 5 {
		wg.Go(func() {
			if jid, err := lookupNumber(ctx, "+15550000001", query); err != nil || jid.User != "15550000001" {
				t.Errorf("lookup: %v %v", jid, err)
			}
		})
	}
	wg.Wait()
	if calls.Load() != 1 {
		t.Fatalf("concurrent lookups asked WhatsApp %d times", calls.Load())
	}
	for range 2 {
		var resp bridgev2.RespError
		if _, err := lookupNumber(ctx, "+15550000002", query); !errors.As(err, &resp) || resp.ErrCode != mautrix.MNotFound.ErrCode {
			t.Fatalf("number not on WhatsApp: %v", err)
		}
	}
	if calls.Load() != 2 {
		t.Fatalf("a number not on WhatsApp was asked again: %d calls", calls.Load())
	}
	failing := func(context.Context, []string) ([]types.IsOnWhatsAppResponse, error) {
		return nil, errors.New("timeout")
	}
	for range 2 {
		if _, err := lookupNumber(ctx, "+15550000003", failing); err == nil {
			t.Fatal("a failed lookup succeeded")
		}
	}
	if _, err := lookupNumber(ctx, "+15550000003", query); err != nil || calls.Load() != 3 {
		t.Fatalf("a failed lookup was cached: %v", err)
	}
}

func TestNewsletterSyncSchedule(t *testing.T) {
	cli := &WhatsAppClient{Main: &WhatsAppConnector{}, UserLogin: &bridgev2.UserLogin{UserLogin: &database.UserLogin{ID: "15550001234"}}}
	if interval, jitter := cli.newsletterSyncTiming(); interval != 4*time.Hour || jitter != 15*time.Minute {
		t.Fatalf("default schedule: %s ± %s", interval, jitter)
	}
	cli.Main.Config.NewsletterSyncInterval = 20 * time.Minute
	if interval, jitter := cli.newsletterSyncTiming(); interval != 20*time.Minute || jitter != 5*time.Minute {
		t.Fatalf("configured schedule: %s ± %s", interval, jitter)
	}
	for _, c := range []struct {
		name     string
		disabled []string
		macOS    bool
	}{{"excluded login", []string{"15550001234"}, false}, {"macOS client", nil, true}} {
		name := c.name
		cli.Main.Config.NewsletterSyncDisabled, cli.disableNewsletter = c.disabled, c.macOS
		done := make(chan struct{})
		go func() { cli.newsletterSyncLoop(context.Background()); close(done) }()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatalf("%s: channel sync still scheduled", name)
		}
	}
}
