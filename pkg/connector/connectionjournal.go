package connector

import (
	"context"
	"encoding/json"
	"fmt"
	"runtime/debug"
	"sync"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow/types/events"

	"go.mau.fi/mautrix-whatsapp/pkg/waid"
)

// Older builds retained the device ID after logout but lost the reason on
// restart. A missing device alone cannot tell us why it disappeared.
func (wa *WhatsAppClient) recoverLogoutReason(ctx context.Context, meta *waid.UserLoginMetadata) {
	if meta.LogoutError != "" || meta.LogoutOnConnect != nil || meta.LoggedInAt.IsZero() {
		return
	}
	d := &wa.diagnostics
	session, kind, details, err := wa.Main.DB.LatestConnectionEvent(ctx, wa.Main.Bridge.ID, d.account)
	if err != nil {
		wa.UserLogin.Log.Warn().Err(err).Msg("Failed to read previous WhatsApp session state")
		return
	}
	if session != d.session || (kind != "device_removed" && kind != "logged_out") {
		return
	}
	var e connectionEvent
	if json.Unmarshal([]byte(details), &e) != nil || e.Code == nil || *e.Code != int(events.ConnectFailureLoggedOut) ||
		e.OnConnect == nil || *e.OnConnect != (kind == "logged_out") {
		return
	}
	meta.LogoutError = string(logoutError(events.ConnectFailureLoggedOut, *e.OnConnect))
	meta.LogoutOnConnect = e.OnConnect
}

// Keep SQLite waits out of the WhatsApp event handler. A single FIFO writer
// keeps the order of events even if the login is replaced while it is busy.
type connectionJournal struct {
	mu     sync.Mutex
	queue  chan connectionEvent
	done   chan struct{}
	cancel context.CancelFunc
	log    zerolog.Logger
}

func (j *connectionJournal) start(wa *WhatsAppConnector) {
	j.mu.Lock()
	defer j.mu.Unlock()
	ctx, cancel := context.WithCancel(context.Background())
	queue := make(chan connectionEvent, 64)
	done := make(chan struct{})
	j.queue, j.done, j.cancel = queue, done, cancel
	j.log = wa.Bridge.Log.With().Str("component", "wa_journal").Logger()
	version := "unknown"
	if build, ok := debug.ReadBuildInfo(); ok {
		for _, dep := range build.Deps {
			if dep.Path == "go.mau.fi/whatsmeow" {
				version = dep.Version
				break
			}
		}
	}
	go func() {
		defer close(done)
		for e := range queue {
			e.BridgeVersion, e.WhatsmeowVersion = wa.BridgeVersion, version
			j.write(ctx, wa, e)
		}
	}()
}

func (j *connectionJournal) stop() {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.queue == nil {
		return
	}
	close(j.queue)
	j.queue = nil
	select {
	case <-j.done:
	case <-time.After(3 * time.Second):
		j.log.Warn().Msg("Timed out flushing WhatsApp connection events")
	}
	j.cancel()
}

func (j *connectionJournal) enqueue(e connectionEvent) {
	j.mu.Lock()
	defer j.mu.Unlock()
	select {
	case j.queue <- e:
	default:
		j.log.Warn().EmbedObject(&e).Any("incident", e).Msg("WhatsApp journal unavailable or full, event logged only")
	}
}

func (j *connectionJournal) write(ctx context.Context, wa *WhatsAppConnector, e connectionEvent) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if s := e.LastSend; s != nil && !s.serverTime.IsZero() {
		// Compare server timestamps, not the local send time. An equal timestamp
		// cannot establish ordering within a single WhatsApp second.
		earlier, err := wa.Bridge.DB.Message.GetLastPartAtOrBeforeTime(ctx, s.portal, s.serverTime.Add(-time.Nanosecond))
		if err != nil {
			j.log.Warn().Str("account_ref", e.Account).Msg("Could not check earlier portal history")
		} else {
			s.PriorHistory = new(earlier != nil)
		}
	}
	payload, err := json.Marshal(e)
	if err != nil {
		j.log.Error().Str("account_ref", e.Account).Msg("Failed to encode WhatsApp connection event")
		return
	}
	err = wa.DB.InsertConnectionEvent(ctx, wa.Bridge.ID, e.Account, e.Session, e.At, e.Kind, string(payload))
	if err != nil {
		j.log.Error().Str("error_type", fmt.Sprintf("%T", err)).EmbedObject(&e).RawJSON("incident", payload).
			Msg("Failed to persist WhatsApp connection event")
		return
	}
	j.log.Info().EmbedObject(&e).RawJSON("incident", payload).Msg("WhatsApp connection event")
}
