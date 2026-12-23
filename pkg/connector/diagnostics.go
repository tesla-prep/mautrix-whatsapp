package connector

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/status"
	"maunium.net/go/mautrix/event"

	"go.mau.fi/mautrix-whatsapp/pkg/waid"
)

// Only allow-listed fields reach the journal. Never serialize a whatsmeow event,
// an error string, a portal key, or a message ID.
type connectionEvent struct {
	Kind             string                  `json:"-"`
	Account          string                  `json:"-"`
	Session          string                  `json:"-"`
	At               int64                   `json:"-"`
	Before           status.BridgeStateEvent `json:"before,omitempty"`
	After            status.BridgeStateEvent `json:"after"`
	Code             *int                    `json:"code,omitempty"`
	OnConnect        *bool                   `json:"on_connect,omitempty"`
	BanReason        *int                    `json:"ban_reason,omitempty"`
	BanUntil         int64                   `json:"ban_until_ms,omitempty"`
	Restricted       *bool                   `json:"reachout_active,omitempty"`
	EnforcementType  string                  `json:"enforcement_type,omitempty"`
	RestrictedUntil  int64                   `json:"reachout_until_ms,omitempty"`
	SessionAge       int64                   `json:"session_age_ms,omitempty"`
	PhoneSeen        int64                   `json:"phone_last_seen_ms,omitempty"`
	LastSend         *sendSnapshot           `json:"last_send,omitempty"`
	BridgeVersion    string                  `json:"bridge_version"`
	WhatsmeowVersion string                  `json:"whatsmeow_version"`
}

// The row has these four as columns; logs get them as fields next to the details.
func (e *connectionEvent) MarshalZerologObject(evt *zerolog.Event) {
	evt.Str("event", e.Kind).Str("account_ref", e.Account).Str("session_ref", e.Session).Int64("occurred_ms", e.At)
}

type sendSnapshot struct {
	At           int64  `json:"started_ms"`
	Chat         string `json:"chat"`
	Type         string `json:"type"`
	Outcome      string `json:"outcome"`
	Completed    int64  `json:"completed_ms,omitempty"`
	ErrorCode    int    `json:"error_code,omitempty"`
	Delivered    int64  `json:"delivery_observed_ms,omitempty"`
	Read         int64  `json:"read_observed_ms,omitempty"`
	PriorHistory *bool  `json:"prior_history,omitempty"`

	// Private, in-memory keys for matching receipts and checking portal history.
	id         types.MessageID
	portal     networkid.PortalKey
	serverTime time.Time
}

// One client belongs to one login generation, even when a number is relinked.
type connectionDiagnostics struct {
	mu                            sync.Mutex
	account, session              string
	login, phone, restrictedUntil time.Time
	enforcementType               string
	state                         status.BridgeStateEvent
	last                          *sendSnapshot
}

func (d *connectionDiagnostics) init(id networkid.UserLoginID, meta *waid.UserLoginMetadata) {
	account := sha256.Sum256([]byte(id))
	session := sha256.Sum256(fmt.Appendf(nil, "%s:%d:%d", id, meta.WADeviceID, meta.LoggedInAt.Unix()))
	d.account, d.session = fmt.Sprintf("%x", account[:8]), fmt.Sprintf("%x", session[:8])
	d.enforcementType = meta.ReachoutEnforcement
	d.login, d.phone, d.restrictedUntil = meta.LoggedInAt.Time, meta.PhoneLastSeen.Time, meta.ReachoutTimelockUntil
}

func (d *connectionDiagnostics) connecting() {
	d.mu.Lock()
	d.state = status.StateConnecting
	d.mu.Unlock()
}

func (d *connectionDiagnostics) phoneSeen(ts time.Time) {
	d.mu.Lock()
	d.phone = ts
	d.mu.Unlock()
}

func (wa *WhatsAppClient) observeConnectionEvent(raw any) {
	var e connectionEvent
	switch evt := raw.(type) {
	case *events.LoggedOut:
		e.Kind, e.After = "logged_out", status.StateBadCredentials
		e.Code, e.OnConnect = new(int(evt.Reason)), new(evt.OnConnect)
		// In the pinned whatsmeow version only a 401 device_removed stream
		// conflict emits LoggedOut with this reason outside the handshake.
		if !evt.OnConnect && evt.Reason == events.ConnectFailureLoggedOut {
			e.Kind = "device_removed"
		} else if evt.Reason == events.ConnectFailureMainDeviceGone {
			e.Kind = "main_device_gone"
		} else if evt.Reason == events.ConnectFailureUnknownLogout {
			e.Kind = "unknown_logout"
		}
	case *events.ConnectFailure:
		e.Kind, e.After = "connect_failure", status.StateUnknownError
		e.Code, e.OnConnect = new(int(evt.Reason)), new(true)
	case *events.TemporaryBan:
		e.Kind, e.After = "temporary_ban", status.StateBadCredentials
		e.OnConnect = new(true)
		e.Code, e.BanReason = new(int(events.ConnectFailureTempBanned)), new(int(evt.Code))
		if evt.Expire > 0 {
			e.BanUntil = time.Now().Add(evt.Expire).UnixMilli()
		}
	case *events.NotifyAccountReachoutTimelock:
		e.Kind, e.Restricted = "reachout_timelock", new(evt.IsActive)
		e.EnforcementType = evt.EnforcementType
		if evt.IsActive && !evt.TimeEnforcementEnds.IsZero() {
			e.RestrictedUntil = evt.TimeEnforcementEnds.UnixMilli()
		}
	case *events.StreamError:
		e.Kind, e.After = "stream_error", status.StateUnknownError
		if code, err := strconv.Atoi(evt.Code); err == nil && code >= 0 && code <= 9999 {
			e.Code = &code
		}
	case *events.StreamReplaced:
		e.Kind, e.After = "stream_replaced", status.StateUnknownError
	case *events.ClientOutdated:
		e.Kind, e.After = "client_outdated", status.StateUnknownError
		e.OnConnect = new(true)
		e.Code = new(int(events.ConnectFailureClientOutdated))
	case *events.Disconnected:
		e.Kind, e.After = "disconnected", status.StateTransientDisconnect
	case *events.KeepAliveTimeout:
		e.Kind, e.After = "keepalive_timeout", status.StateTransientDisconnect
	case *events.KeepAliveRestored:
		e.Kind, e.After = "keepalive_restored", status.StateConnected
	case *events.Connected:
		e.Kind, e.After = "connected", status.StateConnected
	default:
		return
	}
	wa.recordConnectionEvent(e)
}

func (wa *WhatsAppClient) recordConnectionEvent(e connectionEvent) {
	d := &wa.diagnostics
	d.mu.Lock()
	defer d.mu.Unlock()
	now := time.Now()
	e.At, e.Account, e.Session = now.UnixMilli(), d.account, d.session
	e.Before = d.state
	if e.After == "" {
		e.After = d.state
	}
	d.state = e.After
	if e.Restricted != nil {
		d.restrictedUntil = time.UnixMilli(e.RestrictedUntil)
		d.enforcementType = e.EnforcementType
	} else if d.restrictedUntil.After(now) {
		e.EnforcementType = d.enforcementType
		e.Restricted = new(true)
		e.RestrictedUntil = d.restrictedUntil.UnixMilli()
	}
	if !d.login.IsZero() && now.After(d.login) {
		e.SessionAge = now.Sub(d.login).Milliseconds()
	}
	if !d.phone.IsZero() {
		e.PhoneSeen = d.phone.UnixMilli()
	}
	if d.last != nil && (e.After != status.StateConnected || e.Kind == "reachout_timelock") {
		snapshot := *d.last
		e.LastSend = &snapshot
	}
	wa.Main.journal.enqueue(e)
}

func (d *connectionDiagnostics) startSend(msg *bridgev2.MatrixMessage, chat types.JID, id types.MessageID) *sendSnapshot {
	s := &sendSnapshot{id: id, portal: msg.Portal.PortalKey, Chat: "other", Type: "other", Outcome: "pending"}
	switch chat.Server {
	case types.DefaultUserServer, types.HiddenUserServer:
		s.Chat = "direct"
	case types.GroupServer:
		s.Chat = "group"
	case types.NewsletterServer:
		s.Chat = "channel"
	}
	if msg.Content != nil {
		switch msg.Content.MsgType {
		case event.MsgText, event.MsgNotice, event.MsgEmote, event.MsgImage, event.MsgAudio,
			event.MsgVideo, event.MsgFile, event.MsgLocation, event.MessageType(event.EventSticker.Type):
			s.Type = string(msg.Content.MsgType)
		}
	}
	d.mu.Lock()
	s.At = time.Now().UnixMilli()
	d.last = s
	d.mu.Unlock()
	return s
}

func (d *connectionDiagnostics) finishSend(s *sendSnapshot, serverTime time.Time, err error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.last != s {
		return
	}
	s.Completed = time.Now().UnixMilli()
	switch {
	case err == nil:
		s.Outcome, s.serverTime = "ack", serverTime
	case errors.Is(err, whatsmeow.ErrServerReturnedError):
		s.Outcome = "ack_error"
		// The library wraps this sentinel with a decimal code. Never retain the error text.
		code, parseErr := strconv.Atoi(strings.TrimPrefix(err.Error(), whatsmeow.ErrServerReturnedError.Error()+" "))
		if parseErr == nil && code > 0 && code <= 9999 {
			s.ErrorCode = code
		}
	case errors.Is(err, whatsmeow.ErrMessageTimedOut):
		s.Outcome = "timeout"
	default:
		s.Outcome = "send_error"
	}
}

func (d *connectionDiagnostics) receipt(evt *events.Receipt) {
	if evt.IsFromMe || (evt.Type != types.ReceiptTypeRead && evt.Type != types.ReceiptTypeDelivered) {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	s := d.last
	if s == nil || !slices.Contains(evt.MessageIDs, s.id) {
		return
	}
	if evt.Type == types.ReceiptTypeRead && s.Read == 0 {
		s.Read = time.Now().UnixMilli()
	} else if evt.Type == types.ReceiptTypeDelivered && s.Delivered == 0 {
		s.Delivered = time.Now().UnixMilli()
	}
}
