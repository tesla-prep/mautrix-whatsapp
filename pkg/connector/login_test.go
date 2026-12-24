package connector

import (
	"testing"
	"time"

	"go.mau.fi/mautrix-whatsapp/pkg/waid"
)

func TestKeepReachoutTimelock(t *testing.T) {
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	running := &waid.UserLoginMetadata{ReachoutTimelockUntil: now.Add(time.Hour), ReachoutEnforcement: "RESTRICT_ALL_COMPANIONS"}
	expired := &waid.UserLoginMetadata{ReachoutTimelockUntil: now.Add(-time.Hour), ReachoutEnforcement: "DEFAULT"}

	next := &waid.UserLoginMetadata{}
	keepReachoutTimelock(next, running, now)
	if !next.ReachoutTimelockUntil.Equal(running.ReachoutTimelockUntil) || next.ReachoutEnforcement != "RESTRICT_ALL_COMPANIONS" {
		t.Fatalf("running restriction not kept: %+v", next)
	}

	for name, prev := range map[string]*waid.UserLoginMetadata{"expired": expired, "none": nil} {
		next := &waid.UserLoginMetadata{}
		keepReachoutTimelock(next, prev, now)
		if !next.ReachoutTimelockUntil.IsZero() || next.ReachoutEnforcement != "" {
			t.Fatalf("%s: restriction should not be kept: %+v", name, next)
		}
	}
}
