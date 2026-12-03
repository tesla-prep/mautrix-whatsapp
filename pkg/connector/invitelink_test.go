package connector

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"testing"

	"go.mau.fi/whatsmeow"
	"maunium.net/go/mautrix"
)

func TestInviteLinkFailure(t *testing.T) {
	cases := []struct {
		err     error
		status  int
		errcode string
		message string
	}{
		{fmt.Errorf("%w: iq 401", whatsmeow.ErrGroupInviteLinkUnauthorized), http.StatusForbidden, "M_FORBIDDEN", "WhatsApp lets only group admins share this group's link, and the number is not one"},
		{fmt.Errorf("%w: iq 403", whatsmeow.ErrNotInGroup), http.StatusForbidden, "M_FORBIDDEN", "The number is no longer in this group on WhatsApp"},
		{fmt.Errorf("%w: iq 404", whatsmeow.ErrGroupNotFound), http.StatusForbidden, "M_FORBIDDEN", "The number is no longer in this group on WhatsApp"},
		{whatsmeow.ErrIQTimedOut, http.StatusGatewayTimeout, "M_UNKNOWN", "WhatsApp has not answered. Try again in a while."},
		{context.DeadlineExceeded, http.StatusGatewayTimeout, "M_UNKNOWN", "WhatsApp has not answered. Try again in a while."},
		{errors.New("client is nil"), http.StatusBadGateway, "M_UNKNOWN", "WhatsApp didn't give the link: client is nil"},
	}
	for _, c := range cases {
		var got mautrix.RespError
		if !errors.As(inviteLinkFailure(c.err), &got) {
			t.Fatalf("inviteLinkFailure(%v) is not a RespError", c.err)
		}
		if got.StatusCode != c.status || got.ErrCode != c.errcode || got.Err != c.message {
			t.Errorf("inviteLinkFailure(%v) = %d %s %q, want %d %s %q", c.err, got.StatusCode, got.ErrCode, got.Err, c.status, c.errcode, c.message)
		}
	}
}
