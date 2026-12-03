// mautrix-whatsapp - A Matrix-WhatsApp puppeting bridge.
// Copyright (C) 2026 CIRQLE
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <https://www.gnu.org/licenses/>.

package connector

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/util/exhttp"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-whatsapp/pkg/waid"
)

// inviteLinkTimeout is longer than whatsmeow waits for WhatsApp to answer (75 s).
const inviteLinkTimeout = 90 * time.Second

// reqInviteLink asks WhatsApp for the invite link of a group or community, as one of the user's logins (CIRQLE):
//
//	POST /_matrix/provision/v3/cirqle/invite_link?user_id=<owner>&login_id=<login>
//	{"room_id": "!…", "reset": false}  ->  {"link": "https://chat.whatsapp.com/…"}
//
// The answer belongs to this request, unlike the invite-link command's reply,
// which is a message in the command room. "reset" revokes the old link and
// makes a new one.
type reqInviteLink struct {
	RoomID id.RoomID `json:"room_id"`
	Reset  bool      `json:"reset"`
}

type respInviteLink struct {
	Link string `json:"link"`
}

func (wa *WhatsAppConnector) postInviteLink(w http.ResponseWriter, r *http.Request, user *bridgev2.User) {
	var req reqInviteLink
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.RoomID == "" {
		mautrix.MBadJSON.WithMessage("room_id is required").Write(w)
		return
	}
	login := wa.requestLogin(r, user)
	if login == nil {
		mautrix.MNotFound.WithMessage("Login not found").Write(w)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), inviteLinkTimeout)
	defer cancel()
	link, err := login.Client.(*WhatsAppClient).inviteLink(ctx, req)
	var respErr mautrix.RespError
	if errors.As(err, &respErr) {
		respErr.Write(w)
		return
	} else if err != nil {
		zerolog.Ctx(ctx).Err(err).Msg("Failed to get invite link")
		mautrix.MUnknown.WithMessage("Something went wrong. Try again later.").Write(w)
		return
	}
	exhttp.WriteJSONResponse(w, http.StatusOK, respInviteLink{Link: link})
}

func (wa *WhatsAppClient) inviteLink(ctx context.Context, req reqInviteLink) (string, error) {
	portal, err := wa.Main.Bridge.GetPortalByMXID(ctx, req.RoomID)
	if err != nil {
		return "", err
	} else if portal == nil {
		return "", mautrix.MInvalidParam.WithMessage("This room is not a WhatsApp chat")
	}
	groupJID, err := waid.ParsePortalID(portal.ID)
	if err != nil || groupJID.Server != types.GroupServer {
		return "", mautrix.MInvalidParam.WithMessage("Only WhatsApp groups and communities have invite links")
	}
	if wa.Client == nil || !wa.Client.IsLoggedIn() {
		return "", mautrix.MForbidden.WithMessage("The number is not connected to WhatsApp")
	}
	link, err := wa.Client.GetGroupInviteLink(ctx, groupJID, req.Reset)
	if err != nil {
		return "", inviteLinkFailure(err)
	}
	zerolog.Ctx(ctx).Info().Stringer("group_jid", groupJID).Bool("reset", req.Reset).Msg("Got group invite link")
	return link, nil
}

// inviteLinkFailure is whatsmeow's error from GetGroupInviteLink as a refusal for people.
func inviteLinkFailure(err error) error {
	switch {
	case errors.Is(err, whatsmeow.ErrGroupInviteLinkUnauthorized):
		return mautrix.MForbidden.WithMessage("WhatsApp lets only group admins share this group's link, and the number is not one")
	case errors.Is(err, whatsmeow.ErrNotInGroup), errors.Is(err, whatsmeow.ErrGroupNotFound):
		return mautrix.MForbidden.WithMessage("The number is no longer in this group on WhatsApp")
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, whatsmeow.ErrIQTimedOut):
		return errWhatsAppTimedOut.WithMessage("WhatsApp has not answered. Try again in a while.")
	default:
		return errWhatsAppRefused.WithMessage("WhatsApp didn't give the link: %v", err)
	}
}
