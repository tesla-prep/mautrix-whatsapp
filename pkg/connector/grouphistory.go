package connector

import (
	"bytes"
	"compress/zlib"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"go.mau.fi/util/exhttp"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waGroupHistory"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-whatsapp/pkg/waid"
)

const (
	groupHistoryWindow      = 14 * 24 * time.Hour
	groupHistoryJoinWindow  = 24 * time.Hour
	groupHistoryJoinTSField = "com.cirqle.wa_history_join_ts"
)

type groupHistorySDK interface {
	GetGroupInfo(context.Context, types.JID) (*types.GroupInfo, error)
	UploadGroupHistory(context.Context, []byte) (whatsmeow.UploadResponse, error)
	SendGroupHistoryBundle(context.Context, types.JID, types.JID, *waE2E.Message, func() error) (whatsmeow.SendResponse, error)
	SendMessage(context.Context, types.JID, *waE2E.Message, ...whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error)
	GroupHistoryAllowsMembers(*types.GroupInfo) bool
}

func (wa *WhatsAppClient) groupHistorySender() (groupHistorySDK, bool) {
	sdk, ok := any(wa.Client).(groupHistorySDK)
	return sdk, ok && wa.Client != nil
}

func (wa *WhatsAppConnector) pruneGroupHistory(ctx context.Context) {
	ticker := time.NewTicker(time.Hour)
	defer ticker.Stop()
	for {
		now := time.Now()
		if err := wa.DB.GroupHistory.Prune(ctx, now.Add(-groupHistoryWindow), now.Add(-groupHistoryJoinWindow)); err != nil && ctx.Err() == nil {
			wa.Bridge.Log.Warn().Msg("Failed to prune WhatsApp group history")
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (wa *WhatsAppClient) observeGroupHistoryMembership(ctx context.Context, info *events.GroupInfo) bool {
	if _, ok := wa.groupHistorySender(); !ok || info.JID.Server != types.GroupServer || info.Timestamp.IsZero() {
		return false
	}
	history := wa.Main.DB.GroupHistory
	login, group := wa.UserLogin.ID, info.JID.String()
	if info.Delete != nil {
		if err := history.RemoveGroup(ctx, login, group); err != nil {
			wa.Main.Bridge.Log.Warn().Msg("Failed to clear deleted WhatsApp group history")
		}
		return false
	}
	for _, member := range info.Leave {
		if wa.IsOwnJID(member) {
			if err := history.RemoveGroup(ctx, login, group); err != nil {
				wa.Main.Bridge.Log.Warn().Msg("Failed to clear WhatsApp group history left by account")
			}
			return false
		}
		if err := history.Leave(ctx, login, group, member.ToNonAD().String(), info.Timestamp); err != nil {
			wa.Main.Bridge.Log.Warn().Msg("Failed to clear WhatsApp group-history eligibility")
		}
	}
	age := time.Since(info.Timestamp)
	invite := info.JoinReason == "invite" && age >= 0 && age < groupHistoryJoinWindow
	for _, member := range info.Join {
		key := member.ToNonAD().String()
		var err error
		if invite && !wa.IsOwnJID(member) {
			err = history.Join(ctx, login, group, key, info.Timestamp)
		} else {
			err = history.Leave(ctx, login, group, key, info.Timestamp)
		}
		if err != nil {
			wa.Main.Bridge.Log.Warn().Msg("Failed to record WhatsApp group-history eligibility")
			return false
		}
	}
	return invite
}

func (wa *WhatsAppClient) recordGroupHistoryMessage(ctx context.Context, info types.MessageInfo, message *waE2E.Message) {
	if _, ok := wa.groupHistorySender(); !ok || info.Chat.Server != types.GroupServer ||
		info.Sender.IsEmpty() || info.ID == "" || info.Timestamp.IsZero() ||
		time.Since(info.Timestamp) >= groupHistoryWindow || !groupHistoryEligible(message) {
		return
	}
	sender := info.Sender.ToNonAD().String()
	payload, err := proto.Marshal(&waWeb.WebMessageInfo{
		Key: &waCommon.MessageKey{
			RemoteJID: proto.String(info.Chat.String()), Participant: proto.String(sender),
			ID: proto.String(info.ID), FromMe: proto.Bool(info.IsFromMe),
		},
		Participant: proto.String(sender), Message: message, MessageTimestamp: proto.Uint64(uint64(info.Timestamp.Unix())),
	})
	if err == nil {
		err = wa.Main.DB.GroupHistory.Save(ctx, wa.UserLogin.ID, info.Chat.String(), sender, info.ID, info.Timestamp, payload)
	}
	if err != nil {
		wa.Main.Bridge.Log.Warn().Msg("Failed to retain WhatsApp group history message")
	}
}

func groupHistoryEligible(m *waE2E.Message) bool {
	if m == nil || m.GetEphemeralMessage() != nil || m.GetViewOnceMessage() != nil ||
		m.GetViewOnceMessageV2() != nil || m.GetViewOnceMessageV2Extension() != nil {
		return false
	}
	var info *waE2E.ContextInfo
	switch {
	case m.Conversation != nil:
		return true
	case m.ExtendedTextMessage != nil:
		info = m.ExtendedTextMessage.GetContextInfo()
	case m.ImageMessage != nil && !m.ImageMessage.GetViewOnce():
		info = m.ImageMessage.GetContextInfo()
	case m.VideoMessage != nil && !m.VideoMessage.GetViewOnce():
		info = m.VideoMessage.GetContextInfo()
	case m.AudioMessage != nil && !m.AudioMessage.GetViewOnce():
		info = m.AudioMessage.GetContextInfo()
	case m.DocumentMessage != nil:
		info = m.DocumentMessage.GetContextInfo()
	case m.StickerMessage != nil:
		info = m.StickerMessage.GetContextInfo()
	default:
		return false
	}
	return info.GetExpiration() == 0 && info.GetQuotedMessage() == nil
}

func (wa *WhatsAppClient) removeGroupHistoryMessage(ctx context.Context, group types.JID, messageID string) {
	if _, ok := wa.groupHistorySender(); !ok || group.Server != types.GroupServer || messageID == "" {
		return
	}
	if err := wa.Main.DB.GroupHistory.Remove(ctx, wa.UserLogin.ID, group.String(), messageID); err != nil {
		wa.Main.Bridge.Log.Warn().Msg("Failed to remove revoked WhatsApp group history message")
	}
}

type reqGroupHistory struct {
	RoomID      id.RoomID `json:"room_id"`
	Participant id.UserID `json:"participant"`
	JoinedAt    int64     `json:"joined_at"`
}

func (wa *WhatsAppConnector) postGroupHistory(w http.ResponseWriter, r *http.Request, user *bridgev2.User) {
	if user == nil {
		mautrix.MForbidden.Write(w)
		return
	}
	var req reqGroupHistory
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.RoomID == "" || req.Participant == "" || req.JoinedAt <= 0 {
		mautrix.MBadJSON.WithMessage("room_id, participant and joined_at are required").Write(w)
		return
	}
	login := wa.requestLogin(r, user)
	if login == nil {
		mautrix.MNotFound.WithMessage("Login not found").Write(w)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), inviteLinkTimeout)
	defer cancel()
	if err := login.Client.(*WhatsAppClient).shareGroupHistory(ctx, req); err != nil {
		var respErr mautrix.RespError
		if errors.As(err, &respErr) {
			respErr.Write(w)
		} else {
			wa.Bridge.Log.Warn().Msg("Failed to share WhatsApp group history")
			mautrix.MUnknown.WithMessage("Couldn't send WhatsApp group history").Write(w)
		}
		return
	}
	exhttp.WriteJSONResponse(w, http.StatusOK, map[string]bool{"sent": true})
}

func (wa *WhatsAppClient) shareGroupHistory(ctx context.Context, req reqGroupHistory) error {
	sdk, ok := wa.groupHistorySender()
	if !ok || !wa.Client.IsLoggedIn() {
		return mautrix.MForbidden.WithMessage("Group history is not available from this WhatsApp number")
	}
	now, joinedAt := time.Now(), time.UnixMilli(req.JoinedAt)
	if joinedAt.After(now) || now.Sub(joinedAt) >= groupHistoryJoinWindow {
		return mautrix.MForbidden.WithMessage("This WhatsApp join is no longer eligible")
	}
	portal, err := wa.Main.Bridge.GetPortalByMXID(ctx, req.RoomID)
	if err != nil {
		return err
	} else if portal == nil {
		return mautrix.MInvalidParam.WithMessage("This room is not a WhatsApp group")
	}
	group, err := waid.ParsePortalID(portal.ID)
	if err != nil || group.Server != types.GroupServer {
		return mautrix.MInvalidParam.WithMessage("Only WhatsApp groups can share history")
	}
	target, err := wa.participantJID(ctx, req.Participant)
	if err != nil {
		return err
	}
	return wa.shareGroupHistoryForJoin(ctx, sdk, group, target, now, joinedAt)
}

func (wa *WhatsAppClient) shareGroupHistoryForJoin(ctx context.Context, sdk groupHistorySDK, group, target types.JID, now, joinedAt time.Time) error {
	member, err := wa.groupHistoryRecipient(ctx, sdk, group, target)
	if err != nil {
		return err
	}
	groupID, login := group.String(), wa.UserLogin.ID
	history := wa.Main.DB.GroupHistory
	joinID, err := history.PendingJoin(ctx, login, groupID, [3]string{
		member.JID.ToNonAD().String(), member.PhoneNumber.ToNonAD().String(), member.LID.ToNonAD().String(),
	}, joinedAt)
	if err != nil {
		return err
	} else if joinID == "" {
		return mautrix.MForbidden.WithMessage("This WhatsApp join is unavailable or has already been shared")
	}
	rows, err := history.MessagesBefore(ctx, login, groupID, now.Add(-groupHistoryWindow), joinedAt)
	if err != nil {
		return err
	}
	if len(rows) == 0 {
		return mautrix.MNotFound.WithMessage("There are no eligible recent messages to share")
	}
	data, oldest, err := encodeGroupHistory(rows)
	if err != nil {
		return err
	}
	uploaded, err := sdk.UploadGroupHistory(ctx, data)
	if err != nil {
		wa.logGroupHistoryFailure("upload", err)
		return errWhatsAppRefused.WithMessage("WhatsApp refused the history upload")
	}
	beforeSend := func() error {
		claimed, err := history.Claim(ctx, login, groupID, joinID, joinedAt)
		if err != nil {
			return err
		} else if !claimed {
			return mautrix.MForbidden.WithMessage("This WhatsApp join is unavailable or has already been shared")
		}
		return nil
	}
	return wa.sendGroupHistory(ctx, sdk, group, member.JID.ToNonAD(), uploaded, oldest, len(rows), beforeSend)
}

func (wa *WhatsAppClient) groupHistoryRecipient(ctx context.Context, sdk groupHistorySDK, group, target types.JID) (*types.GroupParticipant, error) {
	info, err := sdk.GetGroupInfo(ctx, group)
	if errors.Is(err, whatsmeow.ErrNotInGroup) || errors.Is(err, whatsmeow.ErrGroupNotFound) {
		return nil, mautrix.MForbidden.WithMessage("The number is not in this WhatsApp group")
	} else if err != nil {
		return nil, errWhatsAppRefused.WithMessage("WhatsApp didn't confirm group membership")
	}
	if info.IsParent || info.Suspended {
		return nil, mautrix.MForbidden.WithMessage("This WhatsApp group can't share history")
	}
	var canShare bool
	var member *types.GroupParticipant
	for i, p := range info.Participants {
		if wa.IsOwnJID(p.JID) || wa.IsOwnJID(p.PhoneNumber) || wa.IsOwnJID(p.LID) {
			canShare = p.IsAdmin || p.IsSuperAdmin || sdk.GroupHistoryAllowsMembers(info)
		} else if isParticipant(p, target) {
			member = &info.Participants[i]
		}
	}
	if !canShare || member == nil {
		return nil, mautrix.MForbidden.WithMessage("WhatsApp must allow this number to share and the recipient must still be in the group")
	}
	return member, nil
}

func encodeGroupHistory(rows [][]byte) ([]byte, int64, error) {
	bundle := &waGroupHistory.GroupHistory{}
	for _, raw := range rows {
		var message waWeb.WebMessageInfo
		if err := proto.Unmarshal(raw, &message); err != nil {
			return nil, 0, err
		}
		bundle.Messages = append(bundle.Messages, &message)
	}
	encoded, err := proto.Marshal(bundle)
	if err != nil {
		return nil, 0, err
	}
	var out bytes.Buffer
	compress := zlib.NewWriter(&out)
	if _, err = compress.Write(encoded); err != nil {
		return nil, 0, err
	}
	if err = compress.Close(); err != nil {
		return nil, 0, err
	}
	return out.Bytes(), int64(bundle.Messages[0].GetMessageTimestamp()), nil
}

func (wa *WhatsAppClient) sendGroupHistory(ctx context.Context, sdk groupHistorySDK, group, recipient types.JID, uploaded whatsmeow.UploadResponse, oldest int64, count int, beforeSend func() error) error {
	metadata := &waE2E.MessageHistoryMetadata{
		HistoryReceivers: []string{recipient.String()}, MessageCount: proto.Int64(int64(count)),
		OldestMessageTimestampInBundle: proto.Int64(oldest), OldestMessageTimestampInWindow: proto.Int64(oldest),
	}
	secret := make([]byte, 32)
	if _, err := rand.Read(secret); err != nil {
		return err
	}
	stage := "prepare"
	_, err := sdk.SendGroupHistoryBundle(ctx, group, recipient, &waE2E.Message{
		MessageHistoryBundle: &waE2E.MessageHistoryBundle{
			Mimetype: proto.String("application/protobuf"), FileSHA256: uploaded.FileSHA256,
			FileEncSHA256: uploaded.FileEncSHA256, MediaKey: uploaded.MediaKey, DirectPath: proto.String(uploaded.DirectPath),
			MediaKeyTimestamp: proto.Int64(time.Now().Unix()), MessageHistoryMetadata: metadata,
		},
		MessageContextInfo: &waE2E.MessageContextInfo{MessageSecret: secret},
	}, func() error {
		if err := beforeSend(); err != nil {
			stage = "claim"
			return err
		}
		stage = "send"
		return nil
	})
	if err != nil {
		var responseError mautrix.RespError
		if errors.As(err, &responseError) {
			return responseError
		}
		wa.logGroupHistoryFailure(stage, err)
		return errWhatsAppRefused.WithMessage("WhatsApp did not confirm sending the group history")
	}
	_, err = sdk.SendMessage(ctx, group, &waE2E.Message{
		MessageHistoryNotice: &waE2E.MessageHistoryNotice{MessageHistoryMetadata: metadata},
	})
	if err != nil {
		wa.logGroupHistoryFailure("notice", err)
	}
	return nil
}

func (wa *WhatsAppClient) logGroupHistoryFailure(stage string, err error) {
	var iqErr *whatsmeow.IQError
	var providerCode int
	var reason string
	switch {
	case errors.Is(err, context.Canceled):
		reason = "cancelled"
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, whatsmeow.ErrIQTimedOut), errors.Is(err, whatsmeow.ErrMessageTimedOut):
		reason = "timeout"
	case errors.Is(err, whatsmeow.ErrNotConnected), errors.Is(err, whatsmeow.ErrNotLoggedIn):
		reason = "disconnected"
	case errors.As(err, &iqErr):
		reason, providerCode = "provider_query", iqErr.Code
	case errors.Is(err, whatsmeow.ErrServerReturnedError):
		reason = "provider_message"
		_, _ = fmt.Sscanf(err.Error(), "server returned error %d", &providerCode)
	case err.Error() == "could not encrypt group history for the recipient":
		reason = "no_encrypted_recipient_device"
	case err.Error() == "unexpected group history recipient device":
		reason = "unexpected_recipient_device"
	default:
		reason = "other"
		if stage == "upload" {
			if n, _ := fmt.Sscanf(err.Error(), "upload failed with status code %d", &providerCode); n == 1 {
				reason = "upload_http"
			}
		}
	}
	wa.Main.Bridge.Log.Warn().Str("stage", stage).Str("reason", reason).Int("provider_code", providerCode).
		Msg("WhatsApp group history operation failed")
}
