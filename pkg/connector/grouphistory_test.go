package connector

import (
	"bytes"
	"compress/zlib"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waGroupHistory"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/proto"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/wadb"
)

func newGroupHistoryTestConnector(t *testing.T) *WhatsAppConnector {
	t.Helper()
	wa, raw := newJournalTestConnector(t)
	ctx := context.Background()
	if _, err := raw.Exec(ctx, `INSERT INTO "user" (bridge_id,mxid) VALUES ('wa','@qa:example.org')`); err != nil {
		t.Fatal(err)
	}
	if _, err := raw.Exec(ctx, `
		INSERT INTO user_login (bridge_id,user_mxid,id,remote_name,metadata)
		VALUES ('wa','@qa:example.org','one','QA','{}'), ('wa','@qa:example.org','two','QA 2','{}')
	`); err != nil {
		t.Fatal(err)
	}
	return wa
}

func TestGroupHistoryKeepsOnlyRecentMessagesForLoginAndGroup(t *testing.T) {
	wa := newGroupHistoryTestConnector(t)
	ctx := context.Background()
	history := wa.DB.GroupHistory
	base := time.Now().Truncate(time.Second)
	for i := 0; i < 102; i++ {
		if err := history.Save(ctx, "one", "group", "sender", fmt.Sprint(i), base.Add(time.Duration(i)*time.Second), []byte{byte(i)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := history.Save(ctx, "two", "group", "sender", "other", base, []byte("other number")); err != nil {
		t.Fatal(err)
	}
	if err := history.Save(ctx, "one", "other", "sender", "other", base, []byte("other group")); err != nil {
		t.Fatal(err)
	}
	rows, err := history.MessagesBefore(ctx, "one", "group", base, base.Add(40*time.Second))
	if err != nil || len(rows) != wadb.GroupHistoryLimit || !bytes.Equal(rows[0], []byte{15}) || !bytes.Equal(rows[24], []byte{39}) {
		t.Fatalf("unexpected bounded history before join: %v, %v", rows, err)
	}
	rows, err = history.MessagesBefore(ctx, "one", "group", base, base.Add(2*time.Second))
	if err != nil || len(rows) != 0 {
		t.Fatalf("unexpected history beyond retention limit: %v, %v", rows, err)
	}
	for _, marker := range []string{"member", "other-member"} {
		if err := history.Join(ctx, "one", "group", marker, base); err != nil {
			t.Fatal(err)
		}
	}
	if ok, err := history.Claim(ctx, "two", "group", "member", base); ok || err != nil {
		t.Fatalf("cross-login claim: %t, %v", ok, err)
	}
	if ok, err := history.Claim(ctx, "one", "group", "member", base.Add(time.Second)); ok || err != nil {
		t.Fatalf("wrong join claim: %t, %v", ok, err)
	}
	if ok, err := history.Claim(ctx, "one", "group", "member", base); !ok || err != nil {
		t.Fatalf("first claim: %t, %v", ok, err)
	}
	if err := history.Join(ctx, "one", "group", "member", base); err != nil {
		t.Fatal(err)
	}
	if ok, err := history.Claim(ctx, "one", "group", "member", base); ok || err != nil {
		t.Fatalf("duplicate claim after replayed join: %t, %v", ok, err)
	}
	if err := history.Leave(ctx, "one", "group", "other-member", base.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if ok, err := history.Claim(ctx, "one", "group", "other-member", base); ok || err != nil {
		t.Fatalf("former member claim: %t, %v", ok, err)
	}
	if err := history.Remove(ctx, "one", "group", "101"); err != nil {
		t.Fatal(err)
	}
	if err := history.Prune(ctx, base.Add(100*time.Second), base.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	rows, err = history.MessagesBefore(ctx, "one", "group", base, base.Add(2*time.Minute))
	if err != nil || len(rows) != 1 || !bytes.Equal(rows[0], []byte{100}) {
		t.Fatalf("unexpected history after prune and revoke: %v, %v", rows, err)
	}
}

type groupHistoryTestSDK struct {
	info            types.GroupInfo
	uploadErr       error
	prepareErr      error
	noticeErr       error
	uploads         int
	notices         int
	targets         []types.JID
	historyReceiver []string
}

func (s *groupHistoryTestSDK) GetGroupInfo(context.Context, types.JID) (*types.GroupInfo, error) {
	return &s.info, nil
}

func (*groupHistoryTestSDK) GroupHistoryAllowsMembers(*types.GroupInfo) bool { return false }

func (s *groupHistoryTestSDK) UploadGroupHistory(context.Context, []byte) (whatsmeow.UploadResponse, error) {
	s.uploads++
	return whatsmeow.UploadResponse{}, s.uploadErr
}

func (s *groupHistoryTestSDK) SendGroupHistoryBundle(_ context.Context, _ types.JID, to types.JID, message *waE2E.Message, beforeSend func() error) (whatsmeow.SendResponse, error) {
	if s.prepareErr != nil {
		return whatsmeow.SendResponse{}, s.prepareErr
	}
	if err := beforeSend(); err != nil {
		return whatsmeow.SendResponse{}, err
	}
	s.targets = append(s.targets, to)
	s.historyReceiver = message.GetMessageHistoryBundle().GetMessageHistoryMetadata().GetHistoryReceivers()
	return whatsmeow.SendResponse{}, nil
}

func (s *groupHistoryTestSDK) SendMessage(_ context.Context, _ types.JID, notice *waE2E.Message, _ ...whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error) {
	if notice.GetMessageHistoryNotice() != nil && notice.GetMessageHistoryBundle() == nil {
		s.notices++
	}
	return whatsmeow.SendResponse{}, s.noticeErr
}

func TestShareGroupHistoryChecksEligibilityAndClaimsAfterUpload(t *testing.T) {
	wa := newGroupHistoryTestConnector(t)
	ctx := context.Background()
	own := types.NewJID("100", types.HiddenUserServer)
	target := types.NewJID("200", types.HiddenUserServer)
	bystander := types.NewJID("300", types.HiddenUserServer)
	group := types.NewJID("400", types.GroupServer)
	client := &WhatsAppClient{
		Main: wa, JID: own, LID: own,
		UserLogin: &bridgev2.UserLogin{UserLogin: &database.UserLogin{ID: "one"}},
	}
	now := time.Now().Truncate(time.Second)
	joinedAt := now.Add(-time.Minute)
	if err := wa.DB.GroupHistory.Join(ctx, "one", group.String(), target.String(), joinedAt); err != nil {
		t.Fatal(err)
	}
	admin := types.GroupParticipant{JID: own, IsAdmin: true}
	member := types.GroupParticipant{JID: target}
	for _, tc := range []struct {
		name         string
		participants []types.GroupParticipant
		want         error
	}{
		{"departed member", []types.GroupParticipant{admin, {JID: bystander}}, mautrix.MForbidden},
		{"number lacks permission", []types.GroupParticipant{{JID: own}, member}, mautrix.MForbidden},
		{"no recent originals", []types.GroupParticipant{admin, member}, mautrix.MNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sdk := &groupHistoryTestSDK{info: types.GroupInfo{Participants: tc.participants}}
			err := client.shareGroupHistoryForJoin(ctx, sdk, group, target, now, joinedAt)
			if !errors.Is(err, tc.want) || sdk.uploads != 0 || len(sdk.targets) != 0 || sdk.notices != 0 {
				t.Fatalf("unexpected share: %v, uploads=%d, targets=%v, notices=%d", err, sdk.uploads, sdk.targets, sdk.notices)
			}
		})
	}
	payload, err := proto.Marshal(&waWeb.WebMessageInfo{
		Key:              &waCommon.MessageKey{RemoteJID: proto.String(group.String()), ID: proto.String("test-message")},
		Message:          &waE2E.Message{Conversation: proto.String("test message")},
		MessageTimestamp: proto.Uint64(uint64(joinedAt.Unix() - 1)),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := wa.DB.GroupHistory.Save(ctx, "one", group.String(), own.String(), "test-message", joinedAt.Add(-time.Second), payload); err != nil {
		t.Fatal(err)
	}
	sdk := &groupHistoryTestSDK{
		info:      types.GroupInfo{Participants: []types.GroupParticipant{admin, member, {JID: bystander}}},
		uploadErr: errors.New("upload failed"),
		noticeErr: errors.New("notice failed"),
	}
	uploadFailure := client.shareGroupHistoryForJoin(ctx, sdk, group, target, now, joinedAt)
	var responseError mautrix.RespError
	if !errors.As(uploadFailure, &responseError) || responseError.StatusCode != http.StatusBadGateway ||
		sdk.uploads != 1 || len(sdk.targets) != 0 || sdk.notices != 0 {
		t.Fatalf("unexpected outcome on upload failure: %v, uploads=%d, targets=%v, notices=%d", uploadFailure, sdk.uploads, sdk.targets, sdk.notices)
	}
	sdk.uploadErr = nil
	sdk.prepareErr = errors.New("could not encrypt group history for the recipient")
	prepareFailure := client.shareGroupHistoryForJoin(ctx, sdk, group, target, now, joinedAt)
	if !errors.As(prepareFailure, &responseError) || responseError.StatusCode != http.StatusBadGateway ||
		sdk.uploads != 2 || len(sdk.targets) != 0 || sdk.notices != 0 {
		t.Fatalf("unexpected outcome on preparation failure: %v, uploads=%d, targets=%v, notices=%d", prepareFailure, sdk.uploads, sdk.targets, sdk.notices)
	}
	sdk.prepareErr = nil
	if err := client.shareGroupHistoryForJoin(ctx, sdk, group, target, now, joinedAt); err != nil {
		t.Fatalf("retry after pre-send failures: %v", err)
	}
	if sdk.uploads != 3 || len(sdk.targets) != 1 || sdk.targets[0] != target || sdk.notices != 1 ||
		len(sdk.historyReceiver) != 1 || sdk.historyReceiver[0] != target.String() {
		t.Fatalf("unexpected delivery: uploads=%d, targets=%v, receivers=%v, notices=%d", sdk.uploads, sdk.targets, sdk.historyReceiver, sdk.notices)
	}
	if err := client.shareGroupHistoryForJoin(ctx, sdk, group, target, now, joinedAt); !errors.Is(err, mautrix.MForbidden) ||
		sdk.uploads != 3 || len(sdk.targets) != 1 {
		t.Fatalf("unexpected duplicate share: %v, uploads=%d, targets=%v", err, sdk.uploads, sdk.targets)
	}
}

func TestGroupHistoryBundlePreservesOriginalAuthorAndTime(t *testing.T) {
	sender := "1001@lid"
	original := &waWeb.WebMessageInfo{
		Key:         &waCommon.MessageKey{RemoteJID: proto.String("100@g.us"), Participant: &sender, ID: proto.String("qa-1")},
		Participant: &sender, MessageTimestamp: proto.Uint64(1700000000),
		Message: &waE2E.Message{Conversation: proto.String("qa synthetic message")},
	}
	raw, err := proto.Marshal(original)
	if err != nil {
		t.Fatal(err)
	}
	packed, oldest, err := encodeGroupHistory([][]byte{raw})
	if err != nil || oldest != int64(original.GetMessageTimestamp()) {
		t.Fatalf("encode history: %d, %v", oldest, err)
	}
	reader, err := zlib.NewReader(bytes.NewReader(packed))
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	decoded, err := io.ReadAll(reader)
	if err != nil {
		t.Fatal(err)
	}
	var bundle waGroupHistory.GroupHistory
	if err = proto.Unmarshal(decoded, &bundle); err != nil || len(bundle.Messages) != 1 || !proto.Equal(original, bundle.Messages[0]) {
		t.Fatalf("unexpected round trip: %v", err)
	}
}

func TestGroupHistoryExcludesRestrictedContent(t *testing.T) {
	text := &waE2E.Message{Conversation: proto.String("qa")}
	if !groupHistoryEligible(text) {
		t.Fatal("normal text should be eligible")
	}
	for _, message := range []*waE2E.Message{
		{EphemeralMessage: &waE2E.FutureProofMessage{Message: text}},
		{ViewOnceMessageV2: &waE2E.FutureProofMessage{Message: text}},
		{ImageMessage: &waE2E.ImageMessage{ViewOnce: proto.Bool(true)}},
		{ExtendedTextMessage: &waE2E.ExtendedTextMessage{ContextInfo: &waE2E.ContextInfo{Expiration: proto.Uint32(60)}}},
		{ExtendedTextMessage: &waE2E.ExtendedTextMessage{ContextInfo: &waE2E.ContextInfo{QuotedMessage: text}}},
		{LiveLocationMessage: &waE2E.LiveLocationMessage{}},
	} {
		if groupHistoryEligible(message) {
			t.Fatal("restricted content is eligible")
		}
	}
}
