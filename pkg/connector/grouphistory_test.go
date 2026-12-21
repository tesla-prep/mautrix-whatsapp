package connector

import (
	"bytes"
	"compress/zlib"
	"context"
	"fmt"
	"io"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waGroupHistory"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"google.golang.org/protobuf/proto"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/wadb"
)

func TestGroupHistoryKeepsOnlyRecentMessagesForLoginAndGroup(t *testing.T) {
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
	history := wa.DB.GroupHistory
	base := time.Now().Truncate(time.Second)
	for i := 0; i < wadb.GroupHistoryLimit+2; i++ {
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
	rows, err := history.MessagesBefore(ctx, "one", "group", base, base.Add(10*time.Second))
	if err != nil || len(rows) != 8 || !bytes.Equal(rows[0], []byte{2}) || !bytes.Equal(rows[7], []byte{9}) {
		t.Fatalf("unexpected bounded history: %v, %v", rows, err)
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
	if err := history.Remove(ctx, "one", "group", "26"); err != nil {
		t.Fatal(err)
	}
	if err := history.Prune(ctx, base.Add(25*time.Second), base.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	rows, err = history.MessagesBefore(ctx, "one", "group", base, base.Add(time.Minute))
	if err != nil || len(rows) != 1 || !bytes.Equal(rows[0], []byte{25}) {
		t.Fatalf("unexpected history after prune and revoke: %v, %v", rows, err)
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
