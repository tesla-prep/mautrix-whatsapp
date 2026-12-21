package wadb

import (
	"context"
	"slices"
	"time"

	"go.mau.fi/util/dbutil"
	"maunium.net/go/mautrix/bridgev2/networkid"
)

const (
	GroupHistoryLimit    = 25
	groupHistoryRetained = 100
)

type GroupHistoryQuery struct {
	*dbutil.Database
	BridgeID networkid.BridgeID
}

func (q *GroupHistoryQuery) Save(ctx context.Context, login networkid.UserLoginID, group, sender, messageID string, sent time.Time, payload []byte) error {
	return q.DoTxn(ctx, nil, func(ctx context.Context) error {
		_, err := q.Exec(ctx, `
			INSERT INTO whatsapp_group_history_message
				(bridge_id, user_login_id, group_jid, sender_jid, message_id, sent_ms, payload)
			VALUES ($1, $2, $3, $4, $5, $6, $7)
			ON CONFLICT (bridge_id, user_login_id, group_jid, sender_jid, message_id) DO NOTHING
		`, q.BridgeID, login, group, sender, messageID, sent.UnixMilli(), payload)
		if err != nil {
			return err
		}
		_, err = q.Exec(ctx, `
			DELETE FROM whatsapp_group_history_message
			WHERE bridge_id=$1 AND user_login_id=$2 AND group_jid=$3
			  AND (sender_jid, message_id) NOT IN (
				SELECT sender_jid, message_id FROM whatsapp_group_history_message
				WHERE bridge_id=$1 AND user_login_id=$2 AND group_jid=$3
				ORDER BY sent_ms DESC, sender_jid DESC, message_id DESC LIMIT $4
			  )
		`, q.BridgeID, login, group, groupHistoryRetained)
		return err
	})
}

func (q *GroupHistoryQuery) Remove(ctx context.Context, login networkid.UserLoginID, group, messageID string) error {
	_, err := q.Exec(ctx, `
		DELETE FROM whatsapp_group_history_message
		WHERE bridge_id=$1 AND user_login_id=$2 AND group_jid=$3 AND message_id=$4
	`, q.BridgeID, login, group, messageID)
	return err
}

func (q *GroupHistoryQuery) MessagesBefore(ctx context.Context, login networkid.UserLoginID, group string, since, before time.Time) ([][]byte, error) {
	rows, err := q.Query(ctx, `
		SELECT payload FROM whatsapp_group_history_message
		WHERE bridge_id=$1 AND user_login_id=$2 AND group_jid=$3 AND sent_ms >= $4 AND sent_ms < $5
		ORDER BY sent_ms DESC, sender_jid DESC, message_id DESC LIMIT $6
	`, q.BridgeID, login, group, since.UnixMilli(), before.UnixMilli(), GroupHistoryLimit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result [][]byte
	for rows.Next() {
		var data []byte
		if err := rows.Scan(&data); err != nil {
			return nil, err
		}
		result = append(result, data)
	}
	slices.Reverse(result)
	return result, rows.Err()
}

func (q *GroupHistoryQuery) Join(ctx context.Context, login networkid.UserLoginID, group, member string, joined time.Time) error {
	_, err := q.Exec(ctx, `
		INSERT INTO whatsapp_group_history_join (bridge_id, user_login_id, group_jid, participant_jid, joined_ms)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (bridge_id, user_login_id, group_jid, participant_jid) DO UPDATE
		SET joined_ms=excluded.joined_ms, claimed=FALSE
		WHERE whatsapp_group_history_join.joined_ms < excluded.joined_ms
	`, q.BridgeID, login, group, member, joined.UnixMilli())
	return err
}

func (q *GroupHistoryQuery) Leave(ctx context.Context, login networkid.UserLoginID, group, member string, left time.Time) error {
	_, err := q.Exec(ctx, `
		DELETE FROM whatsapp_group_history_join
		WHERE bridge_id=$1 AND user_login_id=$2 AND group_jid=$3 AND participant_jid=$4 AND joined_ms <= $5
	`, q.BridgeID, login, group, member, left.UnixMilli())
	return err
}

func (q *GroupHistoryQuery) Claim(ctx context.Context, login networkid.UserLoginID, group, member string, joined time.Time) (bool, error) {
	res, err := q.Exec(ctx, `
		UPDATE whatsapp_group_history_join SET claimed=TRUE
		WHERE bridge_id=$1 AND user_login_id=$2 AND group_jid=$3 AND participant_jid=$4 AND joined_ms=$5 AND claimed=FALSE
	`, q.BridgeID, login, group, member, joined.UnixMilli())
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n == 1, err
}

func (q *GroupHistoryQuery) PendingJoin(ctx context.Context, login networkid.UserLoginID, group string, members [3]string, joined time.Time) (string, error) {
	var member string
	err := q.QueryRow(ctx, `
		SELECT CASE WHEN MAX(CASE WHEN claimed THEN 1 ELSE 0 END) = 1 THEN ''
		            ELSE COALESCE(MIN(participant_jid), '') END
		FROM whatsapp_group_history_join
		WHERE bridge_id=$1 AND user_login_id=$2 AND group_jid=$3 AND joined_ms=$4
		  AND participant_jid IN ($5, $6, $7)
	`, q.BridgeID, login, group, joined.UnixMilli(), members[0], members[1], members[2]).Scan(&member)
	return member, err
}

func (q *GroupHistoryQuery) RemoveGroup(ctx context.Context, login networkid.UserLoginID, group string) error {
	return q.DoTxn(ctx, nil, func(ctx context.Context) error {
		if _, err := q.Exec(ctx, `DELETE FROM whatsapp_group_history_message WHERE bridge_id=$1 AND user_login_id=$2 AND group_jid=$3`, q.BridgeID, login, group); err != nil {
			return err
		}
		_, err := q.Exec(ctx, `DELETE FROM whatsapp_group_history_join WHERE bridge_id=$1 AND user_login_id=$2 AND group_jid=$3`, q.BridgeID, login, group)
		return err
	})
}

func (q *GroupHistoryQuery) Prune(ctx context.Context, messageCutoff, joinCutoff time.Time) error {
	if _, err := q.Exec(ctx, `DELETE FROM whatsapp_group_history_message WHERE bridge_id=$1 AND sent_ms < $2`, q.BridgeID, messageCutoff.UnixMilli()); err != nil {
		return err
	}
	_, err := q.Exec(ctx, `DELETE FROM whatsapp_group_history_join WHERE bridge_id=$1 AND joined_ms < $2`, q.BridgeID, joinCutoff.UnixMilli())
	return err
}
