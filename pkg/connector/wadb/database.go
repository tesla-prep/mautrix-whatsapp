package wadb

import (
	"github.com/rs/zerolog"
	"go.mau.fi/util/dbutil"
	"maunium.net/go/mautrix/bridgev2/networkid"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/wadb/cirqleupgrades"
	"go.mau.fi/mautrix-whatsapp/pkg/connector/wadb/upgrades"
)

type Database struct {
	*dbutil.Database
	Cirqle       *dbutil.Database
	Conversation *ConversationQuery
	Message      *MessageQuery
	PollOption   *PollOptionQuery
	MediaRequest *MediaRequestQuery
	HSNotif      *HistorySyncNotificationQuery
	AvatarCache  *AvatarCacheQuery
	GroupHistory *GroupHistoryQuery
}

func New(bridgeID networkid.BridgeID, db *dbutil.Database, log zerolog.Logger) *Database {
	cirqle := db.Child("cirqle_whatsapp_version", cirqleupgrades.Table, dbutil.ZeroLogger(log))
	db = db.Child("whatsapp_version", upgrades.Table, dbutil.ZeroLogger(log))
	return &Database{
		Database: db,
		Cirqle:   cirqle,
		GroupHistory: &GroupHistoryQuery{
			Database: cirqle,
			BridgeID: bridgeID,
		},
		Conversation: &ConversationQuery{
			BridgeID: bridgeID,
			QueryHelper: dbutil.MakeQueryHelper(db, func(_ *dbutil.QueryHelper[*Conversation]) *Conversation {
				return &Conversation{}
			}),
		},
		Message: &MessageQuery{
			BridgeID: bridgeID,
			Database: db,
		},
		PollOption: &PollOptionQuery{
			BridgeID: bridgeID,
			Database: db,
		},
		MediaRequest: &MediaRequestQuery{
			BridgeID: bridgeID,
			QueryHelper: dbutil.MakeQueryHelper(db, func(_ *dbutil.QueryHelper[*MediaRequest]) *MediaRequest {
				return &MediaRequest{}
			}),
		},
		HSNotif: &HistorySyncNotificationQuery{
			BridgeID: bridgeID,
			Database: db,
		},
		AvatarCache: &AvatarCacheQuery{
			QueryHelper: dbutil.MakeQueryHelper(db, func(_ *dbutil.QueryHelper[*AvatarCacheEntry]) *AvatarCacheEntry {
				return &AvatarCacheEntry{}
			}),
		},
	}
}
