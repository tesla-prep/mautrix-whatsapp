-- v2 (compatible with v1+): Retain a bounded history for sharing with WhatsApp invite-link newcomers

CREATE TABLE whatsapp_group_history_message (
    bridge_id     TEXT   NOT NULL,
    user_login_id TEXT   NOT NULL,
    group_jid     TEXT   NOT NULL,
    sender_jid    TEXT   NOT NULL,
    message_id    TEXT   NOT NULL,
    sent_ms       BIGINT NOT NULL,
    payload       BYTEA  NOT NULL,
    PRIMARY KEY (bridge_id, user_login_id, group_jid, sender_jid, message_id),
    FOREIGN KEY (bridge_id, user_login_id) REFERENCES user_login (bridge_id, id)
        ON DELETE CASCADE ON UPDATE CASCADE
);

CREATE INDEX whatsapp_group_history_group_time_idx
    ON whatsapp_group_history_message (bridge_id, user_login_id, group_jid, sent_ms DESC);
CREATE INDEX whatsapp_group_history_expiry_idx
    ON whatsapp_group_history_message (bridge_id, sent_ms);

CREATE TABLE whatsapp_group_history_join (
    bridge_id       TEXT    NOT NULL,
    user_login_id   TEXT    NOT NULL,
    group_jid       TEXT    NOT NULL,
    participant_jid TEXT    NOT NULL,
    joined_ms       BIGINT  NOT NULL,
    claimed         BOOLEAN NOT NULL DEFAULT FALSE,
    PRIMARY KEY (bridge_id, user_login_id, group_jid, participant_jid),
    FOREIGN KEY (bridge_id, user_login_id) REFERENCES user_login (bridge_id, id)
        ON DELETE CASCADE ON UPDATE CASCADE
);

CREATE INDEX whatsapp_group_history_join_expiry_idx
    ON whatsapp_group_history_join (bridge_id, joined_ms);
