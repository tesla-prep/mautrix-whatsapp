# CIRQLE fork

CIRQLE's patches on top of mautrix-whatsapp, kept on the `cirqle` branch
(based on the release tag we run). The image is built by
`.github/workflows/cirqle-image.yml` as `ghcr.io/tesla-prep/mautrix-whatsapp:cirqle-<sha>`
and deployed from `cirqle-agents/deploy/team-messenger/prod/compose.yaml`.

## Patches

- WhatsApp channels can be created: group type `channel` in the provisioning
  API (`POST /_matrix/provision/v3/create_group/channel` with `name`, optional
  `topic`) and the `create-channel <name>` command. Accepts the channel terms
  (notice 20601217) and uses the create queries WhatsApp Web sends today
  (whatsmeow's older one is refused), falling back to whatsmeow's.
- `delete-channel` in a channel room deletes the channel (owner only).
- Photos, videos, audio and files sent to a channel room are uploaded as
  channel media (unencrypted, with the upload's media handle).
- Reactions to channel messages are sent with the message's server ID.
- In channels the login administers, every Matrix user in the room may post
  (power level 0), so relayed staff can write there.
- In groups, WhatsApp admins (power level 50 and up, so the account when it
  administers the group) may change Matrix power levels. The relay bot uses it to
  give staff the kick level, so Element's «Remove from room» works for relayed
  staff; the bridge carries a relayed kick out through the relay login.
- Matrix power level changes for people who are not on WhatsApp (staff) are
  accepted quietly instead of answered with "this bridge does not support
  changing group power levels"; changes for WhatsApp members still are.
- A login that knows no name for a contact (its own number, for one) no longer
  renames the contact's ghost to the bare number. Several of our numbers share
  each ghost, so every contact search used to flip a chat's name between the
  name and the number.
- Group admins are made and dismissed through the provisioning API (CIRQLE
  Messenger's «Make group admin» / «Dismiss as admin», sent by the relay bot):
  `POST /_matrix/provision/v3/cirqle/group_admin?user_id=<owner>&login_id=<login>`
  with `{"room_id": "!…", "participant": "@whatsapp_…", "admin": true}`. The
  bridge asks WhatsApp who is in the group, refuses what WhatsApp would (400: not
  a group, not a member, the number itself, dismissing the creator; 403: the
  number is not in the group or not an admin), promotes or demotes, and updates
  the room's power levels at once; 502 is WhatsApp's refusal, 504 no answer.
  Matrix power levels can't do it: an admin (50) can't lower another admin.
- A group's or community's invite link comes through the provisioning API (CIRQLE
  Messenger's «Invite to group via link», sent by the relay bot):
  `POST /_matrix/provision/v3/cirqle/invite_link?user_id=<owner>&login_id=<login>`
  with `{"room_id": "!…", "reset": false}` answers `{"link": "https://chat.whatsapp.com/…"}`
  as that login (`GetGroupInviteLink`); `reset` revokes the old link first. The
  link is the answer to this request: the `invite-link` command answers with a
  message that doesn't say which command it answers. Refusals: 400 not a group or
  community; 403 the number is not connected, not in the group, or WhatsApp lets
  only admins get the link; 502 WhatsApp's other refusals; 504 no answer. The
  patch's own log line has the group and whether it was a reset, not the link;
  whatsmeow's debug traffic log (`logging.min_level: debug`) still holds
  WhatsApp's answer with the invite code.
- Channels the login owns, administers or follows get rooms: after an initial delay of 2–17 minutes
  and then every four hours by default (±15 minutes), the bridge lists the subscribed channels
  (`GetSubscribedNewsletters`, at most 100), resyncs each one (name, avatar, the
  login's role) and fetches the posts newer than the room's last one (at most 50,
  so a new room starts with the latest 50). Posts that arrive as messages are
  bridged as before; older posts are not backfilled. WhatsApp's subscribed list
  can come back empty, so the sync also takes every channel in the login's
  chat settings (app state, owned channels included) and every channel it
  already has a portal for, asks WhatsApp for each one's role, and skips the
  ones the login no longer follows.
- `com.beeper.delete_chat` with `"com.cirqle.keep_on_phone": true` (CIRQLE
  Messenger's «Leave group», sent by the relay bot as the account) leaves the
  group like WhatsApp's «Exit group» and keeps the chat on the phone; the bridge
  still deletes the portal, so the room closes for everyone in Matrix.
- Every login gets its personal filtering space as soon as it connects, not
  when its first chat gets a room. CIRQLE Messenger lists numbers by their
  spaces, so a number connected in Directory with no chats bridged yet was
  missing from the number picker, and the relay bot had nowhere to add its
  readers or the number's state.

## Connection settings

Under `network`, `login_proxies` maps quoted login IDs (digits) or owner Matrix
IDs to HTTP, HTTPS or SOCKS5 URLs. A phone number wins over the owner.
QR pairing only knows the owner. Unmapped logins use `get_proxy_url`, then
the static `proxy` if no provider is configured, otherwise the normal direct
route when neither is configured. A configured route failure stops that
attempt. Keep credentials outside Git and restrict config access to the
service owner. `proxy_only_login` explicitly allows direct authenticated
connections. The first client uses its selected proxy to check the web
version. If it connects directly, the check uses the first non-empty
`login_proxies` entry in lexicographic key order. This does not change
the client's own route.

Set `network.bridge_proxy` to an independent URL or `login:<digits>` to
override this selection for the shared WhatsApp version check.
To route TCP, UDP and DNS through
the Linux container tunnel, see [WhatsApp routing and diagnostics](WHATSAPP-SESSION-GUARDS.md).
Tunnel mode has stricter validation and requires the optional deployment overlay.

Phone-code pairing uses the configured browser and OS where supported.
Unrecognised values fall back to Chrome and Linux for this protocol step.
Set `newsletter_sync_interval` to a duration such as `4h` and list quoted
login IDs in `newsletter_sync_disabled` to skip periodic channel refresh.
Live channel events still arrive.

## WhatsApp connection diagnostics

The bridge adds `whatsapp_connection_event` to its existing database on
startup (CIRQLE schema v1 in `cirqle_whatsapp_version`, separate from
upstream's `whatsapp_version`). Events also appear in the `wa_journal`
component of the structured logs under `incident`. The journal survives a
relink and has no automatic expiry. Restrict access to the database and logs.
The first 16 hex digits of SHA-256 of the login ID (digits without `+`)
identify an account for correlation. This value is pseudonymous. The session
reference also incorporates the companion device number and login time.

To inspect the latest events, open the bridge database with SQLite in
read-only mode and run the following query.

```sql
SELECT datetime(occurred_ms / 1000.0, 'unixepoch') AS utc,
       account_ref, session_ref, event_type,
       json_extract(details, '$.code') AS code,
       json_extract(details, '$.on_connect') AS on_connect,
       json_extract(details, '$.reachout_until_ms') AS restricted_until_ms,
       json_extract(details, '$.last_send.outcome') AS last_send
FROM whatsapp_connection_event
ORDER BY rowid DESC LIMIT 30;
```

* A `device_removed` event means WhatsApp revoked a running session.
  Code 401 with `on_connect=true` becomes `wa-login-rejected`. A running
  session removed with 401 reports `wa-logged-out`. The bridge saves the
  phase and reason across restarts. An active reachout restriction includes
  `enforcement_type` when supplied and an expiry in bridge state.
  Neither establishes why the session was revoked. Look for an explicit
  `temporary_ban` or `reachout_timelock` event in the same session.
* `before` and `after` describe the observed connection transitions.
  `phone_offline_warning` is the bridge's estimate from the last phone signal.
  A `connected` event records a successful connection, including startup.
* The JSON details use Unix milliseconds. A failure snapshot may include
  the last Matrix message attempt observed by this client in memory. An ACK
  confirms server acceptance. Delivery and read times require matching
  receipts. In groups these may come from just one member. Missing fields
  mean evidence was unavailable at capture. `prior_history` checks for
  strictly earlier rows in the same portal using the server timestamp.
  Messages within the same second may be indistinguishable.
* The writer runs asynchronously. A full queue or database failure falls
  back to logging only. An abrupt shutdown may lose pending entries.

## Updating to a new upstream release

```sh
git fetch upstream --tags
git rebase --onto vX.Y.Z <old tag> cirqle
```

## Group message history (VLA-2268)

Staff share recent, pre-join WhatsApp messages with one newcomer after an
invite-link join. The recipient gets WhatsApp's native group history, not a DM,
file, replay of ordinary group messages, or change to Matrix history visibility.

| Record in `bridge.db` | Key | Data and owner |
| --- | --- | --- |
| Recent shareable group message | Bridge, WhatsApp login, group, sender, message ID | Original WhatsApp message and timestamp, kept by the bridge for that login. Index by login, group and message time. |
| Invite-link join | Bridge, WhatsApp login, group, participant | WhatsApp join timestamp and one-time share state. The bridge records observed invite-link joins and removes eligibility on leave, expiry or a confirmed share. |

Both tables belong to the login and use the separate `cirqle_whatsapp_version`
migrations. No data is imported from Matrix or previous backups. Each login sees
only what it observed for its own WhatsApp group. Keep the latest 100 eligible
records per login and group for up to 14 days, with hourly cleanup. Share at
most 25 from before the recipient joined.
Remove a record on an observed edit or revoke and clear history when the login
leaves the group or is removed. Do not store
disappearing or view-once content, private and channel messages, media bytes as
separate files, quotes whose original lifetime is unknown, or chat content in
logs. Existing backups have their own retention.

Element sends an explicit confirmation for the group and selected recipient
through the same relay-bot authorization pattern as invite links. The bridge
rechecks eligibility, including the WhatsApp login's authority to share and the
recipient's current membership. It selects only eligible messages from before
the observed join (valid for 24 hours) and uses recipient-scoped delivery in the
WhatsApp SDK. If eligibility or delivery scope cannot be verified, do not send.
Claim the observed join after the upload and recipient preparation, just
before handing the addressed message to the socket. This allows another
attempt after an upload or preparation failure but prevents a second send when
the first send's outcome is ambiguous. The browser and relay bot never read
the stored originals. Group-history failure logs include only the stage, a
fixed reason, and a numeric error code when available.

`build.sh` applies a narrow patch to a temporary copy of the pinned whatsmeow:
group-history media support from [whatsmeow#1373], the provider's group setting,
and the recipient-scoped send pattern from [WazzapClients] and [Baileys]. The
patch exposes only the group-history bundle operation, not a general targeted
group send.
Ordinary `go build` without the patched SDK leaves history capture and sending
unavailable. `sh ./with-whatsmeow.sh go test -tags goolm ./pkg/connector/... go.mau.fi/whatsmeow`
exercises the same SDK as the CIRQLE build. Confirm delivery and visibility on
an actual WhatsApp recipient before release.

An older image can open schema v2 but does not run expiry cleanup. To roll back
to v1, stop the bridge, take and verify the usual database backup, and confirm
that `SELECT version FROM cirqle_whatsapp_version;` returns exactly one row
with `2`. Run the following in a SQL client that aborts on error (for example
`sqlite3 -bail`), then start the old bridge. It deletes the retained history and
join state, not the upstream WhatsApp tables or the v1 connection journal.

```sql
BEGIN;
DROP TABLE whatsapp_group_history_join;
DROP TABLE whatsapp_group_history_message;
UPDATE cirqle_whatsapp_version SET version = 1, compat = 1;
COMMIT;
```

Upgrading again recreates the empty tables; history and joins are not rebuilt
retroactively.

[whatsmeow#1373]: https://github.com/tulir/whatsmeow/pull/1373
[WazzapClients]: https://github.com/Chomosuke9/WazzapClients/blob/v0.60.0/patches/hypermeow.patch
[Baileys]: https://github.com/WhiskeySockets/Baileys/pull/3033
