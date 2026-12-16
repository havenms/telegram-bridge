// mautrix-telegram - A Matrix-Telegram puppeting bridge.
// Copyright (C) 2026 CommSync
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

// CommSync: the changes that CommSync needs in this bridge.
//
// CommSync reads each Telegram account of a person through this bridge. It
// gives every login its own Matrix user, reads the portal rooms of that user,
// and sends as that user. Five rules make that safe:
//
//   - Every portal has a receiver (bridge.split_portals). Two people in the
//     same Telegram group then never share a Matrix room.
//   - One Telegram account belongs to one Matrix user. A second sign-in from
//     another user is refused with LOGIN_IN_USE, and the new Telegram
//     session of that sign-in is signed out. Upstream takes the login away
//     from the first user instead (DeleteOnConflict).
//   - Broadcast channels and forums are not bridged. CommSync shows
//     conversations, not news feeds or communities. Large supergroups stop
//     at network.max_member_count, which the config sets.
//   - The bridge reports the result of every send (message_status_events),
//     and keeps the portals of a login after a logout, so the send check
//     below can still answer.
//   - Two provisioning routes: a direct-chat route that takes only a
//     Telegram user ID, and a read-only send check.
//   - No missed message after any gap. Telegram's update state (pts, qts,
//     and the pts of each channel) is the watermark of a login, kept in the
//     bridge database by the updates manager. It moves only after the
//     handler returns, and the config runs each event in line
//     (bridge.portal_event_buffer: 0), so the message is in the room first.
//     Every start and every new session asks for the difference
//     (updates.getDifference, then updates.getChannelDifference per
//     channel). A login also asks once every 30 minutes (the safety timer
//     below), even when updates keep coming.

import (
	"context"
	"errors"
	"net/http"
	"regexp"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/util/exhttp"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/bridgeconfig"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/matrix"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-telegram/pkg/gotd/tg"
)

const (
	// CommSyncDirectPath opens (or finds) the private chat with one
	// Telegram user. It takes a Telegram user ID only, never a username or
	// a phone number: CommSync resolves those first, and the send goes to
	// the ID that the person picked.
	CommSyncDirectPath = "POST /v3/commsync/direct/{identifier}"
	// CommSyncMessagePath is the provisioning route of the send check.
	CommSyncMessagePath = "GET /v3/commsync/message"
)

// ErrLoginInUse is CommSync's answer when the Telegram account is already
// signed in on another Matrix user.
var ErrLoginInUse = bridgev2.RespError{
	ErrCode:    "FI.MAU.TELEGRAM.LOGIN_IN_USE",
	Err:        "This Telegram account is already signed in on another user.",
	StatusCode: http.StatusConflict,
}

// errCommSyncSkippedChat is the reason a broadcast channel or a forum gets
// no portal.
var errCommSyncSkippedChat = errors.New("CommSync does not bridge broadcast channels or forums")

// commSyncUserID is a Telegram user ID: a positive integer with no sign and
// no leading zero.
var commSyncUserID = regexp.MustCompile(`^[1-9][0-9]{0,18}$`)

// commSyncInit applies the forced settings. It runs in Init, before any
// connector starts and before any portal exists.
func commSyncInit(bridge *bridgev2.Bridge) {
	if mx, ok := bridge.Matrix.(*matrix.Connector); ok && forceMessageStatusEvents(mx.Config) {
		bridge.Log.Warn().Msg("matrix.message_status_events was false; the bridge sets it to true, because CommSync reads the status of every send")
	}
	// The send check reads the message table after a session loss, so that
	// logout must keep the portals and their messages.
	if forceKeepOnBadCredentials(bridge.Config) {
		bridge.Log.Warn().Msg("bridge.cleanup_on_logout.bad_credentials had an action; the bridge sets it to nothing, because CommSync reads the message table after a session loss")
	}
	if forceSplitPortals(bridge.Config) {
		bridge.Log.Warn().Msg("bridge.split_portals was false; the bridge sets it to true, because every CommSync line reads only its own rooms")
	}
}

// commSyncStart adds the two provisioning routes.
func commSyncStart(bridge *bridgev2.Bridge) {
	mx, ok := bridge.Matrix.(*matrix.Connector)
	if !ok || mx.Provisioning == nil || mx.Provisioning.Router == nil {
		return
	}
	mx.Provisioning.Router.HandleFunc(CommSyncDirectPath, handleCommSyncDirect(mx.Provisioning.PostCreateDM))
	mx.Provisioning.Router.HandleFunc(CommSyncMessagePath, handleCommSyncMessage(mx.Provisioning, bridgeMessageStore{db: bridge.DB}))
}

// forceMessageStatusEvents sets matrix.message_status_events to true. It
// returns true when the config had it off. A nil config changes nothing.
func forceMessageStatusEvents(cfg *bridgeconfig.Config) bool {
	if cfg == nil || cfg.Matrix.MessageStatusEvents {
		return false
	}
	cfg.Matrix.MessageStatusEvents = true
	return true
}

// forceKeepOnBadCredentials sets every bridge.cleanup_on_logout.bad_credentials
// action to nothing. It returns true when the config had another action. A
// nil config changes nothing.
//
// CommSync asks the send check about the open sends of a login right after a
// session loss (bad credentials). A cleanup there would delete the portals and
// their message rows, so the check would always answer false, and a send that
// Telegram took would show Not delivered. A manual logout is different: it is
// the removal of the line in CommSync, so its cleanup (bridgev2.yq) deletes
// the login's own portals, and CommSync then purges the rooms from the
// homeserver (apps/server/src/providers/bridge/purge.ts).
func forceKeepOnBadCredentials(cfg *bridgeconfig.BridgeConfig) bool {
	if cfg == nil {
		return false
	}
	bc := &cfg.CleanupOnLogout.BadCredentials
	changed := false
	for _, action := range []*bridgeconfig.CleanupAction{&bc.Private, &bc.Relayed, &bc.SharedNoUsers, &bc.SharedHasUsers} {
		if *action != bridgeconfig.CleanupActionNothing && *action != bridgeconfig.CleanupActionNull {
			*action = bridgeconfig.CleanupActionNothing
			changed = true
		}
	}
	return changed
}

// forceSplitPortals sets bridge.split_portals to true. It returns true when
// the config had it off. A nil config changes nothing.
//
// Upstream shares one Matrix room between every bridge user in the same
// Telegram group or supergroup, and such a room names no receiver. CommSync
// trusts a room only when it names the login as its receiver, so a shared
// room would never show. The setting must be on before the first portal
// exists. CommSync's Telegram bridge starts with it on.
func forceSplitPortals(cfg *bridgeconfig.BridgeConfig) bool {
	if cfg == nil || cfg.SplitPortals {
		return false
	}
	cfg.SplitPortals = true
	return true
}

// commSyncSkipChannel returns an error for a channel that gets no portal: a
// broadcast channel or a forum. A supergroup passes; its size is checked by
// network.max_member_count.
func commSyncSkipChannel(channel *tg.Channel) error {
	if channel.Broadcast || channel.Forum {
		return errCommSyncSkippedChat
	}
	return nil
}

// loginOwner is the part of the bridge that the login check reads.
type loginOwner interface {
	GetExistingUserLoginByID(ctx context.Context, id networkid.UserLoginID) (*bridgev2.UserLogin, error)
}

// commSyncLoginInUse is true when the Telegram account is already signed in
// on another Matrix user than mxid.
func commSyncLoginInUse(ctx context.Context, owners loginOwner, loginID networkid.UserLoginID, mxid id.UserID) (bool, error) {
	existing, err := owners.GetExistingUserLoginByID(ctx, loginID)
	if err != nil {
		return false, err
	}
	return existing != nil && existing.UserMXID != mxid, nil
}

// handleCommSyncDirect serves the direct-chat route. It refuses anything
// that is not a Telegram user ID before the upstream create_dm handler runs.
func handleCommSyncDirect(createDM http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !commSyncUserID.MatchString(r.PathValue("identifier")) {
			mautrix.MInvalidParam.WithMessage("The identifier must be a Telegram user ID.").Write(w)
			return
		}
		createDM(w, r)
	}
}

// commSyncMessageStore is the part of the bridge database that the send
// check reads.
type commSyncMessageStore interface {
	GetPartByMXID(ctx context.Context, mxid id.EventID) (*database.Message, error)
	GetLoginByID(ctx context.Context, loginID networkid.UserLoginID) (*database.UserLogin, error)
}

type bridgeMessageStore struct {
	db *database.Database
}

func (s bridgeMessageStore) GetPartByMXID(ctx context.Context, mxid id.EventID) (*database.Message, error) {
	return s.db.Message.GetPartByMXID(ctx, mxid)
}

func (s bridgeMessageStore) GetLoginByID(ctx context.Context, loginID networkid.UserLoginID) (*database.UserLogin, error) {
	return s.db.UserLogin.GetByID(ctx, loginID)
}

// RespCommSyncMessage is the answer of the send check. At is the time that
// Telegram gave the message, in milliseconds since the epoch.
type RespCommSyncMessage struct {
	Delivered bool  `json:"delivered"`
	At        int64 `json:"at,omitempty"`
}

// commSyncMessageDelivered answers the send check for one Matrix event.
//
// The answer is delivered only when all of these are true:
//   - the message table has a row for the event, with a remote message id;
//   - the asking user sent the event;
//   - when the row names a receiver login that still exists, the asking user
//     holds that login.
//
// Any other row, or no row, is not delivered. The check never calls Telegram.
func commSyncMessageDelivered(ctx context.Context, store commSyncMessageStore, user id.UserID, eventID id.EventID) (RespCommSyncMessage, error) {
	msg, err := store.GetPartByMXID(ctx, eventID)
	if err != nil {
		return RespCommSyncMessage{}, err
	}
	if msg == nil || msg.ID == "" || msg.SenderMXID != user {
		return RespCommSyncMessage{}, nil
	}
	if msg.Room.Receiver != "" {
		login, err := store.GetLoginByID(ctx, msg.Room.Receiver)
		if err != nil {
			return RespCommSyncMessage{}, err
		}
		if login != nil && login.UserMXID != user {
			return RespCommSyncMessage{}, nil
		}
	}
	resp := RespCommSyncMessage{Delivered: true}
	if !msg.Timestamp.IsZero() {
		resp.At = msg.Timestamp.UnixMilli()
	}
	return resp, nil
}

// handleCommSyncMessage serves the send check. The provisioning auth runs
// first, so the user is the owner of the token.
func handleCommSyncMessage(prov *matrix.ProvisioningAPI, store commSyncMessageStore) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		eventID := id.EventID(r.URL.Query().Get("event_id"))
		if eventID == "" || eventID[0] != '$' {
			mautrix.MInvalidParam.WithMessage("event_id must be a Matrix event ID").Write(w)
			return
		}
		resp, err := commSyncMessageDelivered(r.Context(), store, prov.GetUser(r).MXID, eventID)
		if err != nil {
			zerolog.Ctx(r.Context()).Err(err).Msg("Failed to read the message table for a send check")
			mautrix.MUnknown.WithMessage("Failed to read the message").Write(w)
			return
		}
		exhttp.WriteJSONResponse(w, http.StatusOK, resp)
	}
}

// CommSyncSafetyInterval is how often a login asks Telegram for the
// difference by itself. The updates manager already asks after 15 quiet
// minutes and on every new session; this timer also covers a busy login.
const CommSyncSafetyInterval = 30 * time.Minute

// commSyncUpdatesHandler is the part of the updates manager that the
// safety timer uses.
type commSyncUpdatesHandler interface {
	Handle(ctx context.Context, u tg.UpdatesClass) error
}

// commSyncSafetyCatchUp asks for the difference every `every` until ctx
// ends. updatesTooLong makes the manager call updates.getDifference from the
// stored state, and the channel difference of each known channel. A failure
// is logged; the next tick tries again.
func commSyncSafetyCatchUp(ctx context.Context, h commSyncUpdatesHandler, every time.Duration) {
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := h.Handle(ctx, &tg.UpdatesTooLong{}); err != nil && ctx.Err() == nil {
				zerolog.Ctx(ctx).Warn().Err(err).Msg("CommSync safety catch-up failed")
			}
		}
	}
}
