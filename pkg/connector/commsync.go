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
//   - A failure to put an event in its room is retried (commSyncRetryQueue)
//     for up to 10 minutes, so a homeserver restart loses nothing. After
//     that, a channel keeps its pts and asks again later
//     (pkg/gotd/telegram/updates/commsync_catchup.go). A failure on the
//     common state stops the client, as upstream does, and the client
//     connects again after a minute (commSyncReconnect).
//   - An update in a broadcast channel or a forum is dropped before the
//     bridge sees it (commSyncSkipUpdate), so it never fails a portal
//     creation and never holds back the pts of that channel.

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

	"go.mau.fi/mautrix-telegram/pkg/gotd/telegram/auth"
	"go.mau.fi/mautrix-telegram/pkg/gotd/tg"
	"go.mau.fi/mautrix-telegram/pkg/gotd/tgerr"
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

// commSyncSkipUpdate is true for an update in a channel that gets no portal
// (commSyncSkipChannel). The update's own entities name the channel, so the
// check costs no request. An update whose channel is not in the entities
// goes on; a portal creation for it then fails with errCommSyncSkippedChat,
// and commSyncRetryQueue drops it.
func commSyncSkipUpdate(e tg.Entities, upd tg.UpdateClass) bool {
	channelID, _, _, ok, err := tg.IsChannelPtsUpdate(upd)
	if err != nil || !ok {
		return false
	}
	channel, found := e.Channels[channelID]
	return found && commSyncSkipChannel(channel) != nil
}

// commSyncQueueRetry is how commSyncRetryQueue waits: the first wait, the
// longest wait, and the time after which it stops.
type commSyncQueueRetry struct {
	first, max, total time.Duration
}

// CommSyncQueueRetry retries for 10 minutes: long enough for a homeserver
// restart or a deploy.
var CommSyncQueueRetry = commSyncQueueRetry{first: time.Second, max: time.Minute, total: 10 * time.Minute}

// commSyncRetryQueue runs the handler of one Telegram update. With
// bridge.portal_event_buffer: 0, a failure to put an event in its room (the
// homeserver is down, a room creation failed) comes back here as
// ErrFailToQueueEvent. Such a failure is retried with a growing wait until
// it works, `total` ends, or ctx ends. Then the error goes to the updates
// manager, which keeps the watermark. A skipped chat is not a failure.
// Every other error goes back at once.
//
// A retry is safe: bridgev2 drops a message whose remote ID it already has.
func commSyncRetryQueue(ctx context.Context, retry commSyncQueueRetry, run func() error) error {
	deadline := time.Now().Add(retry.total)
	wait := retry.first
	for {
		err := run()
		if err == nil || errors.Is(err, errCommSyncSkippedChat) {
			return nil
		}
		if !commSyncRetryable(err) || time.Now().Add(wait).After(deadline) {
			return err
		}
		zerolog.Ctx(ctx).Warn().Err(err).Dur("retry_in", wait).Msg("CommSync: the bridge could not handle a Telegram update; trying again")
		select {
		case <-ctx.Done():
			return err
		case <-time.After(wait):
		}
		wait = min(wait*2, retry.max)
	}
}

// commSyncRetryable is true for a failure to put an event in its room that
// a new try can fix. A chat whose info Telegram did not give, a Telegram
// refusal (4xx, not a flood wait), and a lost session are not retried:
// runWithStuckCheck drops the first two as upstream does.
func commSyncRetryable(err error) bool {
	if !errors.Is(err, ErrFailToQueueEvent) || errors.Is(err, ErrChatInfoUnavailable) || auth.IsUnauthorized(err) {
		return false
	}
	if tgErr, ok := tgerr.As(err); ok && tgErr.Code >= 400 && tgErr.Code < 500 && tgErr.Code != 420 {
		return false
	}
	return true
}

// CommSyncReconnectDelay is how long a stopped client waits before it
// connects again.
const CommSyncReconnectDelay = time.Minute

// commSyncShouldReconnect is false for an error that a new connection
// cannot fix: the session is gone, and the person must sign in again.
func commSyncShouldReconnect(err error) bool {
	if err == nil {
		return true
	}
	return !errors.Is(err, ErrNoAuthKey) &&
		!auth.IsUnauthorized(err) &&
		!tgerr.Is(err, "AUTH_KEY_UNREGISTERED", "SESSION_EXPIRED", "SESSION_REVOKED", "USER_DEACTIVATED", "USER_DEACTIVATED_BAN")
}

// commSyncReconnect connects the client again after it stopped by itself.
// Upstream leaves a stopped client down until the bridge restarts. ctx is
// the context of the stopped client: a Disconnect cancels it, and then
// nothing connects.
func (tc *TelegramClient) commSyncReconnect(ctx context.Context, err error) {
	if !commSyncShouldReconnect(err) {
		return
	}
	select {
	case <-ctx.Done():
		return
	case <-time.After(CommSyncReconnectDelay):
	}
	zerolog.Ctx(ctx).Info().Msg("CommSync: connecting the Telegram client again after it stopped")
	tc.Connect(context.WithoutCancel(ctx))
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

// commSyncCatchUpper is the part of the updates manager that the safety
// timer uses.
type commSyncCatchUpper interface {
	CatchUp() bool
}

// commSyncSafetyCatchUp asks for a catch-up every `every` until ctx ends.
// The manager then calls updates.getDifference from the stored state, and
// updates.getChannelDifference for each known channel, inside its own loops
// (pkg/gotd/telegram/updates/commsync_catchup.go). A failed catch-up is
// logged there, the same as a failed idle timer, and never stops the
// manager. The next tick tries again.
func commSyncSafetyCatchUp(ctx context.Context, m commSyncCatchUpper, every time.Duration) {
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if !m.CatchUp() && ctx.Err() == nil {
				zerolog.Ctx(ctx).Debug().Msg("CommSync safety catch-up skipped: the updates manager does not run")
			}
		}
	}
}
