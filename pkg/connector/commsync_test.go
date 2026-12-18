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

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/bridgeconfig"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-telegram/pkg/gotd/tg"
	"go.mau.fi/mautrix-telegram/pkg/gotd/tgerr"
)

func TestForceMessageStatusEvents(t *testing.T) {
	off := &bridgeconfig.Config{}
	assert.True(t, forceMessageStatusEvents(off))
	assert.True(t, off.Matrix.MessageStatusEvents)

	on := &bridgeconfig.Config{}
	on.Matrix.MessageStatusEvents = true
	assert.False(t, forceMessageStatusEvents(on))
	assert.True(t, on.Matrix.MessageStatusEvents)

	assert.False(t, forceMessageStatusEvents(nil))
}

func TestForceKeepOnBadCredentials(t *testing.T) {
	on := &bridgeconfig.BridgeConfig{}
	on.CleanupOnLogout.Enabled = true
	on.CleanupOnLogout.Manual.Private = bridgeconfig.CleanupActionDelete
	on.CleanupOnLogout.BadCredentials.Private = bridgeconfig.CleanupActionDelete
	on.CleanupOnLogout.BadCredentials.SharedHasUsers = bridgeconfig.CleanupActionKick
	assert.True(t, forceKeepOnBadCredentials(on))
	assert.True(t, on.CleanupOnLogout.Enabled)
	assert.Equal(t, bridgeconfig.CleanupActionDelete, on.CleanupOnLogout.Manual.Private)
	assert.Equal(t, bridgeconfig.CleanupActionNothing, on.CleanupOnLogout.BadCredentials.Private)
	assert.Equal(t, bridgeconfig.CleanupActionNothing, on.CleanupOnLogout.BadCredentials.SharedHasUsers)

	kept := &bridgeconfig.BridgeConfig{}
	kept.CleanupOnLogout.BadCredentials.Private = bridgeconfig.CleanupActionNothing
	assert.False(t, forceKeepOnBadCredentials(kept))

	assert.False(t, forceKeepOnBadCredentials(nil))
}

func TestForceSplitPortals(t *testing.T) {
	off := &bridgeconfig.BridgeConfig{}
	assert.True(t, forceSplitPortals(off))
	assert.True(t, off.SplitPortals)

	on := &bridgeconfig.BridgeConfig{SplitPortals: true}
	assert.False(t, forceSplitPortals(on))
	assert.True(t, on.SplitPortals)

	assert.False(t, forceSplitPortals(nil))
}

func TestCommSyncSkipChannel(t *testing.T) {
	assert.ErrorIs(t, commSyncSkipChannel(&tg.Channel{Broadcast: true}), errCommSyncSkippedChat)
	assert.ErrorIs(t, commSyncSkipChannel(&tg.Channel{Megagroup: true, Forum: true}), errCommSyncSkippedChat)
	assert.NoError(t, commSyncSkipChannel(&tg.Channel{Megagroup: true}))
}

type fakeLoginOwner struct {
	logins map[networkid.UserLoginID]*bridgev2.UserLogin
	err    error
}

func (f fakeLoginOwner) GetExistingUserLoginByID(_ context.Context, loginID networkid.UserLoginID) (*bridgev2.UserLogin, error) {
	if f.err != nil {
		return nil, f.err
	}
	return f.logins[loginID], nil
}

func TestCommSyncLoginInUse(t *testing.T) {
	ctx := context.Background()
	const owner = id.UserID("@cs-owner:example.com")
	const other = id.UserID("@cs-other:example.com")
	owners := fakeLoginOwner{logins: map[networkid.UserLoginID]*bridgev2.UserLogin{
		"111": {UserLogin: &database.UserLogin{ID: "111", UserMXID: owner}},
	}}

	inUse, err := commSyncLoginInUse(ctx, owners, "111", other)
	require.NoError(t, err)
	assert.True(t, inUse, "another user holds the account")

	inUse, err = commSyncLoginInUse(ctx, owners, "111", owner)
	require.NoError(t, err)
	assert.False(t, inUse, "a sign-in again by the same user")

	inUse, err = commSyncLoginInUse(ctx, owners, "222", other)
	require.NoError(t, err)
	assert.False(t, inUse, "a new account")

	_, err = commSyncLoginInUse(ctx, fakeLoginOwner{err: errors.New("db down")}, "111", other)
	assert.Error(t, err)
}

func TestCommSyncDirectTakesOnlyAUserID(t *testing.T) {
	var reached []string
	handler := handleCommSyncDirect(func(w http.ResponseWriter, r *http.Request) {
		reached = append(reached, r.PathValue("identifier"))
		w.WriteHeader(http.StatusOK)
	})
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v3/commsync/direct/{identifier}", handler)

	for _, refused := range []string{"hana_lin", "@hana_lin", "+15550100", "0123", "-5", "channel-1", "12345678901234567890"} {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v3/commsync/direct/"+refused, nil))
		assert.Equal(t, http.StatusBadRequest, rec.Code, refused)
		assert.Contains(t, rec.Body.String(), "M_INVALID_PARAM", refused)
	}
	assert.Empty(t, reached)

	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v3/commsync/direct/5550123", nil))
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, []string{"5550123"}, reached)
}

type fakeMessageStore struct {
	messages map[id.EventID]*database.Message
	logins   map[networkid.UserLoginID]*database.UserLogin
	err      error
}

func (s *fakeMessageStore) GetPartByMXID(_ context.Context, mxid id.EventID) (*database.Message, error) {
	if s.err != nil {
		return nil, s.err
	}
	return s.messages[mxid], nil
}

func (s *fakeMessageStore) GetLoginByID(_ context.Context, loginID networkid.UserLoginID) (*database.UserLogin, error) {
	if s.err != nil {
		return nil, s.err
	}
	return s.logins[loginID], nil
}

func TestCommSyncMessageDelivered(t *testing.T) {
	ctx := context.Background()
	const owner = id.UserID("@cs-owner:example.com")
	const other = id.UserID("@cs-other:example.com")
	sentAt := time.UnixMilli(1_765_000_000_000)
	store := &fakeMessageStore{
		messages: map[id.EventID]*database.Message{
			"$sent": {
				ID: "501", MXID: "$sent", SenderMXID: owner, Timestamp: sentAt,
				Room: networkid.PortalKey{ID: "user:777", Receiver: "111"},
			},
			"$group": {
				ID: "900.12", MXID: "$group", SenderMXID: owner, Timestamp: sentAt,
				Room: networkid.PortalKey{ID: "channel:900", Receiver: "111"},
			},
			"$no-remote-id": {
				MXID: "$no-remote-id", SenderMXID: owner,
				Room: networkid.PortalKey{ID: "user:777", Receiver: "111"},
			},
			"$foreign-portal": {
				ID: "502", MXID: "$foreign-portal", SenderMXID: owner,
				Room: networkid.PortalKey{ID: "user:778", Receiver: "222"},
			},
			"$deleted-login": {
				ID: "503", MXID: "$deleted-login", SenderMXID: owner, Timestamp: sentAt,
				Room: networkid.PortalKey{ID: "user:779", Receiver: "333"},
			},
		},
		logins: map[networkid.UserLoginID]*database.UserLogin{
			"111": {ID: "111", UserMXID: owner},
			"222": {ID: "222", UserMXID: other},
		},
	}

	cases := []struct {
		name  string
		user  id.UserID
		event id.EventID
		want  RespCommSyncMessage
	}{
		{"a send that Telegram took", owner, "$sent", RespCommSyncMessage{Delivered: true, At: sentAt.UnixMilli()}},
		{"a send in a group", owner, "$group", RespCommSyncMessage{Delivered: true, At: sentAt.UnixMilli()}},
		{"a deleted receiver login keeps the sender check", owner, "$deleted-login", RespCommSyncMessage{Delivered: true, At: sentAt.UnixMilli()}},
		{"no row", owner, "$unknown", RespCommSyncMessage{}},
		{"a row with no remote id", owner, "$no-remote-id", RespCommSyncMessage{}},
		{"another user asks", other, "$sent", RespCommSyncMessage{}},
		{"the receiver login is another user's", owner, "$foreign-portal", RespCommSyncMessage{}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := commSyncMessageDelivered(ctx, store, c.user, c.event)
			require.NoError(t, err)
			assert.Equal(t, c.want, got)
		})
	}

	t.Run("a database error is an error, never an answer", func(t *testing.T) {
		_, err := commSyncMessageDelivered(ctx, &fakeMessageStore{err: errors.New("db down")}, owner, "$sent")
		assert.Error(t, err)
	})
}

func TestCommSyncMessageRouteNeedsAnEventID(t *testing.T) {
	handler := handleCommSyncMessage(nil, &fakeMessageStore{})
	for _, query := range []string{"", "?event_id=", "?event_id=not-an-event"} {
		rec := httptest.NewRecorder()
		handler(rec, httptest.NewRequest(http.MethodGet, "/v3/commsync/message"+query, nil))
		assert.Equal(t, http.StatusBadRequest, rec.Code, query)
		assert.Contains(t, rec.Body.String(), "M_INVALID_PARAM", query)
	}
}

type fakeCatchUpper struct{ got chan struct{} }

func (f *fakeCatchUpper) CatchUp() bool {
	f.got <- struct{}{}
	return true
}

func TestCommSyncSafetyCatchUpAsksForACatchUp(t *testing.T) {
	m := &fakeCatchUpper{got: make(chan struct{}, 4)}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		commSyncSafetyCatchUp(ctx, m, 10*time.Millisecond)
		close(done)
	}()
	for i := 0; i < 2; i++ {
		select {
		case <-m.got:
		case <-time.After(2 * time.Second):
			t.Fatal("the safety timer did not ask for a catch-up")
		}
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("the safety timer did not stop with its context")
	}
}

func TestCommSyncSkipUpdate(t *testing.T) {
	post := func(channelID int64) tg.UpdateClass {
		return &tg.UpdateNewChannelMessage{
			Message:  &tg.Message{ID: 1, PeerID: &tg.PeerChannel{ChannelID: channelID}},
			Pts:      2,
			PtsCount: 1,
		}
	}
	e := tg.Entities{Channels: map[int64]*tg.Channel{
		1: {ID: 1, Broadcast: true},
		2: {ID: 2, Forum: true, Megagroup: true},
		3: {ID: 3, Megagroup: true},
	}}
	assert.True(t, commSyncSkipUpdate(e, post(1)), "a broadcast channel post")
	assert.True(t, commSyncSkipUpdate(e, post(2)), "a forum message")
	assert.False(t, commSyncSkipUpdate(e, post(3)), "a supergroup message")
	assert.False(t, commSyncSkipUpdate(e, post(4)), "a channel that is not in the entities")
	assert.False(t, commSyncSkipUpdate(e, &tg.UpdateNewMessage{
		Message: &tg.Message{ID: 1, PeerID: &tg.PeerUser{UserID: 7}}, Pts: 2, PtsCount: 1,
	}), "a direct message")
}

var fastRetry = commSyncQueueRetry{first: time.Millisecond, max: 4 * time.Millisecond, total: time.Second}

func queueFailure(cause error) error {
	return resultToError(bridgev2.EventHandlingResultFailed.WithError(cause))
}

func TestCommSyncRetryQueue(t *testing.T) {
	t.Run("retries a failure to queue until it works", func(t *testing.T) {
		calls := 0
		err := commSyncRetryQueue(context.Background(), fastRetry, func() error {
			calls++
			if calls < 3 {
				return queueFailure(errors.New("the homeserver is down"))
			}
			return nil
		})
		assert.NoError(t, err)
		assert.Equal(t, 3, calls)
	})
	t.Run("drops a skipped chat with no retry", func(t *testing.T) {
		calls := 0
		err := commSyncRetryQueue(context.Background(), fastRetry, func() error {
			calls++
			return queueFailure(errCommSyncSkippedChat)
		})
		assert.NoError(t, err)
		assert.Equal(t, 1, calls)
	})
	t.Run("returns other errors at once", func(t *testing.T) {
		for _, cause := range []error{
			errors.New("not a queue failure"),
			queueFailure(fmt.Errorf("%w: gone", ErrChatInfoUnavailable)),
			queueFailure(tgerr.New(400, "CHANNEL_PRIVATE")),
		} {
			calls := 0
			err := commSyncRetryQueue(context.Background(), fastRetry, func() error {
				calls++
				return cause
			})
			assert.Error(t, err)
			assert.Equal(t, 1, calls, cause.Error())
		}
	})
	t.Run("gives up after the total time, and keeps the error", func(t *testing.T) {
		calls := 0
		err := commSyncRetryQueue(context.Background(), commSyncQueueRetry{first: time.Millisecond, max: time.Millisecond, total: 20 * time.Millisecond}, func() error {
			calls++
			return queueFailure(errors.New("the homeserver is down"))
		})
		assert.ErrorIs(t, err, ErrFailToQueueEvent)
		assert.Greater(t, calls, 1)
	})
	t.Run("stops with its context", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		calls := 0
		err := commSyncRetryQueue(ctx, commSyncQueueRetry{first: time.Hour, max: time.Hour, total: 2 * time.Hour}, func() error {
			calls++
			return queueFailure(errors.New("the homeserver is down"))
		})
		assert.ErrorIs(t, err, ErrFailToQueueEvent)
		assert.Equal(t, 1, calls)
	})
}

func TestCommSyncShouldReconnect(t *testing.T) {
	assert.True(t, commSyncShouldReconnect(nil))
	assert.True(t, commSyncShouldReconnect(errors.New("handleUpdates for external queue failed")))
	assert.False(t, commSyncShouldReconnect(ErrNoAuthKey))
	assert.False(t, commSyncShouldReconnect(tgerr.New(401, "AUTH_KEY_UNREGISTERED")))
	assert.False(t, commSyncShouldReconnect(tgerr.New(406, "SESSION_REVOKED")))
}
