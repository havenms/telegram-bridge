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

type fakeUpdatesHandler struct{ got chan tg.UpdatesClass }

func (f *fakeUpdatesHandler) Handle(_ context.Context, u tg.UpdatesClass) error {
	f.got <- u
	return nil
}

func TestCommSyncSafetyCatchUpAsksForTheDifference(t *testing.T) {
	h := &fakeUpdatesHandler{got: make(chan tg.UpdatesClass, 4)}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		commSyncSafetyCatchUp(ctx, h, 10*time.Millisecond)
		close(done)
	}()
	for i := 0; i < 2; i++ {
		select {
		case u := <-h.got:
			_, ok := u.(*tg.UpdatesTooLong)
			assert.True(t, ok, "the timer must send updatesTooLong")
		case <-time.After(2 * time.Second):
			t.Fatal("the safety timer did not ask for the difference")
		}
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("the safety timer did not stop with its context")
	}
}
