package updates

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/zap"

	"go.mau.fi/mautrix-telegram/pkg/gotd/telegram"
	"go.mau.fi/mautrix-telegram/pkg/gotd/tg"
)

// commSyncFakeAPI answers an empty difference first, then one message in
// every later difference, at the same state, until the handler takes it.
type commSyncFakeAPI struct {
	diffCalls atomic.Int32
}

func (a *commSyncFakeAPI) UpdatesGetState(context.Context) (*tg.UpdatesState, error) {
	return &tg.UpdatesState{Pts: 1, Qts: 0, Seq: 0, Date: 1}, nil
}

func (a *commSyncFakeAPI) UpdatesGetDifference(_ context.Context, req *tg.UpdatesGetDifferenceRequest) (tg.UpdatesDifferenceClass, error) {
	if a.diffCalls.Add(1) == 1 || req.Pts >= 2 {
		return &tg.UpdatesDifferenceEmpty{Date: 1, Seq: 0}, nil
	}
	return &tg.UpdatesDifference{
		NewMessages: []tg.MessageClass{&tg.Message{ID: 7, PeerID: &tg.PeerUser{UserID: 42}, Message: "hello"}},
		State:       tg.UpdatesState{Pts: 2, Qts: 0, Seq: 0, Date: 2},
	}, nil
}

func (a *commSyncFakeAPI) UpdatesGetChannelDifference(context.Context, *tg.UpdatesGetChannelDifferenceRequest) (tg.UpdatesChannelDifferenceClass, error) {
	return nil, errors.New("no channels in this test")
}

func (a *commSyncFakeAPI) ChannelsGetParticipant(context.Context, *tg.ChannelsGetParticipantRequest) (*tg.ChannelsChannelParticipant, error) {
	return nil, errors.New("no channels in this test")
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestCommSyncCatchUpKeepsTheManagerUpAfterAFailedHandler(t *testing.T) {
	api := &commSyncFakeAPI{}
	var mu sync.Mutex
	handled := 0
	failNext := true
	m := New(Config{
		Handler: telegram.UpdateHandlerFunc(func(ctx context.Context, u tg.UpdatesClass) error {
			mu.Lock()
			defer mu.Unlock()
			handled++
			if failNext {
				failNext = false
				return errors.New("the homeserver is down")
			}
			return nil
		}),
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- m.Run(ctx, api, 1, AuthOptions{}) }()

	waitFor(t, "the initial difference", func() bool { return api.diffCalls.Load() >= 1 })
	waitFor(t, "a running manager", func() bool { return m.CatchUp() })

	// The first catch-up hands the message to a handler that fails. The
	// manager stays up, and the state stays at pts 1.
	waitFor(t, "the failed handler", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return handled == 1
	})
	select {
	case err := <-done:
		t.Fatalf("the manager stopped after a failed catch-up: %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	// The next catch-up fetches the same message again, and it lands.
	m.CatchUp()
	waitFor(t, "the second try", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return handled == 2
	})
	m.CatchUp()
	waitFor(t, "a difference past the message", func() bool { return api.diffCalls.Load() >= 4 })
	mu.Lock()
	if handled != 2 {
		t.Fatalf("the message was handled %d times, want 2", handled)
	}
	mu.Unlock()

	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the manager did not stop with its context")
	}
}

func TestCommSyncCatchUpWithoutAManager(t *testing.T) {
	m := New(Config{Handler: telegram.UpdateHandlerFunc(func(context.Context, tg.UpdatesClass) error { return nil })})
	if m.CatchUp() {
		t.Fatal("CatchUp reported a running manager before Run")
	}
}

// A channel update that the handler could not handle keeps the channel pts.
func TestCommSyncChannelApplyKeepsPtsOnError(t *testing.T) {
	storage := newMemStorage()
	s := newChannelState(context.Background(), channelStateConfig{
		Out:        make(chan tracedUpdate, 1),
		InitialPts: 10,
		ChannelID:  5,
		SelfID:     1,
		Storage:    storage,
		Handler: telegram.UpdateHandlerFunc(func(context.Context, tg.UpdatesClass) error {
			return errors.New("the homeserver is down")
		}),
		Logger: zapNop(),
		Tracer: tracerNop(),
	})
	err := s.pts.Handle(context.Background(), update{
		Value: &tg.UpdateNewChannelMessage{Message: &tg.Message{ID: 1, PeerID: &tg.PeerChannel{ChannelID: 5}}, Pts: 11, PtsCount: 1},
		State: 11,
		Count: 1,
	})
	if err == nil {
		t.Fatal("the failed update did not return its error")
	}
	if s.pts.State() != 10 {
		t.Fatalf("the channel pts moved to %d, want 10", s.pts.State())
	}
	if pts, found, _ := storage.GetChannelPts(context.Background(), 1, 5); found && pts != 10 {
		t.Fatalf("the stored channel pts moved to %d", pts)
	}
}

func zapNop() *zap.Logger { return zap.NewNop() }

func tracerNop() trace.Tracer { return noop.NewTracerProvider().Tracer("") }
