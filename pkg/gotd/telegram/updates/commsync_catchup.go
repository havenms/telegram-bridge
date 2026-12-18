package updates

// CommSync: a catch-up that the bridge asks for, and a failed channel
// update that keeps its pts.
//
// CatchUp asks the updates loop for the common difference
// (updates.getDifference) and then for the difference of each known channel
// (updates.getChannelDifference). It runs inside the loops that own the
// state, like the gap and idle timers. A failure is logged, the same as a
// failure of those timers (getDifferenceLogger); only a fatal error stops
// the manager.
//
// A channel update that the handler could not handle keeps the channel pts
// where it was (state_channel.go applyPts). The channel then asks for the
// difference again after commSyncApplyRetryDelay, and the update comes
// back.

import (
	"context"
	"time"
)

// commSyncApplyRetryDelay is how long a channel waits before it asks for
// the difference again after a failed update.
const commSyncApplyRetryDelay = 30 * time.Second

// CatchUp asks for the common difference and the difference of each known
// channel. It does not block: a catch-up that is already waiting covers this
// one. It returns false when the manager does not run.
func (m *Manager) CatchUp() bool {
	m.mux.Lock()
	state := m.state
	m.mux.Unlock()
	if state == nil {
		return false
	}
	select {
	case state.catchUp <- struct{}{}:
	default:
	}
	return true
}

// runCatchUp gets the common difference, then asks each channel loop for
// its difference. Only a fatal error comes back.
func (s *internalState) runCatchUp(ctx context.Context) error {
	if err := s.getDifferenceLogger(ctx); err != nil {
		return err
	}
	s.channelsLock.Lock()
	defer s.channelsLock.Unlock()
	for _, channel := range s.channels {
		select {
		case channel.catchUp <- struct{}{}:
		default:
		}
	}
	return nil
}
