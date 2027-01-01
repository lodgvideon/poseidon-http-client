package client

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestH1Pool_ReleaseStopsScanningWhenQueueDrains(t *testing.T) {
	p := &h1Pool{opts: PoolOptions{MaxConnsPerHost: 2}}
	mc := &h1ManagedConn{p: p, c: h1SettleConn(t), active: 1}
	w := h1SettleWaiter(t.Context())
	// The first conn serves the entire queue. A nil sentinel after it
	// detects either capacity scan without a wall-clock assertion.
	rs := &h1RunState{conns: []*h1ManagedConn{mc, nil}, waiters: []h1AcquireReq{w}}
	release := func() { p.handleRelease(rs, h1ReleaseMsg{mc: mc, keepAlive: true}) }
	require.NotPanics(t, release)
	require.Empty(t, rs.waiters)
	require.Len(t, w.reply, 1)
	require.Same(t, mc, (<-w.reply).mc)

	require.NotPanics(t, release) // already empty on entry
	require.Zero(t, mc.active)
	require.Zero(t, rs.inFlightDials)
}

func TestH1Pool_CloseSettlesQueuedAcquire(t *testing.T) {
	p := newH1Pool("h:80", newH1FakeDialer(), PoolOptions{MaxConnsPerHost: 1}, nil, nil)
	mc := mustAcquireH1(t, p)
	w := h1SettleWaiter(t.Context())
	p.acquireCh <- w // unbuffered, so Close cannot overtake the request

	done := make(chan error, 1)
	go func() { done <- p.Close() }()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("Close blocked with a queued acquire")
	}
	require.Len(t, w.reply, 1)
	require.ErrorIs(t, (<-w.reply).err, ErrPoolClosed)
	require.False(t, mc.c.IsAlive())
}
