package client

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Keep the original backing array through a prune, a checkout, a dial
// failure and a late release. HTTP/1 refuses the tail, HTTP/3 the head.
func TestH1Pool_WaiterSlots(t *testing.T) {
	p := &h1Pool{opts: PoolOptions{DialBackoff: time.Hour}, releaseCh: make(chan h1ReleaseMsg, 1)}
	mc := &h1ManagedConn{p: p, c: h1SettleConn(t)}
	expired, cancel := context.WithCancel(t.Context())
	cancel()
	first, dropped := h1SettleWaiter(t.Context()), h1SettleWaiter(expired)
	next, refused := h1SettleWaiter(t.Context()), h1SettleWaiter(t.Context())
	slots := []h1AcquireReq{first, dropped, next, refused}
	rs := &h1RunState{conns: []*h1ManagedConn{mc}, inFlightDials: 1}
	rs.waiters = h1PruneExpiredWaiters(slots)
	assert.Zero(t, slots[3])
	rs.waiters = p.serveWaiters(rs.conns, rs.waiters)
	assert.Zero(t, slots[0])
	p.handleDialDone(rs, h1DialResult{err: ErrDialBackoff})
	assert.Zero(t, slots[2])
	require.Len(t, rs.waiters, 1)
	require.Equal(t, next.reply, rs.waiters[0].reply)

	require.Len(t, first.reply, 1)
	p.reclaim(first.reply)
	require.Len(t, p.releaseCh, 1)
	p.handleRelease(rs, <-p.releaseCh)
	require.Empty(t, rs.waiters)
	assert.Zero(t, slots[1])
	require.Len(t, dropped.reply, 1)
	assert.Equal(t, h1AcquireResp{err: context.Canceled}, <-dropped.reply)
	require.Len(t, refused.reply, 1)
	assert.Equal(t, h1AcquireResp{err: ErrDialBackoff}, <-refused.reply)
	require.Len(t, next.reply, 1)
	assert.Equal(t, h1AcquireResp{mc: mc}, <-next.reply)
}

func TestH3Pool_WaiterSlots(t *testing.T) {
	p := inertH3Pool(PoolOptions{DialBackoff: time.Hour}, nil)
	p.releaseCh = make(chan h3ReleaseMsg, 1)
	mc := &h3ManagedConn{p: p, cl: &pickFakeH3{alive: true}, streamCap: 1}
	expired, cancel := context.WithCancel(t.Context())
	cancel()
	slots := h3BatchWaiters(t.Context(), 4)
	slots[1].ctx = expired
	first, dropped, refused, last := slots[0], slots[1], slots[2], slots[3]
	rs := &h3RunState{conns: []*h3ManagedConn{mc}, inFlightDials: 1}
	rs.waiters = h3PruneExpiredWaiters(slots)
	assert.Zero(t, slots[3])
	rs.waiters = p.serveWaiters(rs.conns, rs.waiters)
	assert.Zero(t, slots[0])
	p.handleDialDone(rs, h3DialResult{err: ErrDialBackoff})
	assert.Zero(t, slots[1])
	require.Len(t, rs.waiters, 1)
	require.Equal(t, last.reply, rs.waiters[0].reply)

	require.Len(t, first.reply, 1)
	p.reclaim(first.reply)
	require.Len(t, p.releaseCh, 1)
	p.handleRelease(rs, <-p.releaseCh)
	require.Empty(t, rs.waiters)
	assert.Zero(t, slots[2])
	require.Len(t, dropped.reply, 1)
	assert.Equal(t, h3AcquireResp{err: context.Canceled}, <-dropped.reply)
	require.Len(t, refused.reply, 1)
	assert.Equal(t, h3AcquireResp{err: ErrDialBackoff}, <-refused.reply)
	require.Len(t, last.reply, 1)
	assert.Equal(t, h3AcquireResp{mc: mc}, <-last.reply)
}

func TestH1Pool_ConnectionSlots(t *testing.T) {
	p := &h1Pool{opts: PoolOptions{IdleTimeout: time.Hour}, metrics: &Metrics{}}
	keep := &h1ManagedConn{c: h1SettleConn(t), active: 1}
	gone := &h1ManagedConn{c: h1SettleConn(t)}
	_ = gone.c.Close()
	checkConnectionSlots(t, keep, gone, map[string]func([]*h1ManagedConn) []*h1ManagedConn{
		"target": func(cs []*h1ManagedConn) []*h1ManagedConn { return p.evict(cs, gone, CloseDead) },
		"idle":   p.evictIdle,
		"dead":   p.evictDead,
		"stats":  p.evictDeadSilent,
	})
}

func TestH3Pool_ConnectionSlots(t *testing.T) {
	p := inertH3Pool(PoolOptions{IdleTimeout: time.Hour}, nil)
	keep := &h3ManagedConn{cl: &pickFakeH3{alive: true}, active: 1}
	gone := &h3ManagedConn{cl: &pickFakeH3{}}
	checkConnectionSlots(t, keep, gone, map[string]func([]*h3ManagedConn) []*h3ManagedConn{
		"target": func(cs []*h3ManagedConn) []*h3ManagedConn { return p.evict(cs, gone, CloseDead) },
		"idle":   p.evictIdle,
		"dead":   p.evictDead,
		"stats":  p.evictDeadSilent,
	})
}

func checkConnectionSlots[T any](t *testing.T, keep, gone *T, filters map[string]func([]*T) []*T) {
	t.Helper()
	for name, filter := range filters {
		t.Run(name, func(t *testing.T) {
			slots := []*T{keep, gone}
			got := filter(slots)
			require.Len(t, got, 1)
			assert.Same(t, keep, got[0])
			assert.Nil(t, slots[1])
		})
	}
}
