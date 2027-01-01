package poolcore

import (
	"context"
	"runtime"
	"testing"
	"time"
	"weak"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Keep the drained queue alive as an idle actor would. Track only the test
// payloads, since unrelated allocations can change the process's live heap.
func TestAuditRetention(t *testing.T) {
	for round := range 2 {
		slots, values := canceledBatch()
		require.Empty(t, pruneExpiredWaiters(slots))
		runtime.GC()
		runtime.GC()
		stale, retained := 0, 0
		for i, w := range slots {
			if w.Ctx != nil || w.Reply != nil {
				stale++
			}
			if values[i].Value() != nil {
				retained++
			}
		}
		runtime.KeepAlive(slots)
		t.Logf("round=%d stale=%d retained=%d", round, stale, retained)
		assert.Zero(t, stale)
		assert.Zero(t, retained)
	}
}

func canceledBatch() ([]AcquireReq, []weak.Pointer[[64 << 10]byte]) {
	type key struct{}
	slots := make([]AcquireReq, 1024)
	values := make([]weak.Pointer[[64 << 10]byte], len(slots))
	for i := range slots {
		value := new([64 << 10]byte)
		values[i] = weak.Make(value)
		ctx, cancel := context.WithCancel(context.WithValue(context.Background(), key{}, value))
		cancel()
		slots[i] = AcquireReq{Ctx: ctx, Reply: make(chan AcquireResp, 1)}
	}
	return slots, values
}

func TestPool_WaiterSlots(t *testing.T) {
	p := &Pool{opts: PoolOptions{DialBackoff: time.Hour}, releaseCh: make(chan ReleaseMsg, 1)}
	mc := &ManagedConn{C: dialFakeConn(t), StreamCap: 1}
	slots := make([]AcquireReq, 4)
	for i := range slots {
		slots[i] = AcquireReq{Ctx: t.Context(), Reply: make(chan AcquireResp, 1)}
	}
	expired, cancel := context.WithCancel(t.Context())
	cancel()
	slots[1].Ctx = expired
	first, dropped, refused, last := slots[0], slots[1], slots[2], slots[3]
	rs := &RunState{Conns: []*ManagedConn{mc}, InFlightDials: 1}
	rs.Waiters = pruneExpiredWaiters(slots)
	assert.Zero(t, slots[3])
	rs.Waiters = p.serveWaiters(rs.Conns, rs.Waiters)
	assert.Zero(t, slots[0])
	p.HandleDialDone(rs, DialResult{Err: ErrDialBackoff})
	assert.Zero(t, slots[1])
	require.Len(t, rs.Waiters, 1)
	require.Equal(t, last.Reply, rs.Waiters[0].Reply)

	// The first caller abandoned its checkout. Its late reply must still
	// return the stream slot so the remaining waiter can use it.
	require.Len(t, first.Reply, 1)
	p.reclaim(first.Reply)
	require.Len(t, p.releaseCh, 1)
	p.HandleRelease(rs, <-p.releaseCh)
	require.Empty(t, rs.Waiters)
	assert.Zero(t, slots[2])
	require.Len(t, dropped.Reply, 1)
	assert.Equal(t, AcquireResp{Err: context.Canceled}, <-dropped.Reply)
	require.Len(t, refused.Reply, 1)
	assert.Equal(t, AcquireResp{Err: ErrDialBackoff}, <-refused.Reply)
	require.Len(t, last.Reply, 1)
	assert.Equal(t, AcquireResp{Mc: mc}, <-last.Reply)
}

func TestPool_ConnectionSlots(t *testing.T) {
	p := testPool(t, PoolOptions{IdleTimeout: time.Hour})
	keep := &ManagedConn{C: dialFakeConn(t), Active: 1}
	gone := &ManagedConn{C: deadConn(t)}
	for name, filter := range map[string]func([]*ManagedConn) []*ManagedConn{
		"target": func(cs []*ManagedConn) []*ManagedConn { return p.evict(cs, gone, CloseDead) },
		"idle":   p.EvictIdle,
		"dead":   p.evictDead,
		"stats":  p.evictDeadSilent,
	} {
		t.Run(name, func(t *testing.T) {
			slots := []*ManagedConn{keep, gone}
			got := filter(slots)
			require.Len(t, got, 1)
			assert.Same(t, keep, got[0])
			assert.Nil(t, slots[1])
		})
	}
}
