//go:build allocbench

package client

import (
	"context"
	"fmt"
	"testing"

	"github.com/lodgvideon/poseidon-http-client/http1"
)

func BenchmarkAuditH1Release(b *testing.B) {
	for _, n := range []int{1, 64, 1024} {
		b.Run(fmt.Sprintf("connections=%d", n), func(b *testing.B) {
			p := &h1Pool{}
			rs := &h1RunState{}
			for i := 0; i < n; i++ {
				rs.conns = append(rs.conns, &h1ManagedConn{p: p, c: &http1.Conn{}})
			}
			mc := rs.conns[n-1]
			b.ReportAllocs()
			for b.Loop() {
				mc.active = 1
				p.handleRelease(rs, h1ReleaseMsg{mc: mc, keepAlive: true})
			}
			if mc.active != 0 || len(rs.conns) != n || rs.inFlightDials != 0 {
				b.Fatal("unexpected state")
			}
		})
	}
}

func BenchmarkAuditH1ReleaseWithWaiters(b *testing.B) {
	for _, n := range []int{1, 64, 1024} {
		b.Run(fmt.Sprintf("connections=%d", n), func(b *testing.B) {
			p := &h1Pool{opts: PoolOptions{MaxConnsPerHost: n}}
			rs := &h1RunState{}
			for range n {
				rs.conns = append(rs.conns, &h1ManagedConn{p: p, c: &http1.Conn{}, active: 1})
			}
			mc := rs.conns[n-1]
			// One waiter takes the released conn. The other keeps the queue
			// nonempty when ensureDialForWaiters checks for spare capacity.
			first := h1AcquireReq{ctx: context.Background(), reply: make(chan h1AcquireResp, 1)}
			second := h1AcquireReq{ctx: context.Background(), reply: make(chan h1AcquireResp, 1)}
			queue := []h1AcquireReq{first, second}
			b.ReportAllocs()
			for b.Loop() {
				queue[0] = first
				rs.waiters = queue
				p.handleRelease(rs, h1ReleaseMsg{mc: mc, keepAlive: true})
				if resp := <-first.reply; resp.mc != mc || resp.err != nil {
					b.Fatal("unexpected handoff")
				}
			}
			if mc.active != 1 || len(rs.conns) != n || rs.inFlightDials != 0 ||
				len(rs.waiters) != 1 || rs.waiters[0].reply != second.reply {
				b.Fatal("unexpected state")
			}
		})
	}
}
