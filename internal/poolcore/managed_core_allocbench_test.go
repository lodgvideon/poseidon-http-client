//go:build allocbench

package poolcore

import (
	"context"
	"fmt"
	"testing"

	"github.com/lodgvideon/poseidon-http-client/pool"
)

type auditSub struct{}

func (auditSub) Acquire(context.Context) (int, error) { return 1, nil }
func (auditSub) Stats() Stats                         { return Stats{} }
func (auditSub) Close() error                         { return nil }
func (auditSub) Warmup(int)                           {}

func BenchmarkAuditManaged(b *testing.B) {
	for _, n := range []int{1, 8, 64, 256} {
		b.Run(fmt.Sprintf("backends=%d", n), func(b *testing.B) {
			var addrs []Address
			for i := 0; i < n; i++ {
				addr := Address{Host: fmt.Sprintf("worker-%03d", i), Port: 443}
				addrs = append(addrs, addr)
			}
			m, err := NewCore(CoreConfig[auditSub, int, int, int]{
				Resolver:  pool.StaticResolver(addrs...),
				NewSub:    func(Address) auditSub { return auditSub{} },
				ConnOf:    func(v int) int { return v },
				MkRelease: func(auditSub, int) int { return 1 },
			})
			if err != nil {
				b.Fatal(err)
			}
			for _, addr := range addrs {
				m.GetOrCreateSubPool(addr)
			}
			b.ReportAllocs()
			for b.Loop() {
				if _, _, _, err := m.Acquire(context.Background()); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
