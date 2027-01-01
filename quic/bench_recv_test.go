//go:build allocbench

package quic

import (
	"fmt"
	"runtime"
	"testing"
)

// Reassembly owns the bytes it buffers, so these benchmarks run separately
// from the zero-allocation gate:
//
//	go test -tags=allocbench -run=^$ -bench=BenchmarkAudit -benchmem ./quic
//
// BenchmarkAuditGap compares in-order delivery with the same run of 1 KiB
// chunks buffered behind a missing first chunk.
func BenchmarkAuditGap(b *testing.B) {
	const size = 1024
	data := make([]byte, size)
	for _, n := range []int{1, 8, 32, 64, 128} {
		for _, gap := range []bool{false, true} {
			b.Run(fmt.Sprintf("chunks=%d/gap=%t", n, gap), func(b *testing.B) {
				start := 0
				if gap {
					start = 1
				}
				b.ReportAllocs()
				for b.Loop() {
					var r recvStream
					for i := range n {
						if err := r.receive(uint64((i+start)*size), data, false); err != nil {
							b.Fatal(err)
						}
					}
					if gap && (len(r.pending) != 1 || len(r.pending[0].data) != n*size) {
						b.Fatalf("want one buffered range of %d bytes", n*size)
					}
					if !gap && len(r.data) != n*size {
						b.Fatalf("received %d contiguous bytes, want %d", len(r.data), n*size)
					}
					runtime.KeepAlive(&r)
				}
			})
		}
	}
}

// BenchmarkAuditDuplicate resends 1 KiB inside an existing 128 KiB range.
func BenchmarkAuditDuplicate(b *testing.B) {
	var r recvStream
	if err := r.receive(1024, make([]byte, 128<<10), false); err != nil {
		b.Fatal(err)
	}
	data := make([]byte, 1024)
	b.ReportAllocs()
	for b.Loop() {
		if err := r.receive(2048, data, false); err != nil {
			b.Fatal(err)
		}
	}
	runtime.KeepAlive(&r)
}
