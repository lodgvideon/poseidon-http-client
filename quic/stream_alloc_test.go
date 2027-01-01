//go:build !race

package quic

import "testing"

func TestRecvStream_DuplicateGapAllocs(t *testing.T) {
	var r recvStream
	if err := r.receive(1024, make([]byte, 128<<10), false); err != nil {
		t.Fatal(err)
	}
	data := make([]byte, 1024)
	allocs := testing.AllocsPerRun(100, func() {
		if err := r.receive(2048, data, false); err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Errorf("duplicate inside a buffered range allocated %.2f objects, want 0", allocs)
	}
}
