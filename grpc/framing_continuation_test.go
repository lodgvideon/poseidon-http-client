package grpc

import (
	"bytes"
	"encoding/binary"
	"math"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDecoder_BorrowedContinuationReusesBuffer(t *testing.T) {
	const chunk = 16 << 10
	body := bytes.Repeat([]byte("abcd"), chunk)
	wire, err := AppendMessage(nil, body)
	require.NoError(t, err)
	var d decoder
	d.max = len(body)
	var backing *byte
	for range 2 {
		require.True(t, d.PushBorrowed(wire[:chunk], nil))
		_, ok, err := d.Next()
		require.NoError(t, err)
		require.False(t, ok)

		d.Push(wire[chunk : 2*chunk])
		require.Equal(t, len(wire), cap(d.own))
		if backing == nil {
			backing = &d.own[0]
		}
		d.Push(wire[2*chunk : 3*chunk])
		d.Push(wire[3*chunk : 4*chunk])
		_, ok, err = d.Next()
		require.NoError(t, err)
		require.False(t, ok)
		require.Equal(t, len(wire)-prefixLen, d.Pending())

		d.Push(wire[4*chunk:])
		got, ok, err := d.Next()
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, body, got)
		require.Same(t, backing, &d.own[0])
		require.Zero(t, d.Pending())
	}
}

func TestDecoder_BorrowedContinuationGrowingMessages(t *testing.T) {
	t.Run("full frame", func(t *testing.T) { checkGrowingMessages(t, 16<<10, 16<<10) })
	t.Run("split prefix", func(t *testing.T) { checkGrowingMessages(t, 1, 8<<10) })
	t.Run("larger frames", func(t *testing.T) { checkGrowingMessages(t, 32<<10, 64<<10) })
}

func TestDecoder_GrowingBatchOverSingleMessageLimit(t *testing.T) {
	const limit = 8 << 10
	first := bytes.Repeat([]byte("a"), limit)
	for _, split := range []int{1, 2048} {
		d := decoder{max: limit}
		var backing *byte
		for i := range 64 {
			second := bytes.Repeat([]byte("b"), i)
			wire, err := AppendMessage(nil, first)
			require.NoError(t, err)
			wire, err = AppendMessage(wire, second)
			require.NoError(t, err)
			require.True(t, d.PushBorrowed(wire[:split], nil))
			d.Push(wire[split:])
			for _, want := range [][]byte{first, second} {
				got, ok, err := d.Next()
				require.NoError(t, err)
				require.True(t, ok)
				require.Equal(t, want, got)
			}
			require.Zero(t, d.Pending())
			if backing == nil {
				backing = &d.own[0]
			}
			require.Same(t, backing, &d.own[0], "split %d, second body size %d", split, i)
		}
	}
}

// A fixed-size first fragment followed by a slowly growing tail should
// reuse the same allocation across messages on a long-lived stream.
func checkGrowingMessages(t *testing.T, split, start int) {
	t.Helper()
	var d decoder
	var backing *byte
	for size := start; size < start+64; size++ {
		body := bytes.Repeat([]byte{byte(size)}, size)
		wire, err := AppendMessage(nil, body)
		require.NoError(t, err)
		require.True(t, d.PushBorrowed(wire[:split], nil))
		d.Push(wire[split:])
		got, ok, err := d.Next()
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, body, got)
		if backing == nil {
			backing = &d.own[0]
		}
		require.Same(t, backing, &d.own[0], "body size %d", size)
	}
}

func TestDecoder_BorrowedPrefixSplits(t *testing.T) {
	first, err := AppendMessage(nil, []byte("first"))
	require.NoError(t, err)
	wire, err := AppendMessage(nil, []byte("second"))
	require.NoError(t, err)
	wire, err = AppendMessage(wire, []byte("third"))
	require.NoError(t, err)
	for split := 1; split <= prefixLen; split++ {
		var d decoder
		head := append(bytes.Clone(first), wire[:split]...)
		tail := bytes.Clone(wire[split:])
		require.True(t, d.PushBorrowed(head, nil))
		got, ok, err := d.Next()
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, "first", string(got))
		require.Equal(t, split, d.Pending())

		d.Push(tail)
		clear(head)
		clear(tail)
		for _, want := range []string{"second", "third"} {
			got, ok, err = d.Next()
			require.NoError(t, err)
			require.True(t, ok)
			require.Equalf(t, want, string(got), "split at %d", split)
		}
		require.Zero(t, d.Pending())
	}
}

func TestDecoder_BorrowedContinuationBounds(t *testing.T) {
	for _, tc := range []struct {
		name     string
		flag     byte
		declared uint32
		max      int
		received int
		wantErr  error
	}{
		{"tiny continuation", 0, 64 << 10, 0, prefixLen + 1, nil},
		{"compressed", 1, 64, 0, 32, ErrCompressed},
		{"over limit", 0, 64, 63, 32, ErrMessageTooLarge},
		{"large body", 0, 72 << 10, 0, 40 << 10, nil},
		{"max length", 0, math.MaxUint32, 0, 32, ErrMessageTooLarge},
		{"max limit", 0, 128, math.MaxInt, 32, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := decoder{max: tc.max}
			header := binary.BigEndian.AppendUint32([]byte{tc.flag}, tc.declared)
			require.True(t, d.PushBorrowed(header, nil))
			require.Zero(t, cap(d.own))
			d.Push(make([]byte, tc.received-prefixLen))
			// Compare with normal growth for the bytes on hand. Spare bytes
			// from the allocator's size class are independent of the prefix.
			actualOnly := slices.Grow([]byte(nil), tc.received)
			require.Equal(t, cap(actualOnly), cap(d.own))
			require.False(t, d.overLimit())
			_, ok, err := d.Next()
			require.False(t, ok)
			require.ErrorIs(t, err, tc.wantErr)
		})
	}
}
