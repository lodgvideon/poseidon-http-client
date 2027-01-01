package poolcore

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

type selectionSub func() error

func (s selectionSub) Acquire(context.Context) (int, error) { return 1, s() }
func (selectionSub) Stats() Stats                           { return Stats{} }
func (selectionSub) Warmup(int)                             {}
func (selectionSub) Close() error                           { return nil }

type selectionCore = ManagedCore[selectionSub, int, int, int]

func newSelectionCore(t *testing.T, addrs []Address, selector Selector, attempt func(Address) error) *selectionCore {
	t.Helper()
	mp, err := NewCore(CoreConfig[selectionSub, int, int, int]{
		Resolver:  newScriptedResolver(addrs),
		Selector:  selector,
		DrainMode: DrainLazy,
		NewSub: func(a Address) selectionSub {
			return func() error { return attempt(a) }
		},
		ConnOf:    func(v int) int { return v },
		MkRelease: func(selectionSub, int) int { return 1 },
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = mp.Close() })
	return mp
}

func TestManagedCore_OwnsResolverSnapshots(t *testing.T) {
	first := Address{Host: "2001:db8::1", Port: 443, Attributes: map[string]string{"zone": "east"}}
	next := Address{Host: "2001:db8::2", Port: 443}
	input := []Address{first}
	mp := newSelectionCore(t, input, nil, func(Address) error { return nil })

	// A resolver can reuse its scratch slice after the core takes its copy.
	input[0] = next
	_, _, got, err := mp.Acquire(t.Context())
	require.NoError(t, err)
	require.Equal(t, first, got)

	mp.applySet(input)
	clear(input)
	clear(mp.SnapshotActive())
	_, _, got, err = mp.Acquire(t.Context())
	require.NoError(t, err)
	require.Equal(t, next, got)
}

// Even wrappers around RoundRobin may modify the entire candidate slice.
type clearingSelector struct{ Selector }

func (s clearingSelector) Pick(set []Address, pc PickContext) (Address, error) {
	a, err := s.Selector.Pick(set, pc)
	clear(set)
	return a, err
}

func TestManagedCore_CustomSelectorGetsPrivateSliceOnEveryPick(t *testing.T) {
	a, b := Address{Host: "a"}, Address{Host: "b"}
	mp := newSelectionCore(t, []Address{a, b}, clearingSelector{RoundRobin()}, func(addr Address) error {
		if addr.Host == a.Host {
			return ErrDialBackoff
		}
		return nil
	})
	for range 2 {
		_, _, got, err := mp.Acquire(t.Context())
		require.NoError(t, err)
		require.Equal(t, b, got)
		require.Equal(t, []Address{a, b}, mp.SnapshotActive())
	}
}

func TestManagedCore_RoundRobinRetryOrder(t *testing.T) {
	a := Address{Host: "2001:db8::1", Port: 443}
	b := Address{Host: a.Host, Port: 8443}
	c := Address{Host: "worker", Port: 443}
	addrs := []Address{a, a, b, c}
	var tried []Address
	mp := newSelectionCore(t, addrs, RoundRobin(), func(addr Address) error {
		tried = append(tried, addr)
		return &DialError{Addr: addr.String(), Err: ErrDialBackoff}
	})

	_, _, got, err := mp.Acquire(t.Context())
	// Both copies of a are excluded. Pick number two selects c from [b,c].
	require.Equal(t, []Address{a, c, b}, tried)
	require.Equal(t, b, got)
	require.Equal(t, &DialError{Addr: "[2001:db8::1]:8443", Err: ErrDialBackoff}, err)
	require.Equal(t, addrs, mp.SnapshotActive())
}

func TestManagedCore_RoundRobinRetrySeesResolverUpdate(t *testing.T) {
	a, b := Address{Host: "a"}, Address{Host: "b"}
	var mp *selectionCore
	mp = newSelectionCore(t, []Address{a}, nil, func(addr Address) error {
		if addr.Host == a.Host {
			// A replacement arrives while the first dial is in progress.
			mp.applySet([]Address{b})
			return ErrDialBackoff
		}
		return nil
	})
	first := mp.GetOrCreateSubPool(a)
	_, _, got, err := mp.Acquire(t.Context())
	require.NoError(t, err)
	require.Equal(t, b, got)
	require.Nil(t, mp.GetOrCreateSubPool(a))

	mp.applySet(nil)
	_, _, got, err = mp.Acquire(t.Context())
	require.ErrorIs(t, err, ErrNoAddresses)
	require.Equal(t, Address{}, got)
	mp.applySet([]Address{a})
	require.Same(t, first, mp.GetOrCreateSubPool(a))
}

func TestManagedCore_RoundRobinConcurrentUpdates(t *testing.T) {
	a, b := Address{Host: "a"}, Address{Host: "b"}
	mp := newSelectionCore(t, []Address{a, b}, RoundRobin(), func(Address) error { return nil })
	mp.GetOrCreateSubPool(a)
	mp.GetOrCreateSubPool(b)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 500 {
			mp.applySet([]Address{b})
			mp.applySet([]Address{a, b})
		}
	}()
	defer func() { <-done }()
	for range 1000 {
		_, _, got, err := mp.Acquire(t.Context())
		require.NoError(t, err)
		require.Contains(t, []Address{a, b}, got)
	}
}
