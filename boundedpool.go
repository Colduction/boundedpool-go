// Package boundedpool provides an exact-capacity object pool with bounded
// atomic probes and quiescent shutdown.
//
// Unlike [sync.Pool], [Pool] retains at most its configured idle capacity.
// [Pool.TryGet] and [Pool.TryPut] use bounded atomic probes. A TryGet miss
// calls the factory supplied to [New]. Without [WithHookOnPut], retained
// hits and TryPut run no caller code or allocations.
// [Pool.Close] rejects new operations and returns retained items.
//
// [sync.Pool]: https://pkg.go.dev/sync#Pool
package boundedpool

import (
	"errors"
	"math/bits"
	"runtime"
	"sync/atomic"
)

// defaultShardFactor is multiplied by [runtime.GOMAXPROCS] to select shard count.
const defaultShardFactor = 2

const (
	slotsPerShard = 64
	maxPowerOfTwo = 1 << (bits.UintSize - 2)
)

const (
	slotEmpty uint32 = iota
	slotFull
	slotBusy
	slotClosed
)

const (
	poolClosed uint32 = iota
	poolOpen
	poolClosing
)

var (
	// ErrInvalidCapacity is returned by [New] for a non-positive capacity.
	ErrInvalidCapacity = errors.New("boundedpool: capacity must be positive")

	// ErrInvalidFactory is returned by [New] for a nil factory.
	ErrInvalidFactory = errors.New("boundedpool: factory must not be nil")

	// ErrInvalidOption is returned by [New] when an [Option] is nil or rejects
	// its value.
	ErrInvalidOption = errors.New("boundedpool: invalid option")

	// ErrUnavailable means [Pool.TryPut] found no slot during its bounded probe.
	// A rejected item remains owned by the caller.
	ErrUnavailable = errors.New("boundedpool: unavailable")

	// ErrClosed means shutdown rejected the operation. A rejected [Pool.TryPut]
	// leaves ownership with the caller.
	ErrClosed = errors.New("boundedpool: closed")
)

// Option configures a [Pool] created by [New].
type Option func(*poolConfig) error

// poolConfig collects options before storage allocation.
type poolConfig struct {
	shardFactor int
	numShards   int
	hookOnPut   any
}

// Pool is an exact-capacity object pool safe for concurrent use.
//
// Successful [Pool.TryGet] and [Pool.TryPut] calls transfer exclusive
// ownership. A failed [Pool.TryPut] leaves ownership with the caller. Do not
// reuse an item after successful TryPut, put one item twice, or copy a Pool
// after first use. Factories and callers must not supply nil items. Use
// pointers for T values containing non-copyable state.
//
// Factories and put hooks must not panic. Recovering such a panic
// leaves an in-progress operation that prevents [Pool.Close] from completing.
//
// The zero value is closed with zero capacity.
type Pool[T any] struct {
	storage   atomic.Pointer[poolStorage[T]]
	closeDone chan struct{}
	cap       int
	shards    int
	state     atomic.Uint32
}

// poolStorage owns pool slots and synchronization state.
type poolStorage[T any] struct {
	factory              func() T
	hookOnPut            func(T)
	wake                 chan struct{}
	shards               []poolShard
	states               []atomic.Uint32
	items                []T
	getCursor, putCursor cursor
	shardMask            int
	shardShift           int
	creating             atomic.Int64
	closing              atomic.Bool
}

// cursor isolates its counter from adjacent counters to avoid false sharing.
type cursor struct {
	value atomic.Uint64
	_     [120]byte
}

// poolShard identifies a contiguous range of at most 64 slots.
type poolShard struct {
	base int
	size int
}

func defaultConfig() poolConfig {
	return poolConfig{shardFactor: defaultShardFactor}
}

// WithShardFactor sets the shard-count target to factor times
// [runtime.GOMAXPROCS]. [WithNumShards] takes precedence.
//
// The final count is a power of two, capped by capacity, and raised when
// needed to keep each shard at most 64 slots.
func WithShardFactor(factor int) Option {
	return func(c *poolConfig) error {
		if factor <= 0 {
			return ErrInvalidOption
		}
		c.shardFactor = factor
		return nil
	}
}

// WithNumShards requests a shard count.
//
// The final count is a power of two, capped by capacity, and raised when
// needed to keep each shard at most 64 slots.
func WithNumShards(numShards int) Option {
	return func(c *poolConfig) error {
		if numShards <= 0 {
			return ErrInvalidOption
		}
		c.numShards = numShards
		return nil
	}
}

// WithHookOnPut sets hook to run on each item accepted by
// [Pool.TryPut], before the item becomes available to [Pool.TryGet]. Typical
// uses include resetting, clearing, or resizing pointer-backed values.
//
// Hook may run concurrently and controls its own blocking and allocations.
// It must not panic or call methods on the same pool. TryPut does not call it
// when returning [ErrUnavailable] or [ErrClosed]. An option created for a type
// other than the pool's T causes [New] to return [ErrInvalidOption].
func WithHookOnPut[T any](hook func(T)) Option {
	return func(c *poolConfig) error {
		if hook == nil {
			return ErrInvalidOption
		}
		c.hookOnPut = hook
		return nil
	}
}

func nextPowerOfTwo(n int) int {
	if n <= 1 {
		return 1
	}
	if n&(n-1) == 0 {
		return n
	}
	if n > maxPowerOfTwo {
		return maxPowerOfTwo
	}
	return 1 << bits.Len(uint(n-1))
}

func prevPowerOfTwo(n int) int {
	if n <= 1 {
		return 1
	}
	return 1 << (bits.Len(uint(n)) - 1)
}

func shardTarget(shardFactor int) int {
	gomaxprocs := runtime.GOMAXPROCS(0)
	if shardFactor > maxPowerOfTwo/gomaxprocs {
		return maxPowerOfTwo
	}
	return gomaxprocs * shardFactor
}

func chooseNumShards(capacity int, cfg poolConfig) int {
	target := cfg.numShards
	if target == 0 {
		target = shardTarget(cfg.shardFactor)
	}
	minimum := 1 + (capacity-1)/slotsPerShard
	if target < minimum {
		target = minimum
	}
	numShards := nextPowerOfTwo(target)
	if numShards > capacity {
		numShards = prevPowerOfTwo(capacity)
	}
	return numShards
}

// New returns an exact-capacity [Pool] configured by opts. Factory creates a
// value when [Pool.TryGet] finds no retained item. It must be safe for
// concurrent calls, must not panic, and must return a usable, non-nil value
// whenever T can be nil.
//
// Factory must not call methods on the same pool. New returns
// [ErrInvalidCapacity] for non-positive capacity, [ErrInvalidFactory] for a
// nil factory, [ErrInvalidOption] for a nil option, and propagates errors
// returned by options.
func New[T any](capacity int, factory func() T, opts ...Option) (*Pool[T], error) {
	if capacity <= 0 {
		return nil, ErrInvalidCapacity
	}
	if factory == nil {
		return nil, ErrInvalidFactory
	}
	cfg := defaultConfig()
	for _, opt := range opts {
		if opt == nil {
			return nil, ErrInvalidOption
		}
		if err := opt(&cfg); err != nil {
			return nil, err
		}
	}
	hookOnPut, ok := cfg.hookOnPut.(func(T))
	if cfg.hookOnPut != nil && !ok {
		return nil, ErrInvalidOption
	}
	numShards := chooseNumShards(capacity, cfg)
	ps := &poolStorage[T]{
		factory:    factory,
		hookOnPut:  hookOnPut,
		shards:     make([]poolShard, numShards),
		states:     make([]atomic.Uint32, capacity),
		items:      make([]T, capacity),
		wake:       make(chan struct{}, 1),
		shardMask:  numShards - 1,
		shardShift: bits.TrailingZeros(uint(numShards)),
	}
	baseCapacity, extraCapacity := capacity/numShards, capacity&(numShards-1)
	var base int
	for i := range ps.shards {
		shardCapacity := baseCapacity
		if i < extraCapacity {
			shardCapacity++
		}
		ps.shards[i].base = base
		ps.shards[i].size = shardCapacity
		base += shardCapacity
	}
	p := &Pool[T]{
		closeDone: make(chan struct{}),
		cap:       capacity,
		shards:    numShards,
	}
	p.storage.Store(ps)
	p.state.Store(poolOpen)
	return p, nil
}

func (ps *poolStorage[T]) notifyClose() {
	if ps.closing.Load() {
		select {
		case ps.wake <- struct{}{}:
		default:
		}
	}
}

func (ps *poolStorage[T]) create() (T, error) {
	var zero T
	ps.creating.Add(1)
	if ps.closing.Load() {
		ps.creating.Add(-1)
		ps.notifyClose()
		return zero, ErrClosed
	}
	item := ps.factory()
	ps.creating.Add(-1)
	ps.notifyClose()
	return item, nil
}

// TryGet removes an idle item when one is available.
//
// A nil error gives the caller exclusive ownership of the result. If no
// retained item is won during the bounded scan, TryGet calls the factory
// supplied to [New]. Factory calls may run concurrently and control their own
// blocking and allocations, but must not panic. [ErrClosed] returns T's zero
// value without calling the factory.
func (p *Pool[T]) TryGet() (T, error) {
	var zero T
	ps := p.storage.Load()
	if ps == nil {
		return zero, ErrClosed
	}
	if ps.closing.Load() {
		return zero, ErrClosed
	}
	ticket := ps.getCursor.value.Add(1) - 1
	start := int(ticket) & ps.shardMask
	offset := int(ticket>>uint(ps.shardShift)) & (slotsPerShard - 1)
	for i := range ps.shards {
		shardIndex := (start + i) & ps.shardMask
		shard := &ps.shards[shardIndex]
		position := (offset + i) % shard.size
		for range shard.size {
			index := shard.base + position
			if ps.states[index].Load() == slotFull && ps.states[index].CompareAndSwap(slotFull, slotBusy) {
				if ps.closing.Load() {
					ps.states[index].Store(slotFull)
					ps.notifyClose()
					return zero, ErrClosed
				}
				item := ps.items[index]
				ps.items[index] = zero
				ps.states[index].Store(slotEmpty)
				ps.notifyClose()
				return item, nil
			}
			position++
			if position == shard.size {
				position = 0
			}
		}
	}
	if ps.closing.Load() {
		return zero, ErrClosed
	}
	return ps.create()
}

// TryPut retains item when a slot is available.
//
// A nil error transfers exclusive ownership to the pool. [ErrUnavailable]
// means no slot was won during the bounded scan; [ErrClosed] means shutdown
// rejected the call. Both errors leave ownership with the caller. Without
// [WithHookOnPut], TryPut runs no caller code or allocations. Item must
// be usable and non-nil whenever T can be nil.
func (p *Pool[T]) TryPut(item T) error {
	ps := p.storage.Load()
	if ps == nil {
		return ErrClosed
	}
	if ps.closing.Load() {
		return ErrClosed
	}
	ticket := ps.putCursor.value.Add(1) - 1
	start := int(ticket) & ps.shardMask
	offset := int(ticket>>uint(ps.shardShift)) & (slotsPerShard - 1)
	for i := range ps.shards {
		shardIndex := (start + i) & ps.shardMask
		shard := &ps.shards[shardIndex]
		position := (offset + i) % shard.size
		for range shard.size {
			index := shard.base + position
			if ps.states[index].Load() == slotEmpty && ps.states[index].CompareAndSwap(slotEmpty, slotBusy) {
				if ps.closing.Load() {
					ps.states[index].Store(slotEmpty)
					ps.notifyClose()
					return ErrClosed
				}
				if ps.hookOnPut != nil {
					ps.hookOnPut(item)
				}
				ps.items[index] = item
				ps.states[index].Store(slotFull)
				ps.notifyClose()
				return nil
			}
			position++
			if position == shard.size {
				position = 0
			}
		}
	}
	if ps.closing.Load() {
		return ErrClosed
	}
	return ErrUnavailable
}

func (ps *poolStorage[T]) drain() []T {
	var count int
	for i := range ps.states {
		for {
			switch ps.states[i].Load() {
			case slotEmpty:
				if !ps.states[i].CompareAndSwap(slotEmpty, slotClosed) {
					continue
				}
			case slotFull:
				if !ps.states[i].CompareAndSwap(slotFull, slotBusy) {
					continue
				}
				if count != i {
					ps.items[count] = ps.items[i]
					var zero T
					ps.items[i] = zero
				}
				count++
				ps.states[i].Store(slotClosed)
			case slotBusy:
				<-ps.wake
				continue
			case slotClosed:
			}
			break
		}
	}
	clear(ps.items[count:])
	if count == 0 {
		return nil
	}
	return ps.items[:count:count]
}

// Close rejects new operations, waits for in-progress transfers, put hooks,
// and factory calls, then returns retained items to the caller. Only
// the winning call returns items and true; losing concurrent calls wait, then
// return nil and false.
//
// Close runs no caller callbacks or allocations; the returned slice reuses pool
// storage. Checked-out and rejected items remain caller-owned. Operations
// overlapping Close either linearize first or return [ErrClosed]. The zero
// value returns nil and false.
func (p *Pool[T]) Close() ([]T, bool) {
	if !p.state.CompareAndSwap(poolOpen, poolClosing) {
		if p.state.Load() == poolClosing {
			<-p.closeDone
		}
		return nil, false
	}
	ps := p.storage.Swap(nil)
	ps.closing.Store(true)
	items := ps.drain()
	for ps.creating.Load() != 0 {
		<-ps.wake
	}
	p.state.Store(poolClosed)
	close(p.closeDone)
	return items, true
}

// Closed reports whether new operations are rejected.
func (p *Pool[T]) Closed() bool {
	return p.storage.Load() == nil
}

// Len returns an approximate number of idle items. Len returns zero once
// [Pool.Closed] reports true.
func (p *Pool[T]) Len() int {
	ps := p.storage.Load()
	if ps == nil {
		return 0
	}
	var total int
	for i := range ps.states {
		if ps.states[i].Load() == slotFull {
			total++
		}
	}
	return total
}

// Cap returns the maximum number of idle items retained by the pool.
func (p *Pool[T]) Cap() int {
	return p.cap
}

// NumShards returns the number of atomic storage shards in the pool.
func (p *Pool[T]) NumShards() int {
	return p.shards
}
