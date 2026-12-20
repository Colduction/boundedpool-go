// Package boundedpool provides a concurrent object pool with exact idle
// capacity, bounded atomic probes and quiescent shutdown.
//
// [Pool.TryPut] retains idle items across garbage collections. [Pool.TryGet]
// reuses them automatically and calls the factory only on a miss.
package boundedpool

import (
	"errors"
	"math/bits"
	"math/rand/v2"
	"reflect"
	"runtime"
	"sync"
	"sync/atomic"
)

const (
	slotsPerShard   = 64
	minPaddedWidth  = 4
	fullLineWidth   = 16
	smallShardLimit = 16
)

var (
	// ErrInvalidCapacity means the capacity is non-positive or the required
	// storage exceeds the address space.
	ErrInvalidCapacity = errors.New("boundedpool: invalid capacity")

	// ErrInvalidFactory means the factory passed to [New] or [MustNew] is nil.
	ErrInvalidFactory = errors.New("boundedpool: factory must not be nil")

	// ErrInvalidOption means an [Option] is nil or invalid for this pool.
	ErrInvalidOption = errors.New("boundedpool: invalid option")

	// ErrNilItem means a caller or factory supplied a nil item, including
	// a typed nil stored in an interface.
	ErrNilItem = errors.New("boundedpool: nil item")

	// ErrUnavailable means [Pool.TryPut] won no slot during its bounded scan.
	ErrUnavailable = errors.New("boundedpool: unavailable")

	// ErrClosed means shutdown rejected the operation.
	ErrClosed = errors.New("boundedpool: closed")
)

// Option configures a [Pool] created by [New] or [MustNew].
type Option func(*poolConfig) error

type poolConfig struct {
	hookOnPut   any
	shardFactor int
	numShards   int
}

// Pool is a concurrent object pool. Capacity bounds idle items only.
// The zero value is closed with zero capacity. Do not copy a pool
// returned by [New] or [MustNew].
//
// A successful get or put transfers exclusive ownership. A failed put
// leaves the item with the caller. Never put the same item twice or use
// it after a successful put. Use pointers for non-copyable values.
//
// Empty slots and retained items occupy disjoint bitmaps in each shard.
// Clearing the bit gives one operation exclusive access until it publishes
// a bit again. [Pool.Close] seals admission and collects both sets of bits,
// waiting for outstanding owners before reusing the storage. The winning
// closer registers each wait before rechecking the shard or factory count.
// One signal per wait suffices because every wakeup rechecks the condition.
//
// A long search restores preference for the first slot. After a miss a
// single caller can check the empty bitmaps to restore first-slot-only
// searches. Puts outside that slot mark a wider search as necessary before
// publication. Clearing the check flag preserves any such concurrent mark.
//
// The reservation step adapts Algorithm 6 of [DynaSOAr] (Springer and
// Masuhara, 2019) to two disjoint sets and bounded probes.
//
// [DynaSOAr]: https://doi.org/10.4230/LIPIcs.ECOOP.2019.17
type Pool[T any] struct {
	storage   atomic.Pointer[poolStorage[T]]
	closeDone sync.WaitGroup
	cap       int
	shards    int
	kind      reflect.Kind
}

type poolStorage[T any] struct {
	factory   func() T
	hookOnPut func(T)
	shards    []poolShard
	items     []T
	creating  atomic.Int64
	extra     int
	wake      sync.WaitGroup
	waiting   atomic.Bool
	mode      atomic.Uint32
	width     uint8
	shift     uint8
	parallel  bool
}

const (
	empty = iota
	full
)

const (
	scanAll uint32 = 1 << iota
	distribute
	checkingEmpty
	firstOnly   = 0
	randomStart = scanAll | distribute
)

type poolShard [2]atomic.Uint64

// WithShardFactor requests factor times [runtime.GOMAXPROCS] shards.
// The factor must be positive and defaults to 2. [WithNumShards] takes
// precedence.
func WithShardFactor(factor int) Option {
	return func(c *poolConfig) error {
		if factor <= 0 {
			return ErrInvalidOption
		}
		c.shardFactor = factor
		return nil
	}
}

// WithNumShards requests a positive shard count. [New] rounds the target
// up to a power of two, caps it at the largest power of two within capacity
// and ensures each shard holds at most 64 items.
func WithNumShards(numShards int) Option {
	return func(c *poolConfig) error {
		if numShards <= 0 {
			return ErrInvalidOption
		}
		c.numShards = numShards
		return nil
	}
}

// WithHookOnPut runs hook after [Pool.TryPut] reserves a slot and before
// publishing the item. Rejected puts skip the hook. A hook can reset or
// resize pointer-backed values. It must be non-nil, match the item type,
// support concurrent calls and never call [Pool.Close] on the same pool.
// The last valid hook replaces earlier hooks.
//
// If the hook panics or calls [runtime.Goexit], the slot is released.
// The caller retains ownership, including any changes made by the hook.
// Panics propagate to the caller.
func WithHookOnPut[T any](hook func(T)) Option {
	return func(c *poolConfig) error {
		if _, ok := c.hookOnPut.(func(T)); !ok || hook == nil {
			return ErrInvalidOption
		}
		c.hookOnPut = hook
		return nil
	}
}

func storageLimit() uint64 {
	switch {
	case runtime.GOARCH == "wasm":
		return 1<<32 - 1
	case runtime.GOARCH == "mips" || runtime.GOARCH == "mipsle":
		return 1<<31 - 1
	case runtime.GOOS == "ios" && runtime.GOARCH == "arm64":
		return 1<<40 - 1
	}
	return 1<<min(bits.UintSize, 48) - 1
}

// New allocates a [Pool] with room for exactly capacity idle items.
// It returns [ErrInvalidCapacity] for non-positive or unaddressable sizes,
// [ErrInvalidFactory] for a nil factory and [ErrInvalidOption] for a nil
// or invalid option. Callers must budget memory for all slots up front.
//
// The factory must support concurrent calls and produce usable, non-nil
// items. It must never call [Pool.Close] on the same pool. A panic
// propagates after the pool releases its factory reservation.
func New[T any](capacity int, factory func() T, opts ...Option) (*Pool[T], error) {
	if capacity <= 0 {
		return nil, ErrInvalidCapacity
	}
	if factory == nil {
		return nil, ErrInvalidFactory
	}
	var hook func(T)
	factor, target := 2, 0
	if len(opts) != 0 {
		cfg := poolConfig{shardFactor: factor, hookOnPut: hook}
		for _, opt := range opts {
			if opt == nil {
				return nil, ErrInvalidOption
			}
			if err := opt(&cfg); err != nil {
				return nil, err
			}
		}
		hook = cfg.hookOnPut.(func(T))
		target = cfg.numShards
		factor = cfg.shardFactor
	}
	procs := runtime.GOMAXPROCS(0)
	if target == 0 {
		target = capacity
		if factor <= capacity/procs {
			target = factor * procs
		}
	}
	target = max(target, 1+(capacity-1)/slotsPerShard)
	n := 1 << min(bits.Len(uint(target-1)), bits.Len(uint(capacity))-1)
	size, extra := capacity/n, capacity&(n-1)
	var shift uint8
	if n > 1 && (size >= fullLineWidth || size >= minPaddedWidth && n <= smallShardLimit) {
		shift = 2
	} else if n > 1 && size >= minPaddedWidth {
		shift = 1
	}
	itemType := reflect.TypeFor[T]()
	limit := storageLimit()
	shardBytes := uint64(reflect.TypeFor[poolShard]().Size())
	count := n << shift
	if uint64(count) > limit/shardBytes || uint64(itemType.Size()) > (limit-uint64(count)*shardBytes)/uint64(capacity) {
		return nil, ErrInvalidCapacity
	}
	ps := &poolStorage[T]{
		factory:   factory,
		hookOnPut: hook,
		shards:    make([]poolShard, count),
		width:     uint8(size),
		extra:     extra,
		shift:     shift,
		parallel:  n > 1 && procs > 1,
		items:     make([]T, capacity),
	}
	for i := range n {
		width := size
		if i < extra {
			width++
		}
		ps.shards[i<<shift][empty].Store(uint64(1)<<width - 1)
	}
	p := &Pool[T]{cap: capacity, shards: n, kind: itemType.Kind()}
	p.closeDone.Add(1)
	p.storage.Store(ps)
	return p, nil
}

// MustNew creates a [Pool] like [New] and panics with any error [New] returns.
func MustNew[T any](capacity int, factory func() T, opts ...Option) *Pool[T] {
	p, err := New(capacity, factory, opts...)
	if err != nil {
		panic(err)
	}
	return p
}

func (ps *poolStorage[T]) claim(src int) (*poolShard, uint64, int) {
	mode := ps.mode.Load()
	budget := len(ps.items)
	if mode != randomStart {
		shard := &ps.shards[0]
		word := &shard[src]
		if len(ps.items) == 1 {
			if word.Load() == 0 {
				return nil, 0, 0
			}
			return shard, word.Swap(0), 0
		}
		if word.Load()&1 != 0 && word.And(^uint64(1))&1 != 0 {
			return shard, 1, 0
		}
		if mode == firstOnly && src == full {
			return nil, 0, 0
		}
		budget--
	}
	n := len(ps.shards) >> ps.shift
	next, step := 0, 1
	if n > 1 {
		r := rand.Uint64()
		next = int(r) & (n - 1)
		step = int(r>>32)&(n-1) | 1
	}
	limit := n
	if mode == randomStart && src == empty {
		limit = min(len(ps.items), 2*n+n/4)
	}
	for probe, index := 0, next; probe < limit; probe, index = probe+1, (index+step)&(n-1) {
		shard := &ps.shards[index<<ps.shift]
		word := &shard[src]
		old := word.Load()
		candidates := old
		if candidates == 0 {
			continue
		}
		if mode != randomStart && index == 0 {
			candidates &^= 1
		}
		for candidates != 0 {
			bit := candidates & -candidates
			if word.CompareAndSwap(old, old&^bit) {
				if src == full && mode == scanAll && ps.parallel {
					ps.mode.CompareAndSwap(scanAll, randomStart)
				} else if src == full && mode == randomStart && probe >= n/2 {
					ps.mode.CompareAndSwap(randomStart, scanAll)
				}
				return shard, bit, index*int(ps.width) + min(index, ps.extra) + bits.TrailingZeros64(bit)
			}
			budget--
			if budget == 0 {
				return nil, 0, 0
			}
			old = word.Load()
			candidates &= old
		}
	}
	if src == full && mode&checkingEmpty == 0 && n > 1 && ps.mode.CompareAndSwap(mode, checkingEmpty) {
		var free int
		for i := range n {
			free += bits.OnesCount64(ps.shards[i<<ps.shift][empty].Load())
		}
		if free == len(ps.items) {
			ps.mode.And(^checkingEmpty)
		} else {
			ps.mode.Store(scanAll)
		}
	}
	return nil, 0, 0
}

func (ps *poolStorage[T]) notifyClose() {
	if ps.waiting.Load() {
		ps.signal()
	}
}

func (ps *poolStorage[T]) signal() {
	if ps.waiting.Swap(false) {
		ps.wake.Done()
	}
}

func (ps *poolStorage[T]) wait(shard *poolShard) {
	ps.wake.Add(1)
	ps.waiting.Store(true)
	if shard == nil && ps.creating.Load() == 0 ||
		shard != nil && shard[empty].Load()|shard[full].Load() != 0 {
		ps.signal()
	}
	ps.wake.Wait()
}

func canBeNil(kind reflect.Kind) bool {
	switch kind {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice, reflect.UnsafePointer:
		return true
	}
	return false
}

func nilItem(item any) bool {
	v := reflect.ValueOf(item)
	return !v.IsValid() || canBeNil(v.Kind()) && v.IsNil()
}

// TryGet automatically reuses an idle item or calls the factory on a miss.
// A factory call can block or allocate. [ErrClosed] returns the
// zero value without calling the factory. A nil factory result returns the
// zero value and [ErrNilItem].
func (p *Pool[T]) TryGet() (item T, err error) {
	ps := p.storage.Load()
	if ps == nil {
		return item, ErrClosed
	}
	shard, bit, index := ps.claim(full)
	if bit == 0 {
		return p.create(ps)
	}
	if p.storage.Load() == nil {
		shard[full].Or(bit)
		ps.notifyClose()
		return item, ErrClosed
	}
	item, ps.items[index] = ps.items[index], item
	shard[empty].Or(bit)
	ps.notifyClose()
	return item, nil
}

func (p *Pool[T]) create(ps *poolStorage[T]) (T, error) {
	var zero T
	ps.creating.Add(1)
	defer func() {
		if ps.creating.Add(-1) == 0 {
			ps.notifyClose()
		}
	}()
	if p.storage.Load() == nil {
		return zero, ErrClosed
	}
	item := ps.factory()
	if canBeNil(p.kind) && nilItem(item) {
		return zero, ErrNilItem
	}
	return item, nil
}

// TryPut transfers item to the pool on success. It returns [ErrUnavailable]
// if the bounded scan wins no slot or [ErrClosed] if shutdown rejected the
// call. An open pool rejects nil items with [ErrNilItem] before calling
// the hook. Errors leave the item with the caller.
//
// Under contention the scan can revisit shard bitmaps to find newly
// released slots. It attempts at most [Pool.Cap] individual claims.
func (p *Pool[T]) TryPut(item T) error {
	if p.storage.Load() == nil {
		return ErrClosed
	}
	return p.put(item)
}

func (p *Pool[T]) put(item T) error {
	if p.kind == reflect.Pointer {
		var zero T
		if any(item) == any(zero) {
			return ErrNilItem
		}
	} else if canBeNil(p.kind) && nilItem(item) {
		return ErrNilItem
	}
	ps := p.storage.Load()
	if ps == nil {
		return ErrClosed
	}
	shard, bit, index := ps.claim(empty)
	if p.storage.Load() == nil {
		if bit != 0 {
			shard[empty].Or(bit)
			ps.notifyClose()
		}
		return ErrClosed
	}
	if bit == 0 {
		return ErrUnavailable
	}
	if ps.hookOnPut != nil {
		defer func() {
			if bit != 0 {
				shard[empty].Or(bit)
				ps.notifyClose()
			}
		}()
		ps.hookOnPut(item)
	}
	ps.items[index] = item
	if index != 0 && ps.mode.Load()&scanAll == 0 {
		ps.mode.Or(scanAll)
	}
	shard[full].Or(bit)
	bit = 0
	ps.notifyClose()
	return nil
}

// Close rejects new operations, waits for admitted transfers and callbacks,
// and returns the retained items and true to a single caller. Concurrent
// callers wait for the drain and return nil and false. Closing a zero-value
// pool returns nil and false.
//
// The returned slice reuses pool storage, has capacity equal to its length
// and is nil when empty. A non-empty slice keeps the entire backing array
// alive. Checked-out and rejected items remain caller-owned.
// A callback that never finishes prevents shutdown from completing.
func (p *Pool[T]) Close() ([]T, bool) {
	ps := p.storage.Swap(nil)
	if ps == nil {
		p.closeDone.Wait()
		return nil, false
	}
	var count, base int
	for i := range p.shards {
		width := int(ps.width)
		if i < ps.extra {
			width++
		}
		shard := &ps.shards[i<<ps.shift]
		var free, retained uint64
		for {
			free |= shard[empty].Swap(0)
			retained |= shard[full].Swap(0)
			if bits.OnesCount64(free|retained) == width {
				break
			}
			ps.wait(shard)
		}
		for ; retained != 0; retained &= retained - 1 {
			index := base + bits.TrailingZeros64(retained)
			if count != index {
				ps.items[count] = ps.items[index]
				var zero T
				ps.items[index] = zero
			}
			count++
		}
		base += width
	}
	for ps.creating.Load() != 0 {
		ps.wait(nil)
	}
	p.closeDone.Done()
	if count == 0 {
		return nil, true
	}
	return ps.items[:count:count], true
}

// Closed reports whether new operations are rejected.
func (p *Pool[T]) Closed() bool {
	return p.storage.Load() == nil
}

// Len returns an approximate idle count, or zero once [Pool.Closed]
// reports true. It reads one word per shard.
func (p *Pool[T]) Len() int {
	ps := p.storage.Load()
	if ps == nil {
		return 0
	}
	stride := 1 << ps.shift
	var total int
	for i := range p.shards {
		total += bits.OnesCount64(ps.shards[i*stride][full].Load())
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
