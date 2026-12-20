package boundedpool_test

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/colduction/boundedpool-go"
)

func newBuffer() *bytes.Buffer {
	return new(bytes.Buffer)
}

func newInt() int {
	return 0
}

func TestNew(t *testing.T) {
	pool, err := boundedpool.New(10, newBuffer)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	defer pool.Close()

	if pool.Cap() != 10 || pool.Len() != 0 || pool.Closed() {
		t.Fatalf("new pool state = {cap:%d len:%d closed:%v}", pool.Cap(), pool.Len(), pool.Closed())
	}
	shards := pool.NumShards()
	if shards <= 0 || shards > pool.Cap() || shards&(shards-1) != 0 {
		t.Fatalf("invalid shard count %d", shards)
	}
}

func TestNewErrors(t *testing.T) {
	if _, err := boundedpool.New(0, newInt); !errors.Is(err, boundedpool.ErrInvalidCapacity) {
		t.Fatalf("New(0) error = %v, want ErrInvalidCapacity", err)
	}
	if _, err := boundedpool.New(-1, newInt); !errors.Is(err, boundedpool.ErrInvalidCapacity) {
		t.Fatalf("New(-1) error = %v, want ErrInvalidCapacity", err)
	}
	if _, err := boundedpool.New[int](1, nil); !errors.Is(err, boundedpool.ErrInvalidFactory) {
		t.Fatalf("nil factory error = %v, want ErrInvalidFactory", err)
	}

	var nilHook func(int)
	tests := []struct {
		opt  boundedpool.Option
		name string
	}{
		{name: "nil", opt: nil},
		{name: "shard factor", opt: boundedpool.WithShardFactor(0)},
		{name: "shard count", opt: boundedpool.WithNumShards(0)},
		{name: "nil hook", opt: boundedpool.WithHookOnPut(nilHook)},
		{name: "hook type", opt: boundedpool.WithHookOnPut(func(string) {})},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := boundedpool.New(1, newInt, tc.opt); !errors.Is(err, boundedpool.ErrInvalidOption) {
				t.Fatalf("error = %v, want ErrInvalidOption", err)
			}
		})
	}
}

func TestNewOversized(t *testing.T) {
	if p, err := boundedpool.New(math.MaxInt, newInt); p != nil || err != boundedpool.ErrInvalidCapacity {
		t.Fatalf("New(MaxInt) = (%v, %v)", p, err)
	}
	if p, err := boundedpool.New(math.MaxInt/1024, func() [4096]byte { return [4096]byte{} }); p != nil || err != boundedpool.ErrInvalidCapacity {
		t.Fatalf("New with oversized item storage = (%v, %v)", p, err)
	}
}

func TestNewRepeatedHook(t *testing.T) {
	var calls int
	last := boundedpool.WithHookOnPut(func(int) { calls++ })
	if p, err := boundedpool.New(1, newInt, boundedpool.WithHookOnPut(func(string) {}), last); p != nil || err != boundedpool.ErrInvalidOption {
		t.Fatalf("New accepted a mismatched hook followed by a valid hook, err = %v", err)
	}
	p, err := boundedpool.New(1, newInt, boundedpool.WithHookOnPut(func(int) { t.Fatal("replaced hook called") }), last)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if err := p.TryPut(1); err != nil || calls != 1 {
		t.Fatalf("TryPut error = %v, last hook ran %d times", err, calls)
	}
}

func TestMustNew(t *testing.T) {
	p := boundedpool.MustNew(8, newBuffer, boundedpool.WithNumShards(1), boundedpool.WithHookOnPut((*bytes.Buffer).Reset))
	defer p.Close()

	if p.Cap() != 8 || p.NumShards() != 1 {
		t.Fatalf("capacity = %d, shards = %d, want 8 and 1", p.Cap(), p.NumShards())
	}
	buf, err := p.TryGet()
	if err != nil {
		t.Fatal(err)
	}
	buf.WriteString("hello")
	if err := p.TryPut(buf); err != nil {
		t.Fatal(err)
	}
	if got, err := p.TryGet(); err != nil || got != buf || got.Len() != 0 {
		t.Fatalf("TryGet = (%v, %v), want the same empty buffer", got, err)
	}
}

func TestMustNew_Panics(t *testing.T) {
	check := func(want error, capacity int, factory func() int, opts ...boundedpool.Option) {
		t.Helper()
		defer func() {
			t.Helper()
			if got := recover(); got != want {
				t.Errorf("MustNew panic = %v, want %v", got, want)
			}
		}()
		boundedpool.MustNew(capacity, factory, opts...)
	}
	check(boundedpool.ErrInvalidCapacity, 0, newInt)
	check(boundedpool.ErrInvalidFactory, 1, nil)
	check(boundedpool.ErrInvalidOption, 1, newInt, nil)
}

func TestShardOptions(t *testing.T) {
	p, err := boundedpool.New(64, newInt, boundedpool.WithNumShards(1), boundedpool.WithShardFactor(math.MaxInt))
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if p.NumShards() != 1 {
		t.Fatalf("explicit count overridden by factor: %d", p.NumShards())
	}
	tests := []struct {
		option   boundedpool.Option
		name     string
		capacity int
		want     int
	}{
		{name: "normalize", capacity: 10, option: boundedpool.WithNumShards(3), want: 4},
		{name: "clamp", capacity: 3, option: boundedpool.WithNumShards(64), want: 2},
		{name: "slot limit", capacity: 130, option: boundedpool.WithNumShards(1), want: 4},
		{name: "maximum count", capacity: 7, option: boundedpool.WithNumShards(math.MaxInt), want: 4},
		{name: "maximum factor", capacity: 7, option: boundedpool.WithShardFactor(math.MaxInt), want: 4},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			pool, err := boundedpool.New(tc.capacity, newInt, tc.option)
			if err != nil {
				t.Fatalf("New failed: %v", err)
			}
			defer pool.Close()
			if got := pool.NumShards(); got != tc.want {
				t.Fatalf("NumShards = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestNilItems(t *testing.T) {
	var calls int
	p, err := boundedpool.New(1, func() any {
		return (*bytes.Buffer)(nil)
	}, boundedpool.WithHookOnPut(func(any) { calls++ }))
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range []any{nil, (*int)(nil), []byte(nil), map[int]int(nil), (func())(nil), (chan int)(nil)} {
		if err := p.TryPut(item); err != boundedpool.ErrNilItem {
			t.Fatalf("TryPut(%T) error = %v", item, err)
		}
	}
	if v, err := p.TryGet(); err != boundedpool.ErrNilItem || v != nil {
		t.Fatalf("nil factory result = (%v, %v)", v, err)
	}
	if err := p.TryPut([]byte{}); err != nil || calls != 1 {
		t.Fatalf("non-nil empty slice error = %v, hook calls = %d", err, calls)
	}
	if err := p.TryPut(nil); err != boundedpool.ErrNilItem {
		t.Fatalf("full pool rejected nil with %v", err)
	}
	if items, ok := p.Close(); !ok || len(items) != 1 || items[0].([]byte) == nil {
		t.Fatalf("Close = (%v, %v)", items, ok)
	}
	if err := p.TryPut(nil); err != boundedpool.ErrClosed {
		t.Fatalf("closed pool rejected nil with %v", err)
	}
}

func TestAutomaticReuse(t *testing.T) {
	var calls int
	p, err := boundedpool.New(4096, func() *int {
		calls++
		return new(calls)
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := p.TryPut(nil); err != boundedpool.ErrNilItem {
		t.Fatalf("nil put error = %v", err)
	}
	for round := range 3 {
		item, err := p.TryGet()
		if err != nil || item == nil || *item != round+1 || calls != round+1 {
			t.Fatalf("empty get = (%v, %v), factory calls = %d", item, err, calls)
		}
		for range 8 {
			if err := p.TryPut(item); err != nil {
				t.Fatal(err)
			}
			got, err := p.TryGet()
			if err != nil || got != item || calls != round+1 {
				t.Fatalf("unexpected replacement after reuse, err = %v, factory calls = %d", err, calls)
			}
		}
		for i := range 65 {
			if err := p.TryPut(new(i)); err != nil {
				t.Fatal(err)
			}
		}
		for range 65 {
			if _, err := p.TryGet(); err != nil || calls != round+1 {
				t.Fatalf("unexpected factory call during burst, err = %v, factory calls = %d", err, calls)
			}
		}
	}
	if items, ok := p.Close(); items != nil || !ok {
		t.Fatalf("Close = (%v, %v)", items, ok)
	}
	if item, err := p.TryGet(); item != nil || err != boundedpool.ErrClosed || calls != 3 {
		t.Fatalf("closed get = (%v, %v), factory calls = %d", item, err, calls)
	}
}

func TestReuseAfterConcurrentMiss(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		var calls int
		p := boundedpool.MustNew(128, func() int {
			calls++
			return -1
		}, boundedpool.WithNumShards(2), boundedpool.WithHookOnPut(func(item int) {
			if item == 2 {
				<-release
			}
		}))
		defer p.Close()
		if err := p.TryPut(1); err != nil {
			t.Fatal(err)
		}
		if err := p.TryPut(3); err != nil {
			t.Fatal(err)
		}
		go func() {
			if err := p.TryPut(2); err != nil {
				t.Error(err)
			}
		}()
		synctest.Wait()
		first, err := p.TryGet()
		if err != nil {
			t.Fatal(err)
		}
		second, err := p.TryGet()
		if err != nil || calls != 0 || min(first, second) != 1 || max(first, second) != 3 {
			t.Fatalf("retained gets = (%d, %d, %v), factory calls = %d", first, second, err, calls)
		}
		if got, err := p.TryGet(); err != nil || got != -1 || calls != 1 {
			t.Fatalf("miss = (%d, %v), factory calls = %d", got, err, calls)
		}
		close(release)
		synctest.Wait()
		if got, err := p.TryGet(); err != nil || got != 2 || calls != 1 {
			t.Fatalf("published item = (%d, %v), factory calls = %d", got, err, calls)
		}
	})
}

func TestConcurrentBursts(t *testing.T) {
	p := boundedpool.MustNew(129, newInt, boundedpool.WithNumShards(4))
	defer p.Close()
	for range 50 {
		var got [8]int
		var wg sync.WaitGroup
		start := make(chan struct{})
		for i := range got {
			wg.Go(func() {
				<-start
				if err := p.TryPut(i + 1); err != nil {
					t.Error(err)
				}
			})
			wg.Go(func() {
				<-start
				v, err := p.TryGet()
				if err != nil {
					t.Error(err)
				}
				got[i] = v
			})
		}
		close(start)
		wg.Wait()
		for i, v := range got {
			if v == 0 {
				var err error
				got[i], err = p.TryGet()
				if err != nil {
					t.Fatal(err)
				}
			}
		}
		slices.Sort(got[:])
		for i, v := range got {
			if v != i+1 {
				t.Fatalf("missing or duplicate items %v", got)
			}
		}
		if v, err := p.TryGet(); err != nil || v != 0 || p.Len() != 0 {
			t.Fatalf("after drain, get = (%d, %v), idle = %d", v, err, p.Len())
		}
	}
}

func TestReservedSlotDoesNotHideOtherItems(t *testing.T) {
	for _, capacity := range []int{2, 7, 8, 31, 32, 127, 128} {
		t.Run(strconv.Itoa(capacity), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				release := make(chan struct{})
				p := boundedpool.MustNew(capacity, newInt, boundedpool.WithNumShards(2), boundedpool.WithHookOnPut(func(i int) {
					if i == 0 {
						<-release
					}
				}))
				go func() {
					if err := p.TryPut(0); err != nil {
						t.Error(err)
					}
				}()
				synctest.Wait()
				for i := 1; i < capacity; i++ {
					if err := p.TryPut(i); err != nil {
						t.Fatal(err)
					}
				}
				item, err := p.TryGet()
				if err != nil || item <= 0 || item >= capacity {
					t.Fatalf("get while slot reserved = (%d, %v)", item, err)
				}
				if err := p.TryPut(item); err != nil {
					t.Fatal(err)
				}
				if err := p.TryPut(capacity); err != boundedpool.ErrUnavailable || p.Len() != capacity-1 {
					t.Fatalf("reserved pool overflow = %v, idle = %d", err, p.Len())
				}
				close(release)
				items, first := p.Close()
				if !first || len(items) != capacity {
					t.Fatalf("Close = (%v, %v)", items, first)
				}
				slices.Sort(items)
				for i, v := range items {
					if v != i {
						t.Fatalf("lost or duplicated item at index %d in %v", i, items)
					}
				}
			})
		})
	}
}

func TestTryGetTryPut(t *testing.T) {
	var created int
	pool, err := boundedpool.New(1, func() *bytes.Buffer {
		created++
		return newBuffer()
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	defer pool.Close()

	first, err := pool.TryGet()
	if first == nil || err != nil {
		t.Fatalf("first TryGet = (%v, %v)", first, err)
	}
	second, err := pool.TryGet()
	if second == nil || err != nil {
		t.Fatalf("second TryGet = (%v, %v)", second, err)
	}
	if created != 2 {
		t.Fatalf("factory calls = %d, want 2", created)
	}

	if err = pool.TryPut(first); err != nil {
		t.Fatalf("first TryPut error = %v", err)
	}
	if err = pool.TryPut(second); err != boundedpool.ErrUnavailable {
		t.Fatalf("full TryPut error = %v", err)
	}
	if pool.Len() != 1 {
		t.Fatalf("Len = %d, want 1", pool.Len())
	}

	item, err := pool.TryGet()
	if err != nil || item != first {
		t.Fatalf("TryGet = (%p, %v), want (%p, nil)", item, err, first)
	}
	if created != 2 {
		t.Fatalf("factory calls after retained hit = %d, want 2", created)
	}
	if pool.Len() != 0 {
		t.Fatalf("Len = %d, want 0", pool.Len())
	}
	second.WriteString("caller-owned")
	if second.String() != "caller-owned" {
		t.Fatal("rejected item ownership changed")
	}
}

func TestHookOnPut(t *testing.T) {
	var created, prepared int
	pool, err := boundedpool.New(1, func() *bytes.Buffer {
		created++
		return new(bytes.Buffer)
	}, boundedpool.WithHookOnPut(func(buffer *bytes.Buffer) {
		prepared++
		buffer.Reset()
	}))
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	item, err := pool.TryGet()
	if err != nil || item == nil {
		t.Fatalf("factory TryGet = (%v, %v)", item, err)
	}
	if created != 1 || prepared != 0 {
		t.Fatalf("calls after factory = (created:%d prepared:%d)", created, prepared)
	}

	item.WriteString("dirty")
	if err = pool.TryPut(item); err != nil {
		t.Fatalf("TryPut error = %v", err)
	}
	got, err := pool.TryGet()
	if err != nil || got != item || prepared != 1 {
		t.Fatalf("retained TryGet = (same:%v prepared:%d err:%v)", got == item, prepared, err)
	}
	if got.Len() != 0 {
		t.Fatal("retained item was not reset")
	}
	got.WriteString("retained")
	if err = pool.TryPut(got); err != nil {
		t.Fatalf("second TryPut error = %v", err)
	}
	rejected := bytes.NewBufferString("rejected")
	if err = pool.TryPut(rejected); err != boundedpool.ErrUnavailable {
		t.Fatalf("full TryPut error = %v", err)
	}
	if prepared != 2 || rejected.String() != "rejected" {
		t.Fatalf("rejected item = (prepared:%d value:%q)", prepared, rejected.String())
	}

	items, first := pool.Close()
	if !first || len(items) != 1 || items[0] != got || items[0].Len() != 0 {
		t.Fatalf("Close = (items:%v first:%v)", items, first)
	}
	closed := bytes.NewBufferString("closed")
	if err = pool.TryPut(closed); err != boundedpool.ErrClosed {
		t.Fatalf("closed TryPut error = %v", err)
	}
	if prepared != 2 || closed.String() != "closed" {
		t.Fatalf("closed item = (prepared:%d value:%q)", prepared, closed.String())
	}
}

func TestCallbackExit(t *testing.T) {
	for _, factory := range []bool{false, true} {
		for _, goexit := range []bool{false, true} {
			t.Run(fmt.Sprintf("factory=%t/goexit=%t", factory, goexit), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					release := make(chan struct{})
					abort := func() {
						<-release
						if goexit {
							runtime.Goexit()
						}
						panic("callback")
					}
					p, err := boundedpool.New(2, func() int {
						abort()
						return 0
					}, boundedpool.WithHookOnPut(func(i int) {
						if i == 1 {
							abort()
						}
					}))
					if err != nil {
						t.Fatal(err)
					}
					go func() {
						defer func() {
							if got := recover(); goexit && got != nil || !goexit && got != "callback" {
								t.Errorf("unexpected panic value %v", got)
							}
						}()
						if factory {
							_, err := p.TryGet()
							t.Errorf("factory returned with error %v", err)
						} else {
							t.Errorf("hook returned with error %v", p.TryPut(1))
						}
					}()
					synctest.Wait()
					if err := p.TryPut(2); err != nil {
						t.Fatal(err)
					}
					var winners, done atomic.Int32
					for range 3 {
						go func() {
							items, first := p.Close()
							if first {
								winners.Add(1)
								if !slices.Equal(items, []int{2}) || cap(items) != 1 {
									t.Errorf("Close returned %v with cap %d", items, cap(items))
								}
							} else if items != nil {
								t.Errorf("losing Close returned %v", items)
							}
							done.Add(1)
						}()
					}
					synctest.Wait()
					if !p.Closed() || p.Len() != 0 || done.Load() != 0 {
						t.Error("Close must reject new operations and wait for the callback")
					}
					close(release)
					synctest.Wait()
					if winners.Load() != 1 || done.Load() != 3 {
						t.Errorf("Close winners = %d, completed calls = %d", winners.Load(), done.Load())
					}
				})
			})
		}
	}
}

func TestHookPanicReleasesSlot(t *testing.T) {
	p, err := boundedpool.New(1, newInt, boundedpool.WithHookOnPut(func(i int) {
		if i == 1 {
			panic(i)
		}
	}))
	if err != nil {
		t.Fatal(err)
	}
	func() {
		defer func() {
			if got := recover(); got != 1 {
				t.Fatalf("panic = %v, want 1", got)
			}
		}()
		t.Errorf("hook returned with error %v", p.TryPut(1))
	}()
	if err := p.TryPut(2); err != nil {
		t.Fatalf("slot unavailable after panic: %v", err)
	}
	if items, ok := p.Close(); !ok || !slices.Equal(items, []int{2}) {
		t.Fatalf("Close = (%v, %v)", items, ok)
	}
}

func TestCloseWaitsForCallbacks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const capacity = 127
		hooks, factories := make(chan struct{}), make(chan struct{})
		p, err := boundedpool.New(capacity, func() *int {
			<-factories
			return new(-1)
		}, boundedpool.WithNumShards(1), boundedpool.WithHookOnPut(func(item *int) {
			<-hooks
			*item += 1
		}))
		if err != nil {
			t.Fatal(err)
		}
		for i := range capacity {
			go func() {
				if err := p.TryPut(new(i)); err != nil {
					t.Error(err)
				}
			}()
		}
		synctest.Wait()
		if p.Len() != 0 {
			t.Error("items became visible before their hooks completed")
		}
		if err := p.TryPut(new(int)); err != boundedpool.ErrUnavailable {
			t.Errorf("all slots are reserved, TryPut returned %v", err)
		}
		for range 8 {
			go func() {
				if v, err := p.TryGet(); err != nil || v == nil || *v != -1 {
					t.Errorf("factory get = (%v, %v)", v, err)
				}
			}()
		}
		synctest.Wait()
		var items []*int
		var first bool
		go func() {
			items, first = p.Close()
		}()
		synctest.Wait()
		if !p.Closed() || first {
			t.Error("Close must seal admission and wait for reserved slots")
		}
		for range 3 {
			hooks <- struct{}{}
			synctest.Wait()
			if first {
				t.Error("Close returned with reserved slots")
			}
		}
		close(hooks)
		synctest.Wait()
		if first {
			t.Error("Close returned before the factories completed")
		}
		close(factories)
		synctest.Wait()
		if !first || len(items) != capacity {
			t.Fatalf("Close = (%d items, %v)", len(items), first)
		}
		seen := make([]bool, capacity+1)
		for _, v := range items {
			if v == nil || *v < 1 || *v > capacity || seen[*v] {
				t.Fatalf("unexpected or duplicate item %v", v)
			}
			seen[*v] = true
		}
	})
}

func TestExactCapacityAndCloseDrain(t *testing.T) {
	for _, capacity := range []int{1, 2, 3, 63, 64, 65, 127, 128, 129, 1000} {
		t.Run(strconv.Itoa(capacity), func(t *testing.T) {
			pool, err := boundedpool.New(capacity, newInt, boundedpool.WithNumShards(1))
			if err != nil {
				t.Fatalf("New failed: %v", err)
			}
			for item := range capacity {
				if err := pool.TryPut(item); err != nil {
					t.Fatalf("TryPut(%d) error = %v", item, err)
				}
			}
			if err := pool.TryPut(capacity); err != boundedpool.ErrUnavailable {
				t.Fatalf("overflow TryPut error = %v", err)
			}
			if got := pool.Len(); got != capacity {
				t.Fatalf("Len = %d, want %d", got, capacity)
			}

			items, first := pool.Close()
			if !first || len(items) != capacity || cap(items) != capacity {
				t.Fatalf("Close = (len:%d cap:%d first:%v)", len(items), cap(items), first)
			}
			seen := make([]bool, capacity)
			for _, item := range items {
				if item < 0 || item >= capacity || seen[item] {
					t.Fatalf("invalid or duplicate drained item %d", item)
				}
				seen[item] = true
			}
			if pool.Len() != 0 || !pool.Closed() {
				t.Fatalf("closed pool state = {len:%d closed:%v}", pool.Len(), pool.Closed())
			}
			if again, won := pool.Close(); won || again != nil {
				t.Fatalf("second Close = (%v, %v)", again, won)
			}
		})
	}
}

func FuzzPool(f *testing.F) {
	f.Add(uint16(64), uint8(1), bytes.Repeat([]byte{1}, 63))
	f.Add(uint16(128), uint8(1), bytes.Repeat([]byte{2}, 128))
	for _, capacity := range []uint16{1, 3, 63, 64, 65, 127, 128, 129, 255} {
		f.Add(capacity, uint8(1), []byte{0, 1, 1, 0, 1, 2, 0})
	}
	f.Fuzz(func(t *testing.T, size uint16, shards uint8, ops []byte) {
		capacity := 1 + int((size-1)%256)
		var created, misses int
		p, err := boundedpool.New(capacity, func() int {
			created++
			return -created
		}, boundedpool.WithNumShards(max(1, int(shards))))
		if err != nil {
			t.Fatal(err)
		}
		n := p.NumShards()
		if n < 1 || n > capacity || n&(n-1) != 0 || n*64 < capacity {
			t.Fatalf("invalid shard count %d at capacity %d", n, capacity)
		}
		idle := make(map[int]bool, capacity)
		for i := 1; i <= capacity; i++ {
			if err := p.TryPut(i); err != nil {
				t.Fatal(err)
			}
			idle[i] = true
		}
		for i, op := range ops[:min(len(ops), 512)] {
			if op%3 == 0 {
				item := capacity + i + 1
				err := p.TryPut(item)
				if len(idle) == capacity {
					if err != boundedpool.ErrUnavailable {
						t.Fatalf("full put error = %v", err)
					}
				} else if err != nil {
					t.Fatal(err)
				} else {
					idle[item] = true
				}
			} else {
				if len(idle) == 0 {
					misses++
				}
				item, err := p.TryGet()
				if err != nil || created != misses || len(idle) == 0 && item != -misses || len(idle) != 0 && !idle[item] {
					t.Fatalf("get = (%d, %v), idle = %v, factory calls = %d, want %d", item, err, idle, created, misses)
				}
				delete(idle, item)
			}
			if p.Len() != len(idle) {
				t.Fatalf("Len = %d, want %d", p.Len(), len(idle))
			}
		}
		items, ok := p.Close()
		if !ok || len(items) != len(idle) || cap(items) != len(items) {
			t.Fatalf("Close = (%v, %v), want %v", items, ok, idle)
		}
		for _, item := range items {
			if !idle[item] {
				t.Fatalf("duplicate or unexpected drained item %d", item)
			}
			delete(idle, item)
		}
	})
}

func TestCloseEmpty(t *testing.T) {
	pool, err := boundedpool.New(1, newInt)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	items, first := pool.Close()
	if !first || items != nil {
		t.Fatalf("Close = (%v, %v), want (nil, true)", items, first)
	}
	if item, err := pool.TryGet(); item != 0 || err != boundedpool.ErrClosed {
		t.Fatalf("closed TryGet = (%d, %v)", item, err)
	}
	if err := pool.TryPut(1); err != boundedpool.ErrClosed {
		t.Fatalf("closed TryPut error = %v", err)
	}
}

func TestZeroValuePool(t *testing.T) {
	var pool boundedpool.Pool[int]
	if !pool.Closed() || pool.Len() != 0 || pool.Cap() != 0 || pool.NumShards() != 0 {
		t.Fatalf("zero pool state = {closed:%v len:%d cap:%d shards:%d}", pool.Closed(), pool.Len(), pool.Cap(), pool.NumShards())
	}
	if item, err := pool.TryGet(); item != 0 || err != boundedpool.ErrClosed {
		t.Fatalf("TryGet = (%d, %v)", item, err)
	}
	if err := pool.TryPut(1); err != boundedpool.ErrClosed {
		t.Fatalf("TryPut error = %v", err)
	}
	if items, first := pool.Close(); first || items != nil {
		t.Fatalf("Close = (%v, %v)", items, first)
	}
}

func TestConcurrentCloseHasOneWinner(t *testing.T) {
	pool, err := boundedpool.New(64, newInt)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	for item := range pool.Cap() {
		if err := pool.TryPut(item); err != nil {
			t.Fatalf("prefill error = %v", err)
		}
	}

	const closers = 64
	start := make(chan struct{})
	results := make(chan []int, closers)
	var (
		winners atomic.Int32
		wg      sync.WaitGroup
	)
	for range closers {
		wg.Go(func() {
			<-start
			items, first := pool.Close()
			if first {
				winners.Add(1)
			}
			results <- items
		})
	}
	close(start)
	wg.Wait()
	close(results)

	if got := winners.Load(); got != 1 {
		t.Fatalf("Close winners = %d, want 1", got)
	}
	var drained int
	for items := range results {
		drained += len(items)
	}
	if drained != pool.Cap() {
		t.Fatalf("drained items = %d, want %d", drained, pool.Cap())
	}
}

func TestConcurrentCloseOwnership(t *testing.T) {
	type item struct {
		id    int
		inUse atomic.Bool
	}
	const capacity = 256
	var (
		nextID  atomic.Int64
		retired sync.Map
		cycles  atomic.Int64
		bad     atomic.Bool
		wg      sync.WaitGroup
	)
	factory := func() *item {
		return &item{id: int(nextID.Add(1) - 1)}
	}
	pool, err := boundedpool.New(capacity, factory)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	for range capacity {
		if err := pool.TryPut(factory()); err != nil {
			t.Fatalf("prefill error = %v", err)
		}
	}

	retire := func(value *item) {
		if _, loaded := retired.LoadOrStore(value.id, value); loaded {
			bad.Store(true)
		}
	}
	start := make(chan struct{})
	ready := make(chan struct{})
	const transfers = 10_000
	workers := runtime.GOMAXPROCS(0) * 4
	for range workers {
		wg.Go(func() {
			<-start
			for range transfers {
				value, err := pool.TryGet()
				switch {
				case err == boundedpool.ErrClosed:
					return
				case err != nil:
					bad.Store(true)
					return
				case value == nil:
					bad.Store(true)
					return
				}
				if !value.inUse.CompareAndSwap(false, true) {
					bad.Store(true)
					return
				}
				value.inUse.Store(false)
				switch pool.TryPut(value) {
				case nil:
					if cycles.Add(1) == transfers {
						close(ready)
						runtime.Gosched()
					}
				case boundedpool.ErrUnavailable:
					retire(value)
				case boundedpool.ErrClosed:
					retire(value)
					return
				default:
					bad.Store(true)
					retire(value)
					return
				}
			}
		})
	}
	close(start)

	select {
	case <-ready:
	case <-time.After(5 * time.Second):
		t.Errorf("completed only %d transfers", cycles.Load())
	}
	items, first := pool.Close()
	if !first {
		t.Fatal("first Close lost")
	}
	wg.Wait()
	if bad.Load() {
		t.Fatal("item had concurrent owners")
	}

	total := int(nextID.Load())
	seen := make([]bool, total)
	for _, value := range items {
		if value.id < 0 || value.id >= total || seen[value.id] {
			t.Fatalf("invalid or duplicate closed item %d", value.id)
		}
		seen[value.id] = true
	}
	retired.Range(func(_, stored any) bool {
		value := stored.(*item)
		if value.id < 0 || value.id >= total || seen[value.id] {
			t.Fatalf("invalid or duplicate retired item %d", value.id)
		}
		seen[value.id] = true
		return true
	})
	for id, ok := range seen {
		if !ok {
			t.Fatalf("lost item %d", id)
		}
	}
}

func TestConcurrentValuePublication(t *testing.T) {
	type payload struct {
		sequence uint64
		inverse  uint64
		data     [4]uint64
	}
	makePayload := func(sequence uint64) payload {
		return payload{
			sequence: sequence,
			inverse:  ^sequence,
			data:     [4]uint64{sequence, sequence * 3, sequence ^ 0xa5a5a5a5a5a5a5a5, sequence + 17},
		}
	}
	valid := func(value payload) bool {
		return value.inverse == ^value.sequence &&
			value.data == [4]uint64{value.sequence, value.sequence * 3, value.sequence ^ 0xa5a5a5a5a5a5a5a5, value.sequence + 17}
	}

	const capacity = 256
	var sequence atomic.Uint64
	pool, err := boundedpool.New(capacity, func() payload {
		return makePayload(sequence.Add(1))
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	defer pool.Close()
	for range capacity {
		if err := pool.TryPut(makePayload(sequence.Add(1))); err != nil {
			t.Fatalf("prefill error = %v", err)
		}
	}

	workers := runtime.GOMAXPROCS(0) * 4
	var (
		failures atomic.Int32
		wg       sync.WaitGroup
	)
	for range workers {
		wg.Go(func() {
			for range 3000 {
				value, err := pool.TryGet()
				if err != nil {
					failures.Add(1)
					return
				}
				if !valid(value) {
					failures.Add(1)
					return
				}
				value = makePayload(sequence.Add(1))
				if err = pool.TryPut(value); err != nil && err != boundedpool.ErrUnavailable {
					failures.Add(1)
					return
				}
			}
		})
	}
	wg.Wait()
	if got := failures.Load(); got != 0 {
		t.Fatalf("publication failures = %d", got)
	}
}

func TestValueAllocations(t *testing.T) {
	checkValueAllocations(t, newBuffer())
	checkValueAllocations(t, make([]byte, 0))
	checkValueAllocations(t, [4096]byte{})
	checkValueAllocations(t, struct{}{})
}

func checkValueAllocations[T any](t *testing.T, item T) {
	t.Helper()
	p, err := boundedpool.New(1, func() T { return item }, boundedpool.WithHookOnPut(func(T) {}))
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	allocs := testing.AllocsPerRun(1000, func() {
		if err := p.TryPut(item); err != nil {
			panic(err)
		}
		if _, err := p.TryGet(); err != nil {
			panic(err)
		}
	})
	if allocs > 0 {
		t.Errorf("get/put allocations for %T = %v, want 0", item, allocs)
	}
}

func TestHotPathAllocations(t *testing.T) {
	pool, err := boundedpool.New(1, newInt)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	if err := pool.TryPut(1); err != nil {
		t.Fatalf("prefill error = %v", err)
	}

	hitAllocs := testing.AllocsPerRun(10_000, func() {
		item, err := pool.TryGet()
		if err != nil || pool.TryPut(item) != nil {
			panic("unexpected error")
		}
	})
	if hitAllocs > 0 {
		t.Fatalf("hit allocations = %v, want 0", hitAllocs)
	}

	if err := pool.TryPut(2); err != boundedpool.ErrUnavailable {
		t.Fatalf("full error = %v", err)
	}
	fullAllocs := testing.AllocsPerRun(10_000, func() {
		if pool.TryPut(2) != boundedpool.ErrUnavailable {
			panic("unexpected error")
		}
	})
	if fullAllocs > 0 {
		t.Fatalf("full allocations = %v, want 0", fullAllocs)
	}

	if _, err := pool.TryGet(); err != nil {
		t.Fatalf("drain error = %v", err)
	}
	emptyAllocs := testing.AllocsPerRun(10_000, func() {
		if item, err := pool.TryGet(); item != 0 || err != nil {
			panic("unexpected error")
		}
	})
	if emptyAllocs > 0 {
		t.Fatalf("empty allocations = %v, want 0", emptyAllocs)
	}

	pool.Close()
	closedAllocs := testing.AllocsPerRun(10_000, func() {
		if _, err := pool.TryGet(); err != boundedpool.ErrClosed {
			panic("unexpected error")
		}
		if pool.TryPut(2) != boundedpool.ErrClosed {
			panic("unexpected error")
		}
	})
	if closedAllocs > 0 {
		t.Fatalf("closed allocations = %v, want 0", closedAllocs)
	}
}

func BenchmarkPoolTryGetPut(b *testing.B) {
	const capacity = 1024
	for _, parallelism := range []int{1, 4, 16} {
		b.Run(fmt.Sprintf("Parallelism-%d", parallelism), func(b *testing.B) {
			pool, err := boundedpool.New(capacity, newBuffer)
			if err != nil {
				b.Fatalf("New failed: %v", err)
			}
			defer pool.Close()
			for range capacity {
				if err := pool.TryPut(new(bytes.Buffer)); err != nil {
					b.Fatalf("prefill error = %v", err)
				}
			}
			b.SetParallelism(parallelism)
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					item, err := pool.TryGet()
					if err != nil {
						b.Errorf("TryGet error = %v", err)
						return
					}
					item.Reset()
					if err := pool.TryPut(item); err != nil && err != boundedpool.ErrUnavailable {
						b.Errorf("TryPut error = %v", err)
						return
					}
				}
			})
		})
	}
}

func BenchmarkPoolTryGetPutSerial(b *testing.B) {
	pool, err := boundedpool.New(1, newBuffer)
	if err != nil {
		b.Fatalf("New failed: %v", err)
	}
	defer pool.Close()
	if err := pool.TryPut(new(bytes.Buffer)); err != nil {
		b.Fatalf("prefill error = %v", err)
	}

	b.ReportAllocs()
	for b.Loop() {
		item, err := pool.TryGet()
		if err != nil {
			b.Fatalf("TryGet error = %v", err)
		}
		if err = pool.TryPut(item); err != nil {
			b.Fatalf("TryPut error = %v", err)
		}
	}
}

func BenchmarkPoolTryGetPutSerialHookOnPut(b *testing.B) {
	pool, err := boundedpool.New(1, newBuffer, boundedpool.WithHookOnPut((*bytes.Buffer).Reset))
	if err != nil {
		b.Fatalf("New failed: %v", err)
	}
	defer pool.Close()
	if err := pool.TryPut(new(bytes.Buffer)); err != nil {
		b.Fatalf("prefill error = %v", err)
	}

	b.ReportAllocs()
	for b.Loop() {
		item, err := pool.TryGet()
		if err != nil {
			b.Fatalf("TryGet error = %v", err)
		}
		if err = pool.TryPut(item); err != nil {
			b.Fatalf("TryPut error = %v", err)
		}
	}
}

func BenchmarkPoolTryGetEmpty(b *testing.B) {
	pool, err := boundedpool.New(1024, newInt)
	if err != nil {
		b.Fatalf("New failed: %v", err)
	}
	defer pool.Close()
	b.ReportAllocs()
	for b.Loop() {
		if item, err := pool.TryGet(); item != 0 || err != nil {
			b.Fatalf("TryGet error = %v", err)
		}
	}
}

func BenchmarkPoolSparse(b *testing.B) {
	p, err := boundedpool.New(4096, newBuffer)
	if err != nil {
		b.Fatal(err)
	}
	defer p.Close()
	if err := p.TryPut(newBuffer()); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		item, err := p.TryGet()
		if err != nil || p.TryPut(item) != nil {
			b.Fatal("lost item")
		}
	}
}

func BenchmarkPoolAfterBurst(b *testing.B) {
	for _, remaining := range []int{0, 1} {
		b.Run(fmt.Sprintf("Remaining-%d", remaining), func(b *testing.B) {
			p, err := boundedpool.New(4096, newInt, boundedpool.WithNumShards(64))
			if err != nil {
				b.Fatal(err)
			}
			defer p.Close()
			for i := range 64 {
				if err := p.TryPut(i + 1); err != nil {
					b.Fatal(err)
				}
			}
			for range 64 - remaining {
				if v, err := p.TryGet(); err != nil || v == 0 {
					b.Fatal("lost idle item")
				}
			}
			b.ReportAllocs()
			if remaining == 0 {
				for b.Loop() {
					if v, err := p.TryGet(); err != nil || v != 0 {
						b.Fatal("expected factory result")
					}
				}
			} else {
				for b.Loop() {
					if v, err := p.TryGet(); err != nil || v == 0 || p.TryPut(v) != nil {
						b.Fatal("lost idle item")
					}
				}
			}
		})
	}
}

func BenchmarkPoolLen(b *testing.B) {
	p, err := boundedpool.New(1024, newInt)
	if err != nil {
		b.Fatal(err)
	}
	defer p.Close()
	for i := range p.Cap() / 2 {
		if err := p.TryPut(i); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	for b.Loop() {
		if p.Len() != p.Cap()/2 {
			b.Fatal("wrong idle count")
		}
	}
}

func BenchmarkPoolNew(b *testing.B) {
	for _, n := range []int{1, 64, 1024, 65536} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := boundedpool.New(n, newInt); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkPoolTryPutFull(b *testing.B) {
	pool, err := boundedpool.New(1024, newInt)
	if err != nil {
		b.Fatalf("New failed: %v", err)
	}
	defer pool.Close()
	for item := range pool.Cap() {
		if err := pool.TryPut(item); err != nil {
			b.Fatalf("prefill error = %v", err)
		}
	}
	b.ReportAllocs()
	for b.Loop() {
		if err := pool.TryPut(-1); err != boundedpool.ErrUnavailable {
			b.Fatalf("TryPut error = %v", err)
		}
	}
}

func BenchmarkPoolClosed(b *testing.B) {
	pool, err := boundedpool.New(1, newInt)
	if err != nil {
		b.Fatalf("New failed: %v", err)
	}
	pool.Close()
	b.ReportAllocs()
	for b.Loop() {
		if _, err := pool.TryGet(); err != boundedpool.ErrClosed {
			b.Fatalf("TryGet error = %v", err)
		}
		if err := pool.TryPut(1); err != boundedpool.ErrClosed {
			b.Fatalf("TryPut error = %v", err)
		}
	}
}
