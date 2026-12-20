# boundedpool-go

[![Go Reference](https://pkg.go.dev/badge/github.com/colduction/boundedpool-go.svg)](https://pkg.go.dev/github.com/colduction/boundedpool-go)
![GitHub License](https://img.shields.io/github/license/Colduction/boundedpool-go)

A generic Go pool with an exact limit on idle items. Call `TryGet` to reuse an item and `TryPut` to return it. The pool selects the search path automatically and calls the factory only on a miss. Retained hits and puts without hooks allocate no pool storage.

## Install

```sh
go get github.com/colduction/boundedpool-go@latest
```

## Quick start

```go
package main

import (
	"bytes"

	"github.com/colduction/boundedpool-go"
)

func main() {
	pool := boundedpool.MustNew(1024,
		func() *bytes.Buffer {
			return new(bytes.Buffer)
		},
		boundedpool.WithHookOnPut((*bytes.Buffer).Reset),
	)

	buf, err := pool.TryGet()
	if err != nil {
		return
	}
	buf.WriteString("hello")
	if err := pool.TryPut(buf); err != nil {
		// Caller still owns buf and may dispose or retry it.
	}

	items, first := pool.Close()
	if first {
		for _, item := range items {
			// Dispose retained items when T owns external resources.
			_ = item
		}
	}
}
```

## Contract

| Call           | Result                                                                                      |
| -------------- | ------------------------------------------------------------------------------------------- |
| `TryGet()`     | Takes an idle item or calls the factory on a miss.                                          |
| `TryPut(item)` | Transfers ownership on success. Returns `ErrUnavailable` if no slot was won.                |
| `Close()`      | Seals the pool, waits for transfers and callbacks, and gives one caller the retained items. |
| `Len()`        | Approximate idle count. Returns zero once `Closed` reports true.                            |
| `Cap()`        | Maximum number of idle items.                                                               |
| `NumShards()`  | Number of storage shards.                                                                   |
| `Closed()`     | Reports whether new operations are rejected.                                                |

`New` allocates space for every slot up front. It rejects non-positive or unaddressable capacities with `ErrInvalidCapacity`, a nil factory with `ErrInvalidFactory`, and invalid options with `ErrInvalidOption`. Choose a capacity that fits available memory. The [Go runtime heap address limits](https://go.dev/src/runtime/malloc.go) are upper bounds. A smaller allocation can still exhaust memory.

`MustNew` accepts the same arguments as `New` and panics with the original error if construction fails. Use `New` when the caller can handle configuration errors.

### Ownership and callbacks

- A successful get gives the caller exclusive ownership. After a successful put, stop using the item until you get it back. Never put an item twice or copy a pool returned by `New` or `MustNew`. Use pointers for values containing mutexes or atomics.
- A rejected put leaves ownership with the caller and skips the hook. A nil item or nil factory result returns `ErrNilItem`, including typed nils inside interfaces. Non-nil empty slices and ordinary zero values are valid. A failed get returns the zero value.
- Factories must return independently usable items. Hooks run after a slot is reserved and before publication. Both callbacks run synchronously, may be invoked concurrently, and control their own blocking and allocations. Avoid recursive operations and never call `Close` on the same pool from a callback.
- If a callback panics or calls `runtime.Goexit`, the pool releases its reservation. Panics propagate. An interrupted hook leaves the item with the caller, including any changes already made.
- Concurrent scans can miss items or slots that are moving between owners. `ErrUnavailable` describes one bounded put attempt. Call `TryGet` and `TryPut` directly. A prior `Len` check cannot guarantee success. `TryGet` can create more live items than `Cap`.

### Shutdown

The zero value is closed. Once shutdown starts, new gets and puts return `ErrClosed`. Admitted operations can finish. A callback that never returns can hold up shutdown indefinitely.

The winning `Close` returns `items, true`, with a nil slice for an empty pool. All other closers wait for the drain and return `nil, false`. Checked-out and rejected items stay with their owners. The drain reuses the backing array and limits the slice capacity to its length. Keeping the slice or any subslice keeps the entire array allocated. Copy the result if you need to keep a small subset for a long time.

## Options

| Option            | Default | Purpose                                                                                |
| ----------------- | ------- | -------------------------------------------------------------------------------------- |
| `WithHookOnPut`   | None    | Prepare each accepted item. Every hook must match the item type. The last one is used. |
| `WithShardFactor` | `2`     | Request a positive multiple of `GOMAXPROCS` shards.                                    |
| `WithNumShards`   | None    | Request an explicit positive count. Overrides the factor.                              |

The pool rounds the shard target up to a power of two, caps it at the largest power of two within capacity, and raises it if needed to keep each shard at most 64 slots. Each shard uses two 64-bit words. In multi-shard pools with at least four slots per shard, the pool spaces these pairs 32 bytes apart to reduce false sharing. It uses 64-byte spacing when there are at most 16 such shards or each shard has at least 16 slots.

## How storage works

Each shard uses two atomic bitmaps, one for empty slots and one for retained items. A claim clears one bit. The owner publishes the destination bit only after finishing the transfer. During shutdown, the closer collects both sets of bits and waits for outstanding owners.

The pool adapts automatically. It starts by checking only the first slot. Before publishing an item elsewhere, a put enables a wider search. In multi-shard pools created with `GOMAXPROCS` above one, taking an item from another slot enables randomized starts.

After a burst, a get that searches more than half the shards before finding an item restores preference for the first slot. On a miss, one caller can check the empty bitmaps and restore the single-slot fast path. A reserved slot or a concurrent put outside the first slot keeps the wider search available. The switch needs no background work, timers, or caller hints.

The search picks a random start and an odd step. Because the shard count is a power of two, every odd step visits all shards before repeating. The [Go scheduler](https://go.dev/src/runtime/proc.go#L8047) uses the same coprime-step principle. A put can recheck bitmap words for slots released during the scan. No reuse order or fairness is guaranteed.

With `S` shards, `C` slots, and `K` retained items, a first-slot hit takes constant work. An empty or full scan and `Len` cost O(S). After switching to randomized starts, a put visits at most `min(C, 2S + floor(S/4))` shard positions. Each operation attempts at most `C` individual slot claims. Draining costs O(S + K) plus time waiting for admitted work. These bounds count probes and item copies, excluding callbacks and retries inside atomic instructions.

The design adapts the atomic bit reservations used in [Linux sbitmap](https://github.com/torvalds/linux/blob/master/lib/sbitmap.c) and [DynaSOAr, Algorithm 6](https://doi.org/10.4230/LIPIcs.ECOOP.2019.17). Publication uses [Go's atomic memory ordering](https://go.dev/ref/mem#atomic). Unlike [sync.Pool](https://pkg.go.dev/sync#Pool), this pool retains idle values across garbage collections until they are taken or drained.

## License

GNU Lesser General Public License v2.1. See [LICENSE](LICENSE).
