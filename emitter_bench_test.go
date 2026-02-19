package emitter

import (
	"fmt"
	"runtime"
	"sync/atomic"
	"testing"
)

func BenchmarkWildcardEmit(b *testing.B) {
	e := NewEmitter[int]()
	const patternCount = 256
	for i := 0; i < patternCount; i++ {
		e.On(fmt.Sprintf("room.%d.*", i), func(payload int) {})
	}

	for i := 0; i < patternCount; i++ {
		e.On("room.*.st*us", func(payload int) {})
	}
	matchingEvent := "room.42.status"
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		e.Emit(matchingEvent, i)
	}
}

func BenchmarkExactEmit(b *testing.B) {
	e := NewEmitter[int]()
	const listenerCount = 512
	for i := 0; i < listenerCount; i++ {
		e.On("room.status", func(payload int) {})
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		e.Emit("room.status", i)
	}
}

func BenchmarkMixedEmit(b *testing.B) {
	e := NewEmitter[int]()
	const exactCount = 256
	const wildcardCount = 256

	for i := 0; i < exactCount; i++ {
		e.On("room.status", func(payload int) {})
	}
	for i := 0; i < wildcardCount; i++ {
		e.On(fmt.Sprintf("room.%d.*", i), func(payload int) {})
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		e.Emit("room.status", i)
	}
}

func BenchmarkExactEmitManyKeys(b *testing.B) {
	e := NewEmitter[int]()
	const keyCount = 4096
	for i := 0; i < keyCount; i++ {
		e.On(fmt.Sprintf("room.%d.status", i), func(payload int) {})
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		e.Emit("room.42.status", i)
	}
}

func BenchmarkAsyncEmitReturn(b *testing.B) {
	listenerCounts := []int{1, 8, 64, 256}
	modes := []struct {
		name  string
		setup asyncBenchSetup
	}{
		{
			name:  "async_unbounded",
			setup: asyncUnboundedSetup,
		},
		{
			name:  "async_pool_8",
			setup: asyncPoolSetup(8, 256),
		},
	}

	for _, mode := range modes {
		for _, listeners := range listenerCounts {
			b.Run(fmt.Sprintf("%s/listeners=%d", mode.name, listeners), func(b *testing.B) {
				e := NewEmitter[int]()
				mode.setup(e)
				for i := 0; i < listeners; i++ {
					e.On("work", func(payload int) {})
				}

				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					e.Emit("work", i)
				}
			})
		}
	}
}

func BenchmarkAsyncEndToEnd(b *testing.B) {
	listenerCounts := []int{1, 8, 64, 256}
	modes := []struct {
		name  string
		setup asyncBenchSetup
	}{
		{
			name:  "async_unbounded",
			setup: asyncUnboundedSetup,
		},
		{
			name:  "async_pool_8",
			setup: asyncPoolSetup(8, 256),
		},
	}

	for _, mode := range modes {
		for _, listeners := range listenerCounts {
			b.Run(fmt.Sprintf("%s/listeners=%d", mode.name, listeners), func(b *testing.B) {
				e := NewEmitter[int]()
				mode.setup(e)
				var completed atomic.Int64
				for i := 0; i < listeners; i++ {
					e.On("work", func(payload int) {
						completed.Add(1)
					})
				}

				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					start := completed.Load()
					target := start + int64(listeners)
					e.Emit("work", i)
					for completed.Load() < target {
						runtime.Gosched()
					}
				}
			})
		}
	}
}

type asyncBenchSetup func(*TypedEmitter[int])

func asyncUnboundedSetup(e *TypedEmitter[int]) {
	e.SetDispatchMode(DispatchAsync)
	e.SetAsyncWorkerPool(0, 0)
}

func asyncPoolSetup(workers, queueSize int) asyncBenchSetup {
	return func(e *TypedEmitter[int]) {
		e.SetDispatchMode(DispatchAsync)
		e.SetAsyncWorkerPool(workers, queueSize)
	}
}
