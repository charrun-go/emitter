package emitter

import (
	"bytes"
	"log"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestGenericEmitterDeliverPayload(t *testing.T) {
	e := NewEmitter[int]()
	e.SetDispatchMode(DispatchSync)
	var called atomic.Int32
	listener := e.On("foo", func(payload int) {
		if payload != 42 {
			t.Fatalf("expected 42, got %d", payload)
		}
		called.Add(1)
	})
	if listener == nil {
		t.Fatal("expected listener handle")
	}
	e.Emit("foo", 42)
	if called.Load() != 1 {
		t.Fatalf("handler was invoked %d times, want 1", called.Load())
	}
	e.Emit("bar", 99)
	if called.Load() != 1 {
		t.Fatalf("unexpected invocation after emitting other event: %d", called.Load())
	}
}

func TestTypedEmitterOn(t *testing.T) {
	e := NewEmitter[int]()
	e.SetDispatchMode(DispatchSync)
	var called atomic.Int32

	listener := e.On("typed", func(payload int) {
		if payload != 11 {
			t.Fatalf("expected 11, got %d", payload)
		}
		called.Add(1)
	})
	if listener == nil {
		t.Fatal("expected listener handle")
	}

	e.Emit("typed", 11)
	if called.Load() != 1 {
		t.Fatalf("handler was invoked %d times, want 1", called.Load())
	}
}

func TestGenericEmitterCancel(t *testing.T) {
	e := NewEmitter[string]()
	e.SetDispatchMode(DispatchSync)
	var called atomic.Int32
	listener := e.On("ping", func(payload string) {
		called.Add(1)
	})
	if listener == nil {
		t.Fatal("expected listener handle")
	}
	e.Cancel(listener)
	e.Emit("ping", "pong")
	if called.Load() != 0 {
		t.Fatalf("handler invoked after cancel: %d", called.Load())
	}
}

func TestGenericEmitterConcurrentEmit(t *testing.T) {
	e := NewEmitter[int]()
	e.SetDispatchMode(DispatchSync)
	const listeners = 4
	const emissions = 200
	var invoked atomic.Int64
	for i := 0; i < listeners; i++ {
		e.On("count", func(payload int) {
			if payload < 0 {
				t.Fatalf("unexpected negative payload %d", payload)
			}
			invoked.Add(1)
		})
	}

	var wg sync.WaitGroup
	wg.Add(emissions)
	for i := 0; i < emissions; i++ {
		go func(payload int) {
			defer wg.Done()
			e.Emit("count", payload)
		}(i)
	}
	wg.Wait()

	expected := int64(listeners * emissions)
	if invoked.Load() != expected {
		t.Fatalf("expected %d handler invocations, got %d", expected, invoked.Load())
	}
}

func TestAnyEmitterAcceptsConcreteIntHandler(t *testing.T) {
	e := NewEmitter[any]()
	e.SetDispatchMode(DispatchSync)
	var called atomic.Int32

	listener := e.On("count", func(payload int) {
		if payload != 9 {
			t.Fatalf("expected 9, got %d", payload)
		}
		called.Add(1)
	})
	if listener == nil {
		t.Fatal("expected listener handle")
	}

	e.Emit("count", 9)
	if called.Load() != 1 {
		t.Fatalf("handler was invoked %d times, want 1", called.Load())
	}
}

func TestAnyEmitterAssertIntInHandler(t *testing.T) {
	e := NewEmitter[any]()
	e.SetDispatchMode(DispatchSync)
	var called atomic.Int32

	listener := e.On("count", func(payload any) {
		value, ok := payload.(int)
		if !ok {
			t.Fatalf("expected int payload, got %T", payload)
		}
		if value != 7 {
			t.Fatalf("expected 7, got %d", value)
		}
		called.Add(1)
	})
	if listener == nil {
		t.Fatal("expected listener handle")
	}

	e.Emit("count", 7)
	if called.Load() != 1 {
		t.Fatalf("handler was invoked %d times, want 1", called.Load())
	}
}

func TestWildcardPatternMatching(t *testing.T) {
	e := NewEmitter[int]()
	e.SetDispatchMode(DispatchSync)
	var star atomic.Int32
	var question atomic.Int32
	var literal atomic.Int32
	e.On("room.*", func(payload int) {
		star.Add(1)
	})
	e.On("room.?x", func(payload int) {
		question.Add(1)
	})
	e.On("room.status", func(payload int) {
		literal.Add(1)
	})
	e.Emit("room.status", 1)
	e.Emit("room.ux", 2)
	if literal.Load() != 1 {
		t.Fatalf("expected literal handler once, got %d", literal.Load())
	}
	if star.Load() != 2 {
		t.Fatalf("expected star handler twice, got %d", star.Load())
	}
	if question.Load() != 1 {
		t.Fatalf("expected question handler once, got %d", question.Load())
	}
}

func TestListenerPayloadType(t *testing.T) {
	e := NewEmitter[int]()
	listener := e.On("typed", func(payload int) {})
	if listener.PayloadType() != reflect.TypeOf((*int)(nil)).Elem() {
		t.Fatalf("expected int payload type, got %v", listener.PayloadType())
	}
	anyEmitter := NewEmitter[interface{}]()
	anyListener := anyEmitter.On("any", func(payload interface{}) {})
	if anyListener.PayloadType().Kind() != reflect.Interface {
		t.Fatalf("expected interface payload type, got %v", anyListener.PayloadType())
	}
}

func TestGenericEmitterOnNilHandler(t *testing.T) {
	e := newCoreEmitter[any]()
	if got := e.On("nil", nil); got != nil {
		t.Fatalf("expected nil listener for nil handler, got %v", got)
	}
}

func TestTypedNilHandlerRejected(t *testing.T) {
	e := NewEmitter[any]()
	var fn func(any)
	if got := e.On("count", fn); got != nil {
		t.Fatalf("expected nil listener for typed-nil handler, got %v", got)
	}
}

func TestZeroValueTypedEmitterNoPanic(t *testing.T) {
	var e TypedEmitter[int]
	if got := e.On("count", func(v int) {}); got != nil {
		t.Fatalf("expected nil listener for zero-value emitter, got %v", got)
	}
	e.Emit("count", 1)
	e.Cancel(nil)
}

func TestDefaultDispatchModeIsAsync(t *testing.T) {
	e := NewEmitter[int]()
	if e.DispatchMode() != DispatchAsync {
		t.Fatalf("expected default dispatch mode async, got %v", e.DispatchMode())
	}

	entered := make(chan struct{}, 1)
	block := make(chan struct{})
	e.On("work", func(payload int) {
		entered <- struct{}{}
		<-block
	})

	emitReturned := make(chan struct{})
	go func() {
		e.Emit("work", 1)
		close(emitReturned)
	}()

	select {
	case <-emitReturned:
	case <-time.After(200 * time.Millisecond):
		t.Fatal("emit did not return in default async mode")
	}

	select {
	case <-entered:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("listener did not run in default async mode")
	}

	close(block)
}

func TestDispatchModeAsyncReturnsWithoutBlocking(t *testing.T) {
	e := NewEmitter[int]()
	e.SetDispatchMode(DispatchAsync)
	if e.DispatchMode() != DispatchAsync {
		t.Fatalf("expected async dispatch mode, got %v", e.DispatchMode())
	}

	entered := make(chan struct{}, 1)
	block := make(chan struct{})
	e.On("work", func(payload int) {
		entered <- struct{}{}
		<-block
	})

	emitReturned := make(chan struct{})
	go func() {
		e.Emit("work", 1)
		close(emitReturned)
	}()

	select {
	case <-emitReturned:
	case <-time.After(200 * time.Millisecond):
		t.Fatal("emit did not return in async mode")
	}

	select {
	case <-entered:
	case <-time.After(200 * time.Millisecond):
		t.Fatal("async listener did not start in time")
	}

	close(block)
}

func TestAsyncWorkerPoolLimitsConcurrency(t *testing.T) {
	e := NewEmitter[int]()
	e.SetDispatchMode(DispatchAsync)
	e.SetAsyncWorkerPool(2, 2)

	const emits = 12
	var active atomic.Int32
	var peak atomic.Int32
	var completed atomic.Int32
	finished := make(chan struct{})

	e.On("work", func(payload int) {
		current := active.Add(1)
		for {
			seen := peak.Load()
			if current <= seen || peak.CompareAndSwap(seen, current) {
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
		active.Add(-1)
		if completed.Add(1) == emits {
			close(finished)
		}
	})

	for i := 0; i < emits; i++ {
		e.Emit("work", i)
	}

	select {
	case <-finished:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for worker pool tasks")
	}

	if peak.Load() > 2 {
		t.Fatalf("expected peak concurrency <= 2, got %d", peak.Load())
	}
}

func TestSetAsyncWorkerPoolZeroDisablesPool(t *testing.T) {
	e := NewEmitter[int]()
	e.SetDispatchMode(DispatchAsync)
	e.SetAsyncWorkerPool(2, 8)
	if e.poolWorkers.Load() != 2 {
		t.Fatalf("expected worker pool enabled with 2 workers, got %d", e.poolWorkers.Load())
	}

	e.SetAsyncWorkerPool(0, 0)
	if e.poolWorkers.Load() != 0 {
		t.Fatalf("expected worker pool disabled, got %d", e.poolWorkers.Load())
	}

	done := make(chan struct{}, 1)
	e.On("work", func(payload int) {
		done <- struct{}{}
	})
	e.Emit("work", 1)

	select {
	case <-done:
	case <-time.After(300 * time.Millisecond):
		t.Fatal("expected async fallback invocation after disabling pool")
	}

	e.SetAsyncWorkerPool(1, 1)
	if e.poolWorkers.Load() != 1 {
		t.Fatalf("expected worker pool re-enabled with 1 worker, got %d", e.poolWorkers.Load())
	}
}

func TestSetAsyncWorkerPoolResizeAtRuntime(t *testing.T) {
	e := NewEmitter[int]()
	e.SetDispatchMode(DispatchAsync)
	e.SetAsyncWorkerPool(1, 8)
	if e.poolWorkers.Load() != 1 {
		t.Fatalf("expected worker pool with 1 worker, got %d", e.poolWorkers.Load())
	}

	e.SetAsyncWorkerPool(3, 8)
	if e.poolWorkers.Load() != 3 {
		t.Fatalf("expected resized worker pool with 3 workers, got %d", e.poolWorkers.Load())
	}

	var completed atomic.Int32
	const emits = 6
	done := make(chan struct{})
	e.On("resize", func(payload int) {
		if completed.Add(1) == emits {
			close(done)
		}
	})

	for i := 0; i < emits; i++ {
		e.Emit("resize", i)
	}

	select {
	case <-done:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("expected resized pool to process events")
	}
}

func TestPanicRecoverCallbackSync(t *testing.T) {
	e := NewEmitter[int]()
	e.SetDispatchMode(DispatchSync)
	recovered := make(chan any, 1)
	e.SetPanicHandler(func(event string, recoveredValue any) {
		if event != "boom" {
			t.Fatalf("expected event boom, got %s", event)
		}
		recovered <- recoveredValue
	})

	e.On("boom", func(payload int) {
		panic("sync panic")
	})

	e.Emit("boom", 1)

	select {
	case recoveredValue := <-recovered:
		if recoveredValue != "sync panic" {
			t.Fatalf("expected recovered value sync panic, got %v", recoveredValue)
		}
	case <-time.After(300 * time.Millisecond):
		t.Fatal("expected panic callback to be invoked")
	}
}

func TestPanicRecoverCallbackAsync(t *testing.T) {
	e := NewEmitter[int]()
	e.SetDispatchMode(DispatchAsync)
	e.SetAsyncWorkerPool(1, 0)
	recovered := make(chan any, 1)
	e.SetPanicHandler(func(event string, recoveredValue any) {
		if event != "boom" {
			t.Fatalf("expected event boom, got %s", event)
		}
		recovered <- recoveredValue
	})

	e.On("boom", func(payload int) {
		panic("async panic")
	})

	e.Emit("boom", 1)

	select {
	case recoveredValue := <-recovered:
		if recoveredValue != "async panic" {
			t.Fatalf("expected recovered value async panic, got %v", recoveredValue)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("expected async panic callback to be invoked")
	}
}

func TestNewEmitterDefaultFaultLogger(t *testing.T) {
	oldOutput := log.Writer()
	oldFlags := log.Flags()
	defer log.SetOutput(oldOutput)
	defer log.SetFlags(oldFlags)

	var buffer bytes.Buffer
	log.SetOutput(&buffer)
	log.SetFlags(0)

	e := NewEmitter[int]()
	e.SetDispatchMode(DispatchSync)
	e.On("boom", func(payload int) {
		panic("faulty handler")
	})

	e.Emit("boom", 1)
	output := buffer.String()
	if !strings.Contains(output, "emitter fault") || !strings.Contains(output, "event=boom") {
		t.Fatalf("expected fault log, got %q", output)
	}
}
