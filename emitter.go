package emitter

import (
	"log"
	"reflect"
	"sync"
	"sync/atomic"
)

type DispatchMode uint32

const (
	DispatchSync DispatchMode = iota
	DispatchAsync
)

type PanicHandler func(event string, recovered any)

type ListenerHandle interface {
	Event() string
	PayloadType() reflect.Type
	internal() *emitterListener
}

type coreEmitter[Payload any] struct {
	mu                sync.RWMutex
	exactListeners    map[string]map[*emitterListener]struct{}
	wildcardListeners map[string]map[*emitterListener]struct{}
	dispatchMode      atomic.Uint32
	panicHandler      atomic.Pointer[panicHandlerHolder]
	poolMu            sync.RWMutex
	poolJobs          chan listenerJob
	poolGeneration    atomic.Uint64
	poolWorkers       atomic.Int32
}

type panicHandlerHolder struct {
	fn PanicHandler
}

type listenerJob struct {
	event   string
	handler reflect.Value
	arg     reflect.Value
}

type emitterListener struct {
	event      string
	handler    reflect.Value
	param      reflect.Type
	isWildcard bool
}

func (l *emitterListener) Event() string {
	return l.event
}

func (l *emitterListener) internal() *emitterListener {
	return l
}

type listenerImpl struct {
	*emitterListener
}

func (l *listenerImpl) PayloadType() reflect.Type {
	if l == nil || l.emitterListener == nil {
		return nil
	}
	return l.param
}

func NewEmitter[Payload any]() *TypedEmitter[Payload] {
	return &TypedEmitter[Payload]{coreEmitter: newCoreEmitter[Payload]()}
}

func newCoreEmitter[Payload any]() *coreEmitter[Payload] {
	e := &coreEmitter[Payload]{
		exactListeners:    make(map[string]map[*emitterListener]struct{}),
		wildcardListeners: make(map[string]map[*emitterListener]struct{}),
	}
	e.dispatchMode.Store(uint32(DispatchAsync))
	e.panicHandler.Store(&panicHandlerHolder{fn: defaultFaultPanicHandler})
	return e
}

func defaultFaultPanicHandler(event string, recovered any) {
	log.Printf("emitter fault event=%s recovered=%v", event, recovered)
}

type TypedEmitter[Payload any] struct {
	*coreEmitter[Payload]
}

func (e *TypedEmitter[Payload]) On(event string, handler any) ListenerHandle {
	if e == nil || e.coreEmitter == nil {
		return nil
	}
	return e.coreEmitter.On(event, handler)
}

func (e *TypedEmitter[Payload]) SetDispatchMode(mode DispatchMode) {
	if e == nil || e.coreEmitter == nil {
		return
	}
	if mode != DispatchAsync {
		mode = DispatchSync
	}
	e.coreEmitter.dispatchMode.Store(uint32(mode))
}

func (e *TypedEmitter[Payload]) DispatchMode() DispatchMode {
	if e == nil || e.coreEmitter == nil {
		return DispatchSync
	}
	mode := DispatchMode(e.coreEmitter.dispatchMode.Load())
	if mode != DispatchAsync {
		return DispatchSync
	}
	return mode
}

func (e *TypedEmitter[Payload]) SetPanicHandler(handler PanicHandler) {
	if e == nil || e.coreEmitter == nil {
		return
	}
	if handler == nil {
		e.coreEmitter.panicHandler.Store(nil)
		return
	}
	e.coreEmitter.panicHandler.Store(&panicHandlerHolder{fn: handler})
}

func (e *TypedEmitter[Payload]) SetAsyncWorkerPool(workerCount, queueSize int) {
	if e == nil || e.coreEmitter == nil {
		return
	}
	e.coreEmitter.setAsyncWorkerPool(workerCount, queueSize)
}

func (e *TypedEmitter[Payload]) Emit(event string, payload Payload) {
	if e == nil || e.coreEmitter == nil {
		return
	}
	e.coreEmitter.Emit(event, payload)
}

func (e *TypedEmitter[Payload]) Cancel(handle ListenerHandle) {
	if e == nil || e.coreEmitter == nil {
		return
	}
	e.coreEmitter.Cancel(handle)
}

func (e *coreEmitter[Payload]) On(event string, handler any) ListenerHandle {
	if e == nil {
		return nil
	}
	if handler == nil {
		return nil
	}
	val := reflect.ValueOf(handler)
	if !val.IsValid() {
		return nil
	}
	typ := val.Type()
	if typ.Kind() != reflect.Func || typ.NumIn() != 1 || typ.NumOut() != 0 {
		return nil
	}
	if val.IsNil() {
		return nil
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	isWildcard := containsWildcard(event)
	listener := &emitterListener{
		event:      event,
		handler:    val,
		param:      typ.In(0),
		isWildcard: isWildcard,
	}
	target := e.exactListeners
	if isWildcard {
		target = e.wildcardListeners
	}
	if target[event] == nil {
		target[event] = make(map[*emitterListener]struct{})
	}
	target[event][listener] = struct{}{}
	return &listenerImpl{emitterListener: listener}
}

func (e *coreEmitter[Payload]) Emit(event string, payload Payload) {
	if e == nil {
		return
	}
	payloadVal := reflect.ValueOf(payload)
	payloadValid := payloadVal.IsValid()
	var payloadType reflect.Type
	if payloadValid {
		payloadType = payloadVal.Type()
	}

	var localListeners [8]*emitterListener
	listeners := localListeners[:0]
	e.mu.RLock()
	if set := e.exactListeners[event]; set != nil {
		if cap(listeners) < len(set) {
			listeners = make([]*emitterListener, 0, len(set))
		}
		for listener := range set {
			listeners = append(listeners, listener)
		}
	}
	for pattern, set := range e.wildcardListeners {
		if !matchesPattern(pattern, event) {
			continue
		}
		for listener := range set {
			listeners = append(listeners, listener)
		}
	}
	e.mu.RUnlock()
	if len(listeners) == 0 {
		return
	}
	async := e.dispatchMode.Load() == uint32(DispatchAsync)
	var args [1]reflect.Value
	if !payloadValid {
		for _, listener := range listeners {
			param := listener.param
			kind := param.Kind()
			if kind != reflect.Interface && kind != reflect.Pointer {
				continue
			}
			e.invokeListener(event, listener.handler, reflect.Zero(param), async, &args)
		}
		return
	}

	for _, listener := range listeners {
		param := listener.param
		if param == payloadType || payloadType.AssignableTo(param) {
			e.invokeListener(event, listener.handler, payloadVal, async, &args)
			continue
		}
		if payloadType.ConvertibleTo(param) {
			e.invokeListener(event, listener.handler, payloadVal.Convert(param), async, &args)
		}
	}
}

func (e *coreEmitter[Payload]) Cancel(handle ListenerHandle) {
	if e == nil {
		return
	}
	if handle == nil {
		return
	}
	el := handle.internal()
	if el == nil {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	target := e.exactListeners
	if el.isWildcard {
		target = e.wildcardListeners
	}
	entries := target[el.event]
	if entries == nil {
		return
	}
	delete(entries, el)
	if len(entries) == 0 {
		delete(target, el.event)
	}
}

func (e *coreEmitter[Payload]) setAsyncWorkerPool(workerCount, queueSize int) {
	e.poolMu.Lock()
	defer e.poolMu.Unlock()

	oldJobs := e.poolJobs

	if workerCount <= 0 {
		e.poolJobs = nil
		e.poolWorkers.Store(0)
		e.poolGeneration.Add(1)
		if oldJobs != nil {
			close(oldJobs)
		}
		return
	}

	if queueSize <= 0 {
		queueSize = workerCount * 2
	}
	if queueSize < 1 {
		queueSize = 1
	}

	newJobs := make(chan listenerJob, queueSize)
	newGen := e.poolGeneration.Add(1)
	e.poolJobs = newJobs
	e.poolWorkers.Store(int32(workerCount))

	for i := 0; i < workerCount; i++ {
		go e.runWorker(newGen, newJobs)
	}

	if oldJobs != nil {
		close(oldJobs)
	}
}

func (e *coreEmitter[Payload]) runWorker(generation uint64, jobs <-chan listenerJob) {
	for job := range jobs {
		if e.poolGeneration.Load() != generation {
			continue
		}
		e.callWithRecover(job.event, job.handler, job.arg, nil)
	}
}

func (e *coreEmitter[Payload]) invokeListener(event string, handler reflect.Value, arg reflect.Value, async bool, scratch *[1]reflect.Value) {
	if async {
		if e.poolWorkers.Load() > 0 {
			e.poolMu.RLock()
			jobs := e.poolJobs
			e.poolMu.RUnlock()
			if jobs != nil {
				defer func() {
					if recover() != nil {
						go e.callWithRecover(event, handler, arg, nil)
					}
				}()
				jobs <- listenerJob{event: event, handler: handler, arg: arg}
				return
			}
		}
		go e.callWithRecover(event, handler, arg, nil)
		return
	}
	e.callWithRecover(event, handler, arg, scratch)
}

func (e *coreEmitter[Payload]) callWithRecover(event string, handler reflect.Value, arg reflect.Value, scratch *[1]reflect.Value) {
	defer func() {
		recovered := recover()
		if recovered == nil {
			return
		}
		holder := e.panicHandler.Load()
		if holder == nil || holder.fn == nil {
			panic(recovered)
		}
		holder.fn(event, recovered)
	}()
	if scratch == nil {
		handler.Call([]reflect.Value{arg})
		return
	}
	scratch[0] = arg
	handler.Call(scratch[:])
}
