# Emitter

`emitter` exposes a Go-friendly version of a Node.js-style `EventEmitter`. Instantiate
the emitter with a type argument (for example, `NewEmitter[int]()`) so that
`Emit(event, payload)` is strongly typed. `On(event, handler)` accepts any one-argument
function and only invokes handlers whose parameter type can accept the emitted payload.
With `NewEmitter[any]()`, you can register concrete handlers like `func(int)` and
`func(string)` in the same emitter.

## Dispatch mode (sync/async)

- Default mode is asynchronous (`DispatchAsync`): handlers run in goroutines and `Emit` returns immediately.
- You can switch to synchronous mode (`DispatchSync`): `Emit` waits until matched handlers finish.
- Optional worker-pool limit: set `AsyncWorkers` (and optional `AsyncQueueSize`) to cap async concurrency.
- Optional panic callback: set `PanicHandler` to recover listener panics and centralize error handling.
- Call `SetAsyncWorkerPool(0, 0)` to disable the worker pool and fall back to one goroutine per async listener invocation.
- `NewEmitter` enables a default fault logger panic handler.
- Worker-pool defaults:
  - disabled by default (unbounded goroutine dispatch in async mode)
  - pool is enabled only when `SetAsyncWorkerPool(workers, queueSize)` is called with `workers > 0`
  - if `queueSize <= 0`, the queue defaults to `workers * 2`
  - supports runtime resize/disable/re-enable

```go
em := emitter.NewEmitter[int]()
// default is async (DispatchAsync)
```

configure additional behavior by setters:

```go
em := emitter.NewEmitter[int]()
em.SetAsyncWorkerPool(8, 64)
em.SetPanicHandler(func(event string, recovered any) {
  log.Printf("listener panic event=%s recovered=%v", event, recovered)
})

// disable worker pool later (fallback to one goroutine per async listener call)
em.SetAsyncWorkerPool(0, 0)
```

Call `SetPanicHandler(nil)` to restore default panic propagation behavior.

`emitter` 是对 Node.js 风格 `EventEmitter` 的 Go 语言封装，利用泛型保证
`Emit(event, payload)` 的载荷类型。监听器通过 `On(event, handler)` 注册，
处理函数可以是任意单参数函数；只有参数类型可接收当前载荷的处理函数会被触发。
当使用 `NewEmitter[any]()` 时，可以直接注册 `func(int)`、`func(string)` 等具体类型处理函数。

## 派发模式（同步/异步）

- 默认是异步模式（`DispatchAsync`）：处理函数在 goroutine 中执行，`Emit` 立即返回。
- 可切换为同步模式（`DispatchSync`）：`Emit` 会等待匹配到的处理函数执行完成。
- 可选并发上限：通过 `AsyncWorkers`（可选 `AsyncQueueSize`）限制异步处理并发。
- 可选 panic 回调：通过 `PanicHandler` 统一接收处理函数 panic 信息。
- 调用 `SetAsyncWorkerPool(0, 0)` 可禁用 worker pool，回退为每次异步监听调用单独 goroutine。
- `NewEmitter` 默认启用 fault 日志 panic 回调。
- WorkerPool 默认规则：
  - 默认未启用（异步模式下为不设上限的 goroutine 派发）
  - 仅当调用 `SetAsyncWorkerPool(workers, queueSize)` 且 `workers > 0` 时启用
  - 当 `queueSize <= 0` 时，队列长度默认取 `workers * 2`
  - 支持运行时扩缩容、禁用与再启用

```go
em := emitter.NewEmitter[int]()
// 默认即异步（DispatchAsync）
```

也可以通过 setter 配置更多行为：

```go
em := emitter.NewEmitter[int]()
em.SetAsyncWorkerPool(8, 64)
em.SetPanicHandler(func(event string, recovered any) {
  log.Printf("listener panic event=%s recovered=%v", event, recovered)
})

// 需要时可关闭 worker pool（回退为每次异步监听调用单独 goroutine）
em.SetAsyncWorkerPool(0, 0)
```

调用 `SetPanicHandler(nil)` 可恢复 panic 继续向外抛出的默认行为。

## Wildcard semantics

- `?` matches exactly one character.
- `*` matches zero or more characters.
- Everything else, including `.`, is treated literally so existing event names
  remain predictable.

Listeners can rely on the returned handle to cancel themselves:

```go
em := emitter.NewEmitter[string]()
listener := em.On("room.*", func(payload string) { ... })
em.Emit("room.status", "ready")
em.Cancel(listener)
```

The wildcard matching in `Emit` ensures handlers registered against patterns
such as `room.*` or `room.?x` are invoked when a matching event name is emitted.

## Example: NewEmitter[any] with `func(int)`

```go
em := emitter.NewEmitter[any]()

em.On("count", func(v int) {
  fmt.Println("int:", v)
})

em.On("count", func(v string) {
  fmt.Println("string:", v)
})

em.Emit("count", 7)      // triggers only func(int)
em.Emit("count", "ok")  // triggers only func(string)
```

## 中文说明

- `?` 匹配正好一个字符。
- `*` 匹配零个或多个字符。
- 其他字符（包括 `.`）均按字面意思处理，这样现有的事件命名规则不会被扰乱。

监听器可以使用 `On` 的返回值来取消自身注册：

```go
em := emitter.NewEmitter[string]()
listener := em.On("room.*", func(payload string) { ... })
em.Emit("room.status", "ready")
em.Cancel(listener)
```

`Emit` 内置的通配符匹配保证像 `room.*`、`room.?x` 这类模式在事件名匹配时
会被正确触发。

## 示例：NewEmitter[any] + `func(int)`

```go
em := emitter.NewEmitter[any]()

em.On("count", func(v int) {
  fmt.Println("int:", v)
})

em.On("count", func(v string) {
  fmt.Println("string:", v)
})

em.Emit("count", 7)      // 仅触发 func(int)
em.Emit("count", "ok")  // 仅触发 func(string)
```