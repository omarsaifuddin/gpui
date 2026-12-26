gpui_scheduler, gpui: Local futures now live in `!Send` `LocalSession`s owned
by the thread that polls them, and `!Send` `TestDriver` drives test sessions in
place of `Arc<TestScheduler>`. `Scheduler::schedule_local`, `Scheduler::block`,
`LocalExecutor::new`, `LocalExecutor::for_session`,
`TestAppBuilder::with_scheduler` and the `advance_clock`, `tick` and
`run_until_parked` methods on `TestBackgroundExecutorExt` are removed.
[Migrate local sessions and test drivers](#migration).

## Own local futures with `LocalSession` and drive tests with `TestDriver`

Application code that spawns tasks through `App`, `Window`, `ForegroundExecutor`
or `BackgroundExecutor` and tests using `#[gpui::test]` or
`#[gpui::property_test]` don't need changes unless they construct custom
schedulers, local executors or shared-scheduler `TestAppContext`s directly.

If you created a `LocalExecutor` directly, create a `LocalSession` on the thread
that owns its futures and give it one turn per `notify` callback:

```rust
let session = LocalSession::new(scheduler, move |dispatch| {
    wake_event_loop(dispatch);
});
let local = session.executor();
// In your event loop:
session.turn();
```

Event loops with separate normal and idle queues can inspect task metadata and
poll each lane with `session.next_turn(TurnKind::Normal)` and
`session.next_turn(TurnKind::Idle)`. Dropping or calling `session.close()`
cancels all remaining local tasks on that thread.

If you implement `gpui_scheduler::Scheduler`, remove `schedule_local` and
`block`. `Scheduler` now handles `Send` background work, blocking work, timers,
clocks and dedicated thread startup (`DedicatedExecutor::start_thread(self, options, spawn_thread)`).
Implement `Scheduler::prepare_timed_park` if timed thread parking needs a
platform guard such as raised timer resolution. `gpui_scheduler` now re-exports
only `Runnable` from `async_task` (`Timer::runnable()` creates a timer paired
with its completion `Runnable<RunnableMeta>`), and `RunnableMeta` and
`SpawnTime` expose read-only `location()`, `spawned()` and `instant()` methods
instead of public fields.

In tests that drive `gpui_scheduler` directly, `TestRuntime::driver()` returns a
`!Send` `TestDriver` that owns the test's local sessions and provides
`foreground()`, `run()`, `tick()`, `advance_clock()` and `block_on()`. It
dereferences to `Arc<TestScheduler>`, which remains `Send + Sync` for background
work, `clock()` and `rng()`. In `gpui` tests:

- Replace `TestAppContext::builder().with_scheduler(cx.scheduler().clone())`
  with `TestAppContext::builder().with_driver(cx.driver().clone())` (or
  `cx.new_app_builder()` to share runtime ownership).
- Replace `executor.advance_clock(d)`, `executor.tick()` and
  `executor.run_until_parked()` on `BackgroundExecutor` with the same methods on
  `TestAppContext` (or `TestDriver`).
