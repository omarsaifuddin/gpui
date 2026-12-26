use crate::events::EventListenerHandle;
use futures::task::AtomicWaker;
use gpui::{
    ForegroundExecutor, ForegroundSession, LocalDispatch, PlatformDispatcher, Priority,
    PriorityQueueReceiver, PriorityQueueSender, RunnableVariant, ThreadPriority, TurnKind,
};
use std::cell::{Cell, RefCell, UnsafeCell};
use std::collections::HashMap;
use std::future::poll_fn;
use std::marker::PhantomData;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Poll;
use std::time::Duration;
use wasm_bindgen::prelude::*;
use web_time::Instant;

#[cfg(feature = "multithreaded")]
const MIN_BACKGROUND_THREADS: usize = 2;

fn shared_memory_supported() -> bool {
    let global = js_sys::global();
    let has_shared_array_buffer =
        js_sys::Reflect::has(&global, &JsValue::from_str("SharedArrayBuffer")).unwrap_or(false);
    let has_atomics = js_sys::Reflect::has(&global, &JsValue::from_str("Atomics")).unwrap_or(false);
    let memory = js_sys::WebAssembly::Memory::from(wasm_bindgen::memory());
    let buffer = memory.buffer();
    let is_shared_buffer = buffer.is_instance_of::<js_sys::SharedArrayBuffer>();
    has_shared_array_buffer && has_atomics && is_shared_buffer
}

fn wait_async_supported() -> bool {
    let global = js_sys::global();
    let Ok(atomics) = js_sys::Reflect::get(&global, &JsValue::from_str("Atomics")) else {
        return false;
    };
    let Ok(wait_async) = js_sys::Reflect::get(&atomics, &JsValue::from_str("waitAsync")) else {
        return false;
    };

    wait_async.is_function()
}

enum MainThreadItem {
    Runnable(RunnableVariant),
    Delayed {
        runnable: RunnableVariant,
        millis: i32,
    },
    ForegroundTurn {
        slot: Arc<WebSessionSlot>,
        dispatch: LocalDispatch,
    },
}

struct WebSessionSlot {
    main_thread_id: std::thread::ThreadId,
    session: UnsafeCell<Option<Rc<ForegroundSession>>>,
}

// SAFETY: `session` is initialized, read, and cleared to `None` exclusively on
// `main_thread_id` (the browser window thread). Worker threads only clone and
// drop `Arc<WebSessionSlot>` without reading `session`, and `WebForegroundSession`
// is `!Send` so its `Drop` clears `session` to `None` on `main_thread_id` before
// any worker thread could drop the final `Arc<WebSessionSlot>`.
unsafe impl Send for WebSessionSlot {}
// SAFETY: See `Send` impl above.
unsafe impl Sync for WebSessionSlot {}

impl WebSessionSlot {
    fn get_on_main_thread(&self) -> Option<Rc<ForegroundSession>> {
        debug_assert_eq!(std::thread::current().id(), self.main_thread_id);
        // SAFETY: Only called on `self.main_thread_id`, and no reference into
        // `self.session` is held across user code.
        unsafe { (*self.session.get()).clone() }
    }

    fn take_on_main_thread(&self) -> Option<Rc<ForegroundSession>> {
        assert_eq!(std::thread::current().id(), self.main_thread_id);
        // SAFETY: Only called on `self.main_thread_id`, and no reference into
        // `self.session` is held across user code.
        unsafe { (*self.session.get()).take() }
    }

    fn run_turn(&self, kind: TurnKind) {
        if let Some(session) = self.get_on_main_thread() {
            session.turn_kind(kind);
        }
    }
}

/// Owns the browser window thread's foreground task session.
pub struct WebForegroundSession {
    slot: Arc<WebSessionSlot>,
    executor: ForegroundExecutor,
    _not_send: PhantomData<Rc<()>>,
}

impl WebForegroundSession {
    pub fn executor(&self) -> &ForegroundExecutor {
        &self.executor
    }
}

impl Drop for WebForegroundSession {
    fn drop(&mut self) {
        if let Some(session) = self.slot.take_on_main_thread() {
            session.close();
        }
    }
}

thread_local! {
    // Dispatchers can be dropped on workers, but DOM handles belong to the window thread.
    static LIFECYCLE_LISTENERS: RefCell<HashMap<*const MainThreadMailbox, [EventListenerHandle; 2]>> =
        RefCell::new(HashMap::new());
}

struct MainThreadMailbox {
    sender: PriorityQueueSender<MainThreadItem>,
    receiver: std::sync::Mutex<PriorityQueueReceiver<MainThreadItem>>,
    waker: AtomicWaker,
    suspended: AtomicBool,
    waker_running: AtomicBool,
}

impl MainThreadMailbox {
    fn new() -> Self {
        let (sender, receiver) = PriorityQueueReceiver::new();
        Self {
            sender,
            receiver: std::sync::Mutex::new(receiver),
            waker: AtomicWaker::new(),
            suspended: AtomicBool::new(false),
            waker_running: AtomicBool::new(false),
        }
    }

    fn post(&self, priority: Priority, item: MainThreadItem) {
        if self.sender.spin_send(priority, item).is_err() {
            log::error!("MainThreadMailbox::send failed: receiver disconnected");
        }

        self.waker.wake();
    }

    fn drain(&self, window: &web_sys::Window) {
        // Only the main thread accesses this receiver; never park if that changes.
        let mut receiver = self
            .receiver
            .try_lock()
            .expect("main-thread mailbox receiver must not be locked");
        loop {
            // We need these `spin` variants because we can't acquire a lock on the main thread.
            // TODO-WASM: Should we do something different?
            match receiver.spin_try_pop() {
                Ok(Some(item)) => execute_on_main_thread(window, item),
                Ok(None) => break,
                Err(_) => break,
            }
        }
    }

    fn listen(self: &Arc<Self>, window: &web_sys::Window) {
        let mailbox = Arc::downgrade(self);
        let on_hide = EventListenerHandle::add(window, "pagehide", move |_| {
            if let Some(mailbox) = mailbox.upgrade() {
                mailbox.suspended.store(true, Ordering::Relaxed);
                mailbox.waker.wake();
            }
        });

        let mailbox = Arc::downgrade(self);
        let target = window.clone();
        let on_show = EventListenerHandle::add(window, "pageshow", move |_| {
            let Some(mailbox) = mailbox.upgrade() else {
                // A worker dropped the last dispatcher while the page was suspended.
                Self::remove_listeners(mailbox.as_ptr());
                return;
            };
            mailbox.suspended.store(false, Ordering::Relaxed);
            mailbox.start_waker_loop(target.clone());
        });
        LIFECYCLE_LISTENERS.with_borrow_mut(|listeners| {
            listeners.insert(Arc::as_ptr(self), [on_hide, on_show]);
        });

        self.start_waker_loop(window.clone());
    }

    fn remove_listeners(mailbox: *const Self) {
        LIFECYCLE_LISTENERS.with_borrow_mut(|listeners| listeners.remove(&mailbox));
    }

    fn start_waker_loop(self: &Arc<Self>, window: web_sys::Window) {
        if self.waker_running.swap(true, Ordering::Relaxed) {
            return;
        }
        let mailbox = Arc::downgrade(self);
        // The threaded executor parks on waitAsync. Wake that wait directly:
        // navigation can discard the document before a second promise resolves.
        wasm_bindgen_futures::spawn_local(poll_fn(move |cx| {
            let Some(mailbox) = mailbox.upgrade() else {
                Self::remove_listeners(mailbox.as_ptr());
                return Poll::Ready(());
            };
            if mailbox.suspended.load(Ordering::Relaxed) {
                mailbox.waker_running.store(false, Ordering::Relaxed);
                return Poll::Ready(());
            }
            // A post before registration is picked up by the drain; a later post wakes us.
            mailbox.waker.register(cx.waker());
            mailbox.drain(&window);
            Poll::Pending
        }));
    }
}

impl Drop for MainThreadMailbox {
    fn drop(&mut self) {
        self.waker.wake();
        Self::remove_listeners(self);
    }
}

pub struct WebDispatcher {
    main_thread_id: std::thread::ThreadId,
    background_sender: PriorityQueueSender<RunnableVariant>,
    main_thread_mailbox: Arc<MainThreadMailbox>,
    supports_threads: bool,
    #[cfg(feature = "multithreaded")]
    _background_threads: Vec<wasm_thread::JoinHandle<()>>,
}

impl WebDispatcher {
    pub fn new(browser_window: web_sys::Window, allow_threads: bool) -> Self {
        #[cfg(feature = "multithreaded")]
        let (background_sender, background_receiver) = PriorityQueueReceiver::new();
        #[cfg(not(feature = "multithreaded"))]
        let (background_sender, _) = PriorityQueueReceiver::new();

        let main_thread_mailbox = Arc::new(MainThreadMailbox::new());

        let supports_threads = cfg!(feature = "multithreaded")
            && allow_threads
            && shared_memory_supported()
            && wait_async_supported();

        if supports_threads {
            main_thread_mailbox.listen(&browser_window);
        } else if cfg!(feature = "multithreaded") && allow_threads {
            log::warn!(
                "Required WebAssembly threading APIs are unavailable; falling back to single-threaded dispatcher"
            );
        }

        #[cfg(feature = "multithreaded")]
        let background_threads = if supports_threads {
            let thread_count = browser_window
                .navigator()
                .hardware_concurrency()
                .max(MIN_BACKGROUND_THREADS as f64) as usize;

            // TODO-Wasm: Is it bad to have web workers blocking for a long time like this?
            (0..thread_count)
                .map(|i| {
                    let mut receiver = background_receiver.clone();
                    wasm_thread::Builder::new()
                        .name(format!("background-worker-{i}"))
                        .spawn(move || {
                            loop {
                                let runnable: RunnableVariant = match receiver.pop() {
                                    Ok(runnable) => runnable,
                                    Err(_) => {
                                        log::info!(
                                            "background-worker-{i}: channel disconnected, exiting"
                                        );
                                        break;
                                    }
                                };

                                runnable.run();
                            }
                        })
                        .expect("failed to spawn background worker thread")
                })
                .collect::<Vec<_>>()
        } else {
            Vec::new()
        };

        Self {
            main_thread_id: std::thread::current().id(),
            background_sender,
            main_thread_mailbox,
            supports_threads,
            #[cfg(feature = "multithreaded")]
            _background_threads: background_threads,
        }
    }

    fn on_main_thread(&self) -> bool {
        std::thread::current().id() == self.main_thread_id
    }

    /// Creates a [`WebForegroundSession`] bound to the browser window thread.
    pub fn foreground_session(self: &Arc<Self>) -> WebForegroundSession {
        assert!(
            self.on_main_thread(),
            "WebForegroundSession must be created on the browser window thread"
        );
        let slot = Arc::new(WebSessionSlot {
            main_thread_id: self.main_thread_id,
            session: UnsafeCell::new(None),
        });
        let main_thread_id = self.main_thread_id;
        let mailbox = self.main_thread_mailbox.clone();
        let session = Rc::new(ForegroundSession::new(self.clone(), {
            let slot = slot.clone();
            move |dispatch| {
                if std::thread::current().id() == main_thread_id {
                    schedule_foreground_turn(&browser_window(), slot.clone(), dispatch);
                } else {
                    let priority = match dispatch {
                        LocalDispatch::Normal => Priority::Medium,
                        LocalDispatch::WhenIdle { timeout: _ } => Priority::Low,
                    };
                    mailbox.post(
                        priority,
                        MainThreadItem::ForegroundTurn {
                            slot: slot.clone(),
                            dispatch,
                        },
                    );
                }
            }
        }));
        // SAFETY: We just verified `self.on_main_thread()`, and `slot` has not
        // been read yet while we are executing on the main thread.
        unsafe {
            *slot.session.get() = Some(session.clone());
        }
        let executor = session.executor();
        WebForegroundSession {
            slot,
            executor,
            _not_send: PhantomData,
        }
    }
}

impl PlatformDispatcher for WebDispatcher {
    fn is_main_thread(&self) -> bool {
        self.on_main_thread()
    }

    fn dispatch(&self, runnable: RunnableVariant, priority: Priority) {
        if !self.supports_threads {
            if self.on_main_thread() {
                schedule_runnable(&browser_window(), runnable);
            } else {
                self.main_thread_mailbox
                    .post(priority, MainThreadItem::Runnable(runnable));
            }
            return;
        }

        let result = if self.on_main_thread() {
            self.background_sender.spin_send(priority, runnable)
        } else {
            self.background_sender.send(priority, runnable)
        };

        if let Err(error) = result {
            log::error!("dispatch: failed to send to background queue: {error:?}");
        }
    }

    fn dispatch_after(&self, duration: Duration, runnable: RunnableVariant) {
        let millis = duration.as_millis().min(i32::MAX as u128) as i32;
        if self.on_main_thread() {
            let callback = Closure::once_into_js(move || {
                runnable.run();
            });
            browser_window()
                .set_timeout_with_callback_and_timeout_and_arguments_0(
                    callback.unchecked_ref(),
                    millis,
                )
                .ok();
        } else {
            self.main_thread_mailbox
                .post(Priority::High, MainThreadItem::Delayed { runnable, millis });
        }
    }

    fn spawn_dedicated_thread(
        &self,
        name: String,
        _priority: ThreadPriority,
        body: Box<dyn FnOnce() + Send>,
    ) -> anyhow::Result<()> {
        cfg_select! {
            feature = "multithreaded" => {
                anyhow::ensure!(self.supports_threads, "dedicated threads require WebAssembly threading support");
                wasm_thread::Builder::new().name(name).spawn(body)?;
                Ok(())
            }
            _ => {
                let _ = (name, body);
                anyhow::bail!("dedicated threads require the `multithreaded` feature")
            }
        }
    }

    fn idle_time_remaining(&self) -> Option<Duration> {
        if !self.on_main_thread() {
            return None;
        }
        IDLE_DEADLINE.with(|deadline| {
            deadline
                .borrow()
                .as_ref()
                .map(|deadline| Duration::from_secs_f64(deadline.time_remaining() / 1000.0))
        })
    }

    fn now(&self) -> Instant {
        Instant::now()
    }
}

fn browser_window() -> web_sys::Window {
    web_sys::window().expect("must be running in a browser window context")
}

fn execute_on_main_thread(window: &web_sys::Window, item: MainThreadItem) {
    match item {
        MainThreadItem::Runnable(runnable) => {
            runnable.run();
        }
        MainThreadItem::Delayed { runnable, millis } => {
            let callback = Closure::once_into_js(move || {
                runnable.run();
            });
            window
                .set_timeout_with_callback_and_timeout_and_arguments_0(
                    callback.unchecked_ref(),
                    millis,
                )
                .ok();
        }
        MainThreadItem::ForegroundTurn { slot, dispatch } => match dispatch {
            LocalDispatch::Normal => slot.run_turn(TurnKind::Normal),
            LocalDispatch::WhenIdle { timeout } => schedule_idle_turn(window, slot, timeout),
        },
    }
}

thread_local! {
    /// The deadline of the idle callback currently running; read by
    /// [`PlatformDispatcher::idle_time_remaining`] from inside the runnable.
    static IDLE_DEADLINE: RefCell<Option<web_sys::IdleDeadline>> = const { RefCell::new(None) };
    /// Whether `requestIdleCallback` exists (it is absent on Safari), probed
    /// on first use.
    static IDLE_CALLBACK_SUPPORTED: Cell<Option<bool>> = const { Cell::new(None) };
}

fn schedule_foreground_turn(
    window: &web_sys::Window,
    slot: Arc<WebSessionSlot>,
    dispatch: LocalDispatch,
) {
    match dispatch {
        LocalDispatch::Normal => schedule_turn_timeout(window, slot, TurnKind::Normal),
        LocalDispatch::WhenIdle { timeout } => schedule_idle_turn(window, slot, timeout),
    }
}

/// Registers one `requestIdleCallback` per idle turn, mirroring how
/// `dispatch_after` maps each timer to its own platform alarm. The browser
/// already provides the queue semantics: idle callbacks run in registration
/// order, an idle period drains as many as its deadline allows, and a callback
/// whose `timeout` expires is posted as an ordinary task instead.
fn schedule_idle_turn(
    window: &web_sys::Window,
    slot: Arc<WebSessionSlot>,
    timeout: Option<Duration>,
) {
    if !idle_callback_supported(window) {
        // Safari: run idle work as ordinary macrotasks. With no metered
        // deadline, `idle_time_remaining` stays `None` and idle tasks bound
        // their own slices.
        schedule_turn_timeout(window, slot, TurnKind::Idle);
        return;
    }
    let callback = Closure::once_into_js(move |deadline: web_sys::IdleDeadline| {
        IDLE_DEADLINE.with(|current| *current.borrow_mut() = Some(deadline));
        let _clear = gpui_util::defer(|| {
            IDLE_DEADLINE.with(|current| *current.borrow_mut() = None);
        });
        slot.run_turn(TurnKind::Idle);
    });
    let result = match timeout {
        Some(timeout) => {
            let options = web_sys::IdleRequestOptions::new();
            options.set_timeout(timeout.as_millis().min(u32::MAX as u128) as u32);
            window.request_idle_callback_with_options(callback.unchecked_ref(), &options)
        }
        None => window.request_idle_callback(callback.unchecked_ref()),
    };
    if let Err(error) = result {
        log::error!("requestIdleCallback failed: {error:?}");
    }
}

fn schedule_turn_timeout(window: &web_sys::Window, slot: Arc<WebSessionSlot>, kind: TurnKind) {
    let callback = Closure::once_into_js(move || {
        slot.run_turn(kind);
    });
    window
        .set_timeout_with_callback_and_timeout_and_arguments_0(callback.unchecked_ref(), 0)
        .ok();
}

fn idle_callback_supported(window: &web_sys::Window) -> bool {
    IDLE_CALLBACK_SUPPORTED.with(|supported| {
        if let Some(supported) = supported.get() {
            return supported;
        }
        let probed =
            js_sys::Reflect::has(window.as_ref(), &JsValue::from_str("requestIdleCallback"))
                .unwrap_or(false);
        supported.set(Some(probed));
        probed
    })
}

fn schedule_runnable(window: &web_sys::Window, runnable: RunnableVariant) {
    let callback = Closure::once_into_js(move || {
        runnable.run();
    });
    let callback: &js_sys::Function = callback.unchecked_ref();

    window
        .set_timeout_with_callback_and_timeout_and_arguments_0(callback, 0)
        .ok();
}
