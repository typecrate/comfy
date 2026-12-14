//! One persistent pod connection: registry state, the single reader + writer
//! task pair, demultiplexing, the per-pod queue registry, heartbeat,
//! reconnect/terminate and the idle countdown.
//!
//! TypeScript origin: `endpoints/cloud/pod-socket.ts` (the whole file).
//!
//! CONCURRENCY MODEL
//!   * one [`PodConnection`] per normalized pod URL, shared through `Arc`;
//!   * `state` is a short-critical-section `std::sync::Mutex` - code holds it
//!     only for in-memory bookkeeping, NEVER across an await. HTTP and
//!     websocket awaits always run lock-free;
//!   * ONE reader task per socket parses/routes frames sequentially, so event
//!     delivery is arrival-ordered for every subscriber (subscriber state
//!     machines - terminal handling - depend on that);
//!   * ONE writer task per socket sends protocol pings and the close frame;
//!   * ONE supervisor task per connection owns the bounded reconnect loop;
//!   * ONE idle task per connection owns the idle countdown. Every queue /
//!     pending transition bumps an epoch and notifies the task; a stale wake
//!     re-arms instead of terminating; the final idle verdict revalidates that
//!     epoch + an empty queue + zero pending submissions under the SAME lock
//!     that closes the connection, so work that arrived at the last instant is
//!     never killed by the timer;
//!   * every task/channel is bounded: one of each per pod, one bounded channel
//!     per subscriber, a 200-event ack-race buffer per prompt. Routing NEVER
//!     awaits a subscriber: a full channel closes only that slow subscription
//!     rather than parking the pod's sole reader and stalling every prompt.
//!
//! ROUTING
//!   * `data.prompt_id` matching a subscriber -> that subscriber only;
//!   * a known prompt_id with no subscriber yet -> buffered (200 max, oldest
//!     drop) and flushed IN ORDER at subscribe (the ack -> subscribe race);
//!   * no prompt_id (status broadcasts, ...) -> every subscriber;
//!   * a terminal event drains the pod's queue entry regardless of subscriber
//!     churn - queue lifetime follows the POD's execution;
//!   * delivery uses `try_send`: healthy subscribers stay arrival-ordered and
//!     a subscriber whose bounded buffer is full is removed (its stream ends)
//!     without touching the pod queue entry or any peer subscription.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::Instant;

use bytes::Bytes;
use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use tokio::sync::{Notify, mpsc, watch};
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message;
use url::Url;

use super::config::{CloudClock, CloudTimings};
use super::event::{self, MAX_BUFFERED_EVENTS_PER_PROMPT, PodEvent};
use super::snapshot::{PodQueueEntry, PodQueueStatus, PodSocketInfo};
use super::socket::{PodSocketConnector, PodSocketStream};
use super::url::{pod_key, websocket_url};

/// Subscriber channel capacity. Must exceed the 200-event ack-race buffer so
/// the in-order flush can always enqueue every buffered event synchronously
/// while the state lock is held.
const SUBSCRIBER_CHANNEL_CAPACITY: usize = MAX_BUFFERED_EVENTS_PER_PROMPT + 64;

/// Test-visible copy of `SUBSCRIBER_CHANNEL_CAPACITY` (the stalled-subscriber
/// regression fills exactly one channel, then sends one event more).
#[cfg(test)]
pub(crate) const SUBSCRIBER_CAPACITY_FOR_TEST: usize = SUBSCRIBER_CHANNEL_CAPACITY;

/// Upper bound of pending socket-death signals; one death per socket
/// generation plus the terminate sentinel, so eight is generous.
const DEATH_CHANNEL_CAPACITY: usize = 8;

/// Set when the server tears the pod down. Never delivered to subscribers
/// (server-level teardown is not a pod failure).
const TERMINATE_SENTINEL_GENERATION: u64 = u64::MAX;

/// Lock helper: a poisoned mutex still holds the last consistent bookkeeping;
/// recovering is safer than panicking every future request on that pod.
pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// The registry hook a connection calls when it becomes terminal, removing
/// exactly itself (identity-checked) from the registry.
pub(crate) trait ConnectionRegistry: Send + Sync {
    /// Drop `key`'s connection when it is still `connection_id`.
    fn remove_connection(&self, key: &str, connection_id: u64);
}

/// One registered consumer of a prompt's events on the shared socket.
struct SubscriberEntry {
    prompt_id: String,
    tx: mpsc::Sender<PodEvent>,
}

/// Ack + extra_data metadata stashed between `submit_prompt` and its
/// `subscribe` call - becomes the queue entry at subscribe time.
#[derive(Clone, Debug, Default)]
pub(crate) struct SubmissionMeta {
    pub(crate) number: Option<i64>,
    pub(crate) workflow_id: Option<String>,
    pub(crate) generation_id: Option<String>,
}

/// Reader/writer handles for ONE socket generation.
struct SocketHandles {
    reader: JoinHandle<()>,
    writer: JoinHandle<()>,
    writer_shutdown: watch::Sender<bool>,
}

/// Background task handles that must be aborted on server-level teardown.
#[derive(Default)]
struct BackgroundTasks {
    supervisor: Option<JoinHandle<()>>,
    idle: Option<JoinHandle<()>>,
}

/// Death signal delivered by a reader/writer task to the supervisor.
struct SocketDeath {
    generation: u64,
    reason: String,
}

/// In-memory connection bookkeeping. Every field is mutated only under the
/// connection's state lock and only for short, await-free sections.
struct ConnectionState {
    closed: bool,
    reconnecting: bool,
    socket_live: bool,
    generation: u64,
    next_subscriber_id: u64,
    subscribers: HashMap<u64, SubscriberEntry>,
    pending_submissions: usize,
    queue: Vec<PodQueueEntry>,
    submission_meta: HashMap<String, SubmissionMeta>,
    buffered: HashMap<String, VecDeque<PodEvent>>,
    last_executing_node: String,
    last_executing_prompt: Option<String>,
    idle_epoch: u64,
    socket_handles: Option<SocketHandles>,
}

impl ConnectionState {
    fn new() -> Self {
        Self {
            closed: false,
            reconnecting: false,
            socket_live: false,
            generation: 0,
            next_subscriber_id: 0,
            subscribers: HashMap::new(),
            pending_submissions: 0,
            queue: Vec::new(),
            submission_meta: HashMap::new(),
            buffered: HashMap::new(),
            last_executing_node: String::new(),
            last_executing_prompt: None,
            idle_epoch: 0,
            socket_handles: None,
        }
    }
}

/// Spawn/connection metadata echoed by the GET list.
struct PodMetaState {
    gpu: Option<String>,
    name: Option<String>,
}

/// Shared internals of one pod connection.
struct ConnectionInner {
    id: u64,
    key: String,
    pod_url: Url,
    client_id: String,
    connected_at: String,
    timings: CloudTimings,
    clock: Arc<dyn CloudClock>,
    http: reqwest::Client,
    connector: Arc<dyn PodSocketConnector>,
    registry: Weak<dyn ConnectionRegistry>,
    state: Mutex<ConnectionState>,
    meta: Mutex<PodMetaState>,
    death_tx: mpsc::Sender<SocketDeath>,
    idle_notify: Notify,
    state_changed: Notify,
    tasks: Mutex<BackgroundTasks>,
}

/// Cheap cloneable handle to one persistent pod connection.
#[derive(Clone)]
pub struct PodConnection {
    inner: Arc<ConnectionInner>,
}

impl std::fmt::Debug for PodConnection {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PodConnection")
            .field("key", &self.inner.key)
            .field("client_id", &self.inner.client_id)
            .field("id", &self.inner.id)
            .field("closed", &self.is_closed())
            .field("reconnecting", &self.is_reconnecting())
            .finish()
    }
}

impl PodConnection {
    /// Build a live connection around an already-handshaked socket and start
    /// its supervisor, idle task, reader and writer.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn spawn_live(
        registry: Weak<dyn ConnectionRegistry>,
        id: u64,
        pod_url: Url,
        client_id: String,
        gpu: Option<String>,
        name: Option<String>,
        timings: CloudTimings,
        clock: Arc<dyn CloudClock>,
        http: reqwest::Client,
        connector: Arc<dyn PodSocketConnector>,
        socket: PodSocketStream,
    ) -> Self {
        let key = pod_key(&pod_url);
        let connected_at = clock.now_iso();
        let (death_tx, death_rx) = mpsc::channel(DEATH_CHANNEL_CAPACITY);
        let inner = Arc::new(ConnectionInner {
            id,
            key,
            pod_url,
            client_id,
            connected_at,
            timings,
            clock,
            http,
            connector,
            registry,
            state: Mutex::new(ConnectionState::new()),
            meta: Mutex::new(PodMetaState { gpu, name }),
            death_tx,
            idle_notify: Notify::new(),
            state_changed: Notify::new(),
            tasks: Mutex::new(BackgroundTasks::default()),
        });
        let connection = Self { inner };

        // Supervisor and idle task are bound to this connection's lifetime;
        // store their handles so close_all can abort them deterministically.
        let supervisor = tokio::spawn(supervise(connection.clone(), death_rx));
        let idle = tokio::spawn(run_idle(connection.clone()));
        {
            let mut tasks = lock(&connection.inner.tasks);
            tasks.supervisor = Some(supervisor);
            tasks.idle = Some(idle);
        }

        connection.attach_socket(socket);
        connection
    }

    // ── identity / liveness ────────────────────────────────────────────

    /// Normalized pod URL - the registry key (`URL.toString()` form).
    pub fn key(&self) -> &str {
        &self.inner.key
    }

    /// Parsed pod URL (prefix path preserved).
    pub fn pod_url(&self) -> &Url {
        &self.inner.pod_url
    }

    /// 32-char hex id shared by the websocket and every POST /prompt.
    pub fn client_id(&self) -> &str {
        &self.inner.client_id
    }

    /// ISO timestamp of the initial connection.
    pub fn connected_at(&self) -> &str {
        &self.inner.connected_at
    }

    /// GPU the pod was spawned on, when known.
    pub fn gpu(&self) -> Option<String> {
        lock(&self.inner.meta).gpu.clone()
    }

    /// Spawn-time pod name, when known.
    pub fn name(&self) -> Option<String> {
        lock(&self.inner.meta).name.clone()
    }

    /// Internal registry identity (guards stale deregistration).
    pub fn id(&self) -> u64 {
        self.inner.id
    }

    /// Whether the connection is terminal (terminated/idle/shutdown).
    pub fn is_closed(&self) -> bool {
        lock(&self.inner.state).closed
    }

    /// Whether the bounded reconnect loop currently owns the pod.
    pub fn is_reconnecting(&self) -> bool {
        lock(&self.inner.state).reconnecting
    }

    /// The pod's server-managed websocket is open and not reconnecting.
    pub fn is_active(&self) -> bool {
        let state = lock(&self.inner.state);
        state.socket_live && !state.reconnecting && !state.closed
    }

    /// Whether the pod is live enough to route/submit: registered and either
    /// active or reconnecting (the reconnect loop may restore it any moment).
    pub fn is_usable(&self) -> bool {
        let state = lock(&self.inner.state);
        !state.closed && (state.socket_live || state.reconnecting)
    }

    /// Refresh spawn metadata on reuse (only provided values are replaced,
    /// matching the origin's `meta?.gpu !== undefined` checks).
    pub fn refresh_meta(&self, gpu: Option<&str>, name: Option<&str>) {
        let mut meta = lock(&self.inner.meta);
        if let Some(gpu) = gpu {
            meta.gpu = Some(gpu.to_string());
        }
        if let Some(name) = name {
            meta.name = Some(name.to_string());
        }
    }

    /// Current socket generation (staleness guard for task callbacks).
    fn current_generation(&self) -> u64 {
        lock(&self.inner.state).generation
    }

    /// Await the next reconnect/termination state transition. Registry waits
    /// pair this with a bounded sleep so a missed notification only costs one
    /// cadence tick.
    pub(crate) async fn wait_state_changed(&self) {
        self.inner.state_changed.notified().await;
    }

    /// The connection's immutable timings (submission/recovery read these).
    pub(crate) fn timings(&self) -> &CloudTimings {
        &self.inner.timings
    }

    /// The shared HTTP client (submission/recovery).
    pub(crate) fn http(&self) -> &reqwest::Client {
        &self.inner.http
    }

    // ── snapshot ───────────────────────────────────────────────────────

    /// `GET /v1/comfy/cloud` entry for this pod, or `None` when terminal.
    /// Pure in-memory read - never contacts the pod.
    pub fn snapshot(&self) -> Option<PodSocketInfo> {
        let (gpu, name) = {
            let meta = lock(&self.inner.meta);
            (meta.gpu.clone(), meta.name.clone())
        };
        let state = lock(&self.inner.state);
        if state.closed {
            return None;
        }
        Some(PodSocketInfo {
            pod_url: self.inner.key.clone(),
            gpu,
            name,
            client_id: self.inner.client_id.clone(),
            // A reconnecting pod reports active:false - its socket is
            // momentarily down, but the pod stays registered.
            active: state.socket_live && !state.reconnecting,
            prompts: state.queue.len() + state.pending_submissions,
            queue: state.queue.clone(),
            connected_at: self.inner.connected_at.clone(),
        })
    }

    // ── pending-submission accounting ──────────────────────────────────

    /// Count one in-flight submission (and suspend the idle countdown).
    pub(crate) fn pending_begin(&self) {
        {
            let mut state = lock(&self.inner.state);
            state.pending_submissions += 1;
            state.idle_epoch = state.idle_epoch.wrapping_add(1);
        }
        self.inner.idle_notify.notify_waiters();
    }

    /// Release one pending count, discarding its stashed meta when given.
    /// Saturating: a double release can never underflow or leak negative
    /// counts into the GET list.
    pub(crate) fn pending_release(&self, prompt_id: Option<&str>) {
        {
            let mut state = lock(&self.inner.state);
            state.pending_submissions = state.pending_submissions.saturating_sub(1);
            if let Some(prompt_id) = prompt_id {
                state.submission_meta.remove(prompt_id);
            }
            state.idle_epoch = state.idle_epoch.wrapping_add(1);
        }
        self.inner.idle_notify.notify_waiters();
    }

    /// Stash ack/extra_data metadata for a prompt awaiting subscription.
    pub(crate) fn stash_submission_meta(&self, prompt_id: String, meta: SubmissionMeta) {
        lock(&self.inner.state)
            .submission_meta
            .insert(prompt_id, meta);
    }

    /// Balance a submission that will never be subscribed (validation-error
    /// ack, dead socket) so the pod's in-flight count stays honest.
    pub fn release_submission(&self, prompt_id: Option<&str>) {
        self.pending_release(prompt_id);
    }

    // ── subscribe ──────────────────────────────────────────────────────

    /// Register a prompt_id consumer on the shared socket.
    ///
    /// Atomically (one lock section):
    ///   * transfers one pending submission into the queue entry (saturating
    ///     decrement, so a subscribe without a matching submit cannot underflow);
    ///   * creates/lifts the `queued` queue entry from stashed ack metadata;
    ///   * flushes events buffered before registration, IN ORDER, by
    ///     `try_send` while still holding the lock - so a live event can never
    ///     overtake the buffered prefix;
    ///   * if that flush carried a terminal for an already-finished run, the
    ///     just-created queue entry is drained immediately (the origin's
    ///     buffered-flush cleanup).
    ///
    /// A terminated pod never delivers another event, so subscribing to one
    /// yields a single `prompt_error` (ghost-job prevention) and no queue
    /// entry. The returned [`Subscription`] removes its subscriber on drop;
    /// the queue entry is intentionally NOT removed by cancellation - it
    /// tracks the pod's execution.
    pub fn subscribe(&self, prompt_id: &str) -> Subscription {
        let (tx, rx) = mpsc::channel(SUBSCRIBER_CHANNEL_CAPACITY);
        let guard = {
            let mut state = lock(&self.inner.state);
            if state.closed {
                state.pending_submissions = state.pending_submissions.saturating_sub(1);
                state.idle_epoch = state.idle_epoch.wrapping_add(1);
                drop(state);
                // try_send cannot fail: the channel is empty and far larger
                // than one event. A dead pod still owes this prompt a
                // terminal, so consumers never hang silently.
                let _ = tx.try_send(event::prompt_error_event(format!(
                    "ComfyUI websocket for {} is closed — the pod can no longer deliver this prompt's events",
                    self.inner.key
                )));
                None
            } else {
                let id = state.next_subscriber_id;
                state.next_subscriber_id = state.next_subscriber_id.wrapping_add(1);
                state.subscribers.insert(
                    id,
                    SubscriberEntry {
                        prompt_id: prompt_id.to_string(),
                        tx: tx.clone(),
                    },
                );
                state.pending_submissions = state.pending_submissions.saturating_sub(1);

                if !prompt_id.is_empty() {
                    let meta = state.submission_meta.remove(prompt_id).unwrap_or_default();
                    let entry = PodQueueEntry {
                        prompt_id: prompt_id.to_string(),
                        number: meta.number,
                        status: PodQueueStatus::Queued,
                        workflow_id: meta.workflow_id,
                        generation_id: meta.generation_id,
                        queued_at: self.inner.clock.now_iso(),
                        started_at: None,
                    };
                    // Replace in place to keep insertion order on re-subscribe.
                    if let Some(existing) = state
                        .queue
                        .iter_mut()
                        .find(|existing| existing.prompt_id == prompt_id)
                    {
                        *existing = entry;
                    } else {
                        state.queue.push(entry);
                    }
                }

                if let Some(early) = state.buffered.remove(prompt_id) {
                    let saw_terminal = early.iter().any(PodEvent::is_terminal);
                    for buffered_event in early {
                        // Capacity is >= the buffer cap, so this never drops.
                        let _ = tx.try_send(buffered_event);
                    }
                    if saw_terminal {
                        state.queue.retain(|entry| entry.prompt_id != prompt_id);
                        state.submission_meta.remove(prompt_id);
                    }
                }

                state.idle_epoch = state.idle_epoch.wrapping_add(1);
                drop(state);
                Some(SubscriptionGuard {
                    connection: self.clone(),
                    id,
                })
            }
        };
        // Every subscribe path transitions the pending count / queue state;
        // let the idle task re-evaluate (armed, restarted, or suspended).
        self.inner.idle_notify.notify_waiters();
        Subscription { rx, guard }
    }

    /// Remove one subscriber. Queue membership is untouched by design.
    fn unsubscribe(&self, id: u64) {
        lock(&self.inner.state).subscribers.remove(&id);
    }

    // ── test hooks ─────────────────────────────────────────────────────
    // Scratch/test-only observability for races that public APIs deliberately
    // hide (a subscription's own `is_registered` stays true until its guard is
    // dropped, even when routing closed the stream). None of these compile into
    // production builds.

    /// Current idle epoch. Tests capture it BEFORE injecting work to model an
    /// idle timer that already fired with a now-stale view.
    #[cfg(test)]
    pub(crate) fn idle_epoch_for_test(&self) -> u64 {
        lock(&self.inner.state).idle_epoch
    }

    /// Run the exact idle final transition with a captured epoch.
    #[cfg(test)]
    pub(crate) fn terminate_if_idle_for_test(&self, epoch: u64, reason: &str) -> bool {
        self.terminate_if_idle(epoch, reason.to_string())
    }

    /// Registered subscriber count, for the stalled-subscriber regression.
    #[cfg(test)]
    pub(crate) fn subscriber_count_for_test(&self) -> usize {
        lock(&self.inner.state).subscribers.len()
    }

    /// Stashed submission-metadata count, for the pending-guard regressions
    /// (a released/adopted count must drop its key with it).
    #[cfg(test)]
    pub(crate) fn submission_meta_len_for_test(&self) -> usize {
        lock(&self.inner.state).submission_meta.len()
    }

    // ── socket lifecycle ───────────────────────────────────────────────

    /// Wire a freshly handshaked socket onto this connection: increment the
    /// generation, spawn the one reader + writer, and publish them. A death
    /// that raced the spawn wins: the new tasks are aborted instead of
    /// resurrecting a socket the supervisor already declared dead.
    fn attach_socket(&self, socket: PodSocketStream) {
        let (sink, stream) = socket.split();
        let generation = {
            let mut state = lock(&self.inner.state);
            if state.closed {
                // Teardown raced the handshake; don't spawn anything.
                return;
            }
            state.generation = state.generation.wrapping_add(1);
            state.socket_live = true;
            state.reconnecting = false;
            state.generation
        };

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let reader = tokio::spawn(run_reader(self.clone(), generation, stream));
        let writer = tokio::spawn(run_writer(
            self.clone(),
            generation,
            sink,
            shutdown_rx,
            self.inner.timings.heartbeat_ms,
        ));

        let mut published = false;
        let mut handles = Some(SocketHandles {
            reader,
            writer,
            writer_shutdown: shutdown_tx.clone(),
        });
        {
            let mut state = lock(&self.inner.state);
            if !state.closed && !state.reconnecting && state.generation == generation {
                state.socket_handles = handles.take();
                state.idle_epoch = state.idle_epoch.wrapping_add(1);
                published = true;
            }
        }
        if !published {
            // A death signal landed between generation bump and publication.
            if let Some(handles) = handles {
                let _ = handles.writer_shutdown.send(true);
                handles.reader.abort();
                handles.writer.abort();
            }
        }
        self.inner.state_changed.notify_waiters();
        self.inner.idle_notify.notify_waiters();
    }

    /// Called by a reader/writer task when its socket is gone. Only the FIRST
    /// signal for the CURRENT generation takes effect; stale corpses and
    /// duplicate error+close pairs are inert. Marks the pod reconnecting
    /// (registered but active:false), stops the sibling task and hands over to
    /// the supervisor's bounded reconnect loop.
    fn report_death(&self, generation: u64, reason: String) {
        let handles = {
            let mut state = lock(&self.inner.state);
            if state.closed || state.generation != generation || state.reconnecting {
                return;
            }
            state.reconnecting = true;
            state.socket_live = false;
            // Suspend the idle countdown for the whole reconnect window - a
            // reconnecting pod is not idle.
            state.idle_epoch = state.idle_epoch.wrapping_add(1);
            state.socket_handles.take()
        };
        if let Some(handles) = handles {
            let _ = handles.writer_shutdown.send(true);
            handles.reader.abort();
            handles.writer.abort();
        }
        // Capacity 8 and one death per generation: try_send only fails if the
        // supervisor is gone, in which case the pod is already terminal.
        let _ = self
            .inner
            .death_tx
            .try_send(SocketDeath { generation, reason });
        self.inner.state_changed.notify_waiters();
        self.inner.idle_notify.notify_waiters();
    }

    /// Server-initiated termination: fail every riding prompt with
    /// `prompt_error`, deregister the pod and stop every task. Idempotent.
    pub fn terminate(&self, reason: impl Into<String>) {
        // Explicit termination is a server/reconnect verdict, not an idleness
        // hypothesis: it stays unconditional (no queue/pending requirement).
        self.terminate_inner(reason.into(), None);
    }

    /// Idle-task verdict: revalidate the captured `idle_epoch`, an empty queue
    /// and zero pending submissions ATOMICALLY with the final closed transition.
    /// Returns `true` when this call terminated the pod; `false` when work or
    /// churn (or an earlier termination) won the race, in which case the idle
    /// task must re-arm instead of killing new work.
    fn terminate_if_idle(&self, epoch: u64, reason: String) -> bool {
        self.terminate_inner(reason, Some(epoch))
    }

    /// Shared termination path. `idle_epoch` is `Some` only for the idle
    /// verdict: the guard is evaluated under the very same state lock that sets
    /// `closed`, so a `subscribe` / `pending_begin` / reconnect that lands after
    /// the timer fired always either wins the lock first (guard fails, pod
    /// survives) or observes the closed pod (and fails itself). No new queue
    /// requirement is added to explicit/reconnect termination.
    fn terminate_inner(&self, reason: String, idle_epoch: Option<u64>) -> bool {
        let (subscribers, handles) = {
            let mut state = lock(&self.inner.state);
            if state.closed {
                return false;
            }
            if let Some(epoch) = idle_epoch {
                // The epoch check subsumes the other two today (every queue and
                // pending transition bumps it), but all three invariants are
                // revalidated explicitly so future mutations that forget to
                // bump cannot silently reintroduce the idle-kills-work race.
                if state.reconnecting
                    || state.idle_epoch != epoch
                    || !state.queue.is_empty()
                    || state.pending_submissions != 0
                {
                    return false;
                }
            }
            state.closed = true;
            state.reconnecting = false;
            state.socket_live = false;
            state.idle_epoch = state.idle_epoch.wrapping_add(1);
            let subscribers = state
                .subscribers
                .drain()
                .map(|(_, entry)| entry.tx)
                .collect::<Vec<_>>();
            let handles = state.socket_handles.take();
            state.queue.clear();
            state.submission_meta.clear();
            state.buffered.clear();
            (subscribers, handles)
        };

        if let Some(handles) = handles {
            // Ask the writer for a clean close frame, and stop reading.
            let _ = handles.writer_shutdown.send(true);
            handles.reader.abort();
        }
        if let Some(registry) = self.inner.registry.upgrade() {
            registry.remove_connection(&self.inner.key, self.inner.id);
        }
        tracing::error!(pod = %self.inner.key, reason = %reason, "Cloud pod terminated");
        let terminal = event::prompt_error_event(&reason);
        for tx in subscribers {
            // A completely stalled subscriber can miss the terminal when its
            // bounded channel is full of earlier events; try_send keeps
            // termination non-blocking and leak-free.
            let _ = tx.try_send(terminal.clone());
        }
        // Wake the supervisor (blocked on death_rx) and the idle task.
        let _ = self.inner.death_tx.try_send(SocketDeath {
            generation: TERMINATE_SENTINEL_GENERATION,
            reason: String::new(),
        });
        self.inner.state_changed.notify_waiters();
        self.inner.idle_notify.notify_waiters();
        true
    }

    /// Server-level shutdown: deregister + stop every task WITHOUT eventing
    /// subscribers (the origin's `closeAllPodSockets` semantics).
    pub(crate) fn close_quietly(&self) {
        let handles = {
            let mut state = lock(&self.inner.state);
            if state.closed {
                return;
            }
            state.closed = true;
            state.reconnecting = false;
            state.socket_live = false;
            state.idle_epoch = state.idle_epoch.wrapping_add(1);
            state.subscribers.clear();
            state.queue.clear();
            state.submission_meta.clear();
            state.buffered.clear();
            state.socket_handles.take()
        };
        if let Some(handles) = handles {
            let _ = handles.writer_shutdown.send(true);
            handles.reader.abort();
            handles.writer.abort();
        }
        let (supervisor, idle) = {
            let mut tasks = lock(&self.inner.tasks);
            (tasks.supervisor.take(), tasks.idle.take())
        };
        if let Some(supervisor) = supervisor {
            supervisor.abort();
        }
        if let Some(idle) = idle {
            idle.abort();
        }
        if let Some(registry) = self.inner.registry.upgrade() {
            registry.remove_connection(&self.inner.key, self.inner.id);
        }
        self.inner.state_changed.notify_waiters();
    }

    // ── event routing ──────────────────────────────────────────────────

    /// Snapshot the `executing` attribution for a binary frame. Taken BEFORE
    /// the base64 await; the sequential reader guarantees no later text frame
    /// can advance it in between.
    fn preview_attribution(&self) -> (String, Option<String>) {
        let state = lock(&self.inner.state);
        (
            state.last_executing_node.clone(),
            state.last_executing_prompt.clone(),
        )
    }

    /// Deliver one event to its prompt_id's subscriber(s), buffer it for a
    /// not-yet-subscribed prompt, or broadcast it. Also drives the pod's
    /// authoritative queue registry (execution_start flips queued -> running,
    /// a terminal removes the entry + bumps the idle epoch).
    ///
    /// SYNCHRONOUS ON PURPOSE: routing runs on the pod's sole reader task and
    /// must never await a subscriber. The TypeScript origin enqueued
    /// synchronously with no HTTP backpressure into the socket reader; awaiting
    /// `tx.send` here would let one stalled 264-slot subscriber freeze parsing
    /// and delivery for EVERY prompt on the pod.
    fn route_event(&self, event: PodEvent) {
        let mut idle_changed = false;
        let mut buffered = false;
        let mut targets: Vec<(u64, mpsc::Sender<PodEvent>)> = Vec::new();

        {
            let mut state = lock(&self.inner.state);
            if state.closed {
                return;
            }

            // Track the executing node so following binary preview frames can
            // be attributed to it (and routed to its prompt).
            if event.kind == "executing"
                && let Some(node) = event.data.get("node").and_then(Value::as_str)
                && !node.is_empty()
            {
                state.last_executing_node = node.to_string();
                state.last_executing_prompt = event.prompt_id().map(str::to_string);
            }

            match event.prompt_id().map(str::to_string) {
                Some(prompt_id) => {
                    // Queue bookkeeping mirrors the pod's own execution state
                    // machine, for subscribers AND buffered orphans alike.
                    if let Some(index) = state
                        .queue
                        .iter()
                        .position(|entry| entry.prompt_id == prompt_id)
                    {
                        if event.kind == "execution_start"
                            && state.queue[index].status == PodQueueStatus::Queued
                        {
                            state.queue[index].status = PodQueueStatus::Running;
                            state.queue[index].started_at = Some(self.inner.clock.now_iso());
                        } else if event.is_terminal() {
                            state.queue.remove(index);
                            state.submission_meta.remove(&prompt_id);
                            idle_changed = true;
                        }
                    }

                    for (id, entry) in &state.subscribers {
                        if entry.prompt_id == prompt_id {
                            targets.push((*id, entry.tx.clone()));
                        }
                    }
                    if targets.is_empty() {
                        // Only the buffered copy is retained; delivery is
                        // skipped below (nothing to send).
                        event::push_buffered(&mut state.buffered, &prompt_id, event.clone());
                        buffered = true;
                    }
                }
                None => {
                    // Unattributed event (status broadcast, ...) - every
                    // subscriber, the shape per-prompt consumers observed.
                    for (id, entry) in &state.subscribers {
                        targets.push((*id, entry.tx.clone()));
                    }
                }
            }
        }

        if idle_changed {
            self.bump_idle_epoch();
        }
        if buffered {
            return;
        }
        // Non-blocking ordered fan-out. This is the only routing task, so
        // `try_send` still preserves arrival order per subscriber. A full
        // channel means that consumer is slower than the bounded buffer; the
        // only bounded alternatives are (a) park the sole reader and stall
        // every prompt on the pod, or (b) close only that stream. Choose (b):
        // dropping its sender ends the latter's stream (tracking synthesizes
        // its failure on stream end, direct NDJSON simply ends) while healthy
        // peers keep receiving every subsequent event in order. The pod queue
        // entry is NEVER touched here - it belongs to the pod's execution and
        // only a real terminal / explicit termination removes it.
        let mut dropped = Vec::new();
        for (id, tx) in targets {
            match tx.try_send(event.clone()) {
                Ok(()) => {}
                // Closed: receiver already gone (guard drop pending).
                // Full: stalled behind the bounded subscriber buffer.
                Err(mpsc::error::TrySendError::Closed(_)) => dropped.push(id),
                Err(mpsc::error::TrySendError::Full(_)) => {
                    tracing::warn!(
                        pod = %self.inner.key,
                        subscriber = id,
                        "Dropping a pod subscriber that exhausted its bounded event buffer"
                    );
                    dropped.push(id);
                }
            }
        }
        if !dropped.is_empty() {
            // One lock section for the removals; no subscriber output is
            // awaited and no queue entry is modified.
            let mut state = lock(&self.inner.state);
            for id in dropped {
                state.subscribers.remove(&id);
            }
        }
    }

    /// Bump the idle epoch + wake the idle task.
    fn bump_idle_epoch(&self) {
        {
            let mut state = lock(&self.inner.state);
            state.idle_epoch = state.idle_epoch.wrapping_add(1);
        }
        self.inner.idle_notify.notify_waiters();
    }
}

// ── Subscription handle ───────────────────────────────────────────────────

/// Bounded event stream for one prompt on a pod's shared socket. Dropping it
/// unregisters the subscriber (the pod keeps executing; the queue entry stays
/// until the pod's terminal event).
pub struct Subscription {
    rx: mpsc::Receiver<PodEvent>,
    guard: Option<SubscriptionGuard>,
}

impl std::fmt::Debug for Subscription {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Subscription")
            .field("registered", &self.guard.is_some())
            .finish()
    }
}

impl Subscription {
    /// Await the next event; `None` once the subscriber is gone and every
    /// queued event was consumed.
    pub async fn recv(&mut self) -> Option<PodEvent> {
        self.rx.recv().await
    }

    /// Non-blocking poll (tests/diagnostics).
    pub fn try_recv(&mut self) -> Result<PodEvent, mpsc::error::TryRecvError> {
        self.rx.try_recv()
    }

    /// Whether this subscription is still registered on the socket.
    pub fn is_registered(&self) -> bool {
        self.guard.is_some()
    }
}

/// Removes the subscriber when the stream is dropped.
struct SubscriptionGuard {
    connection: PodConnection,
    id: u64,
}

impl Drop for SubscriptionGuard {
    fn drop(&mut self) {
        self.connection.unsubscribe(self.id);
    }
}

// ── Reader ────────────────────────────────────────────────────────────────

/// The ONE socket reader: parse, attribute, encode previews and route in
/// arrival order; report the socket's death when the stream ends.
async fn run_reader(
    connection: PodConnection,
    generation: u64,
    mut stream: SplitStream<PodSocketStream>,
) {
    let mut death_reason: Option<String> = None;
    while let Some(message) = stream.next().await {
        match message {
            Ok(Message::Text(text)) => {
                // Malformed JSON frames are dropped; they route nowhere.
                if let Some(event) = PodEvent::from_json_text(text.as_str()) {
                    connection.route_event(event);
                }
            }
            Ok(Message::Binary(bytes)) => {
                if let Some(frame) = event::parse_preview_frame(bytes) {
                    let (node, prompt_id) = connection.preview_attribution();
                    let encoded = event::encode_preview_payload(frame.payload).await;
                    let preview =
                        event::preview_event(&node, prompt_id.as_deref(), frame.mime, &encoded);
                    connection.route_event(preview);
                }
            }
            Ok(Message::Close(frame)) => {
                death_reason = Some(match frame {
                    Some(frame) => format!(
                        "ComfyUI websocket closed by the cloud server (code {})",
                        u16::from(frame.code)
                    ),
                    None => "ComfyUI websocket closed by the cloud server".to_string(),
                });
                break;
            }
            // Protocol frames are handled by tungstenite; nothing routes.
            Ok(Message::Ping(_)) | Ok(Message::Pong(_)) | Ok(Message::Frame(_)) => {}
            Err(error) => {
                death_reason = Some(format!("ComfyUI websocket errored: {error}"));
                break;
            }
        }
    }
    let reason =
        death_reason.unwrap_or_else(|| "ComfyUI websocket closed by the cloud server".to_string());
    connection.report_death(generation, reason);
}

// ── Writer / heartbeat ────────────────────────────────────────────────────

/// The ONE socket writer: protocol pings on the configured cadence and a
/// clean close frame when the server tears the pod down.
async fn run_writer(
    connection: PodConnection,
    generation: u64,
    mut sink: SplitSink<PodSocketStream, Message>,
    mut shutdown: watch::Receiver<bool>,
    heartbeat_ms: u64,
) {
    let mut heartbeat = tokio::time::interval(CloudTimings::duration(heartbeat_ms));
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // The first interval tick completes immediately; consume it so the first
    // ping lands one full cadence after connect.
    heartbeat.tick().await;

    loop {
        tokio::select! {
            _ = heartbeat.tick() => {
                if connection.is_closed()
                    || connection.current_generation() != generation
                    || connection.is_reconnecting()
                {
                    // Send the close frame explicitly; the futures `close()`
                    // adapter does not take a close frame on a split sink.
                    let _ = sink.send(Message::Close(None)).await;
                    return;
                }
                // A failed PING WRITE means the transport is broken -> the
                // bounded reconnect loop decides the pod's fate. A quiet pod
                // is healthy; pongs are not required.
                if let Err(error) = sink.send(Message::Ping(Bytes::new())).await {
                    connection.report_death(
                        generation,
                        format!("ComfyUI websocket stopped responding: {error}"),
                    );
                    return;
                }
            }
            result = shutdown.changed() => {
                // false->true (server termination) or the sender dropped
                // (handles replaced): close best-effort and stop.
                let _ = result;
                let _ = sink.send(Message::Close(None)).await;
                return;
            }
        }
    }
}

// ── Reconnect supervisor ──────────────────────────────────────────────────

/// Owns the bounded reconnect loop for this connection. A death for a stale
/// generation is ignored; a successful handshake keeps the SAME connection
/// object (subscribers, queue, client id and registry entry all survive);
/// budget exhaustion is the terminal verdict.
async fn supervise(connection: PodConnection, mut deaths: mpsc::Receiver<SocketDeath>) {
    while let Some(death) = deaths.recv().await {
        if connection.is_closed() {
            return;
        }
        if death.generation != connection.current_generation() {
            // Stale corpse (or the terminate sentinel already past the closed
            // check): ignore.
            continue;
        }
        let reconnected = reconnect(&connection, death.reason).await;
        if !reconnected {
            return;
        }
    }
}

/// Re-handshake until the reconnect budget is spent. The handshake IS the
/// liveness verification: a truly dead pod refuses immediately, so the loop
/// burns through the budget fast in the common case. Every attempt reuses the
/// pod's client id so in-flight prompts resume routing on success.
async fn reconnect(connection: &PodConnection, reason: String) -> bool {
    let timings = &connection.inner.timings;
    let deadline = Instant::now() + CloudTimings::duration(timings.reconnect_timeout_ms);
    let websocket_url = websocket_url(&connection.inner.pod_url, &connection.inner.client_id);
    let mut last_error = String::from("unknown error");

    while !connection.is_closed() {
        let now = Instant::now();
        if now >= deadline {
            break;
        }
        let remaining = deadline.saturating_duration_since(now);
        let attempt_budget = remaining.min(CloudTimings::duration(timings.reconnect_retry_ms));
        match tokio::time::timeout(
            attempt_budget,
            connection.inner.connector.connect(&websocket_url),
        )
        .await
        {
            Ok(Ok(socket)) => {
                if connection.is_closed() {
                    // Teardown raced the handshake - drop the fresh socket.
                    return false;
                }
                connection.attach_socket(socket);
                tracing::info!(
                    pod = %connection.key(),
                    reason = %reason,
                    "Cloud pod websocket reconnected"
                );
                return true;
            }
            Ok(Err(error)) => last_error = error,
            Err(_) => {
                last_error = String::from("Timed out connecting to ComfyUI websocket");
            }
        }
        if connection.is_closed() {
            return false;
        }
        let now = Instant::now();
        if now >= deadline {
            break;
        }
        tokio::time::sleep(
            deadline
                .saturating_duration_since(now)
                .min(CloudTimings::duration(timings.reconnect_retry_ms)),
        )
        .await;
    }

    if connection.is_closed() {
        return false;
    }
    let seconds = (timings.reconnect_timeout_ms as f64 / 1000.0).round() as i64;
    connection.terminate(format!(
        "{reason} — the pod never came back within {seconds}s of reconnect attempts ({last_error})"
    ));
    false
}

// ── Idle countdown ────────────────────────────────────────────────────────

/// One idle task per connection. The countdown is armed only while the pod is
/// connected, not reconnecting, and has neither a queue entry nor a pending
/// submission; any transition bumps the epoch and wakes this task, so a stale
/// timer can never terminate a busy pod.
async fn run_idle(connection: PodConnection) {
    loop {
        let (epoch, armed) = {
            let state = lock(&connection.inner.state);
            if state.closed {
                return;
            }
            let armed =
                if state.reconnecting || !state.queue.is_empty() || state.pending_submissions > 0 {
                    None
                } else {
                    CloudTimings::idle_duration(connection.inner.timings.idle_timeout_ms)
                };
            (state.idle_epoch, armed)
        };

        match armed {
            None => {
                // Suspended: wait for any transition or termination.
                tokio::select! {
                    _ = connection.inner.idle_notify.notified() => {}
                    _ = connection.inner.state_changed.notified() => {}
                }
            }
            Some(timeout) => {
                let fire = tokio::select! {
                    _ = tokio::time::sleep(timeout) => true,
                    _ = connection.inner.idle_notify.notified() => false,
                    _ = connection.inner.state_changed.notified() => false,
                };
                if fire {
                    // The old code checked these fields under one lock, dropped
                    // it, then called `terminate` - a subscribe/pending submit
                    // landing in that gap was killed by an already-decided idle
                    // verdict. `terminate_if_idle` performs the SAME checks while
                    // holding the lock that flips `closed`, so the check and the
                    // transition are one atomic step. A failed revalidation
                    // simply re-arms: the loop top recomputes the next wait from
                    // the new epoch/queue/pending state.
                    let seconds =
                        (connection.inner.timings.idle_timeout_ms as f64 / 1000.0).round() as i64;
                    let reason = format!(
                        "Pod idle — no queued prompts for {seconds}s (COMFY_DASHBOARD_POD_IDLE_TIMEOUT_MS)"
                    );
                    if connection.terminate_if_idle(epoch, reason) {
                        return;
                    }
                }
            }
        }
    }
}
