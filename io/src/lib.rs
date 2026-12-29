//! `turso_core::IO` and `turso_core::File` implemented over
//! `dekopon:storage/durable-files`.
//!
//! The engine reaches nothing else. Storage, entropy, and both clocks all
//! arrive through this module's host imports, which is what keeps the
//! generated component free of WASI and of any platform dependency.
//!
//! Two properties are load-bearing and easy to lose in a refactor:
//!
//! * `pread` zero-fills. `durable-files` returns only the bytes that exist,
//!   and the contract explicitly delegates the zero-fill to the adapter. Turso
//!   treats any short read as a hard `CompletionError::ShortRead`.
//! * Entropy is chunked. The host caps a single `random-bytes` call at
//!   256 bytes and rejects anything larger outright, so an unchunked request
//!   returns an error rather than a short buffer — which would otherwise leave
//!   a caller's buffer silently unfilled.
//!
//! This crate defines the `__dekopon_monotonic_time_ns` and `__dekopon_wall_time_ms` clock seams
//! the patched Turso engine declares; an embedder must not define them again.

use std::cell::{Cell, RefCell};
use std::sync::Arc;

use dekopon_provider_sdk::provider::{DurableFiles, Storage, durable_files as df};

pub use turso_core;
thread_local! {
    static STORAGE: RefCell<Option<Storage<DurableFiles>>> = const { RefCell::new(None) };
}
pub(crate) fn with_storage<T>(storage: Storage<DurableFiles>, run: impl FnOnce() -> T) -> T {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            STORAGE.with(|cell| *cell.borrow_mut() = None);
        }
    }
    STORAGE.with(|cell| *cell.borrow_mut() = Some(storage));
    let _reset = Reset;
    run()
}
fn storage<T>(
    call: impl FnOnce(&Storage<DurableFiles>) -> std::result::Result<T, df::StorageError>,
) -> std::result::Result<T, df::StorageError> {
    STORAGE.with(|cell| call(cell.borrow().as_ref().ok_or(df::StorageError::Io)?))
}
use turso_core::io::FileSyncType;
use turso_core::{
    Buffer, Clock, Completion, CompletionError, Connection, Database, File, IO, LimboError,
    MonotonicInstant, OpenFlags, OpenOptions, Result, SqliteDialect, StepResult, WallClockInstant,
};

/// The fixed namespace database shared by all callers of this adapter.
pub const DATABASE: &str = "main.db";
/// The page size used for both providers' database connections.
pub const PAGE_SIZE: u32 = 65_536;
/// The per-connection page cache size.
pub const CACHE_PAGES: u32 = 256;
const CHECKPOINT: &str = "PRAGMA wal_checkpoint(TRUNCATE)";

/// Opens `main.db` for writing, creating it if it is absent, and checkpoints it before returning.
pub fn with_database<T, E>(
    storage: Storage<DurableFiles>,
    error: impl Fn(&'static str, String) -> E,
    run: impl FnOnce(&Arc<Connection>, &Arc<dyn IO>) -> std::result::Result<T, E>,
) -> std::result::Result<T, E> {
    with_storage(storage, || {
        let engine: Arc<dyn IO> = Arc::new(DekoponIo::new());
        let database = Database::open_file(Arc::clone(&engine), DATABASE, Arc::new(SqliteDialect))
            .map_err(|e| error("open", e.to_string()))?;
        let connection = database
            .connect()
            .map_err(|e| error("connect", e.to_string()))?;
        let result = (|| {
            checkpoint_sql(
                &connection,
                &engine,
                &format!("PRAGMA page_size = {PAGE_SIZE}"),
            )
            .map_err(|(stage, detail)| error(stage, detail))?;
            checkpoint_sql(
                &connection,
                &engine,
                &format!("PRAGMA cache_size = {CACHE_PAGES}"),
            )
            .map_err(|(stage, detail)| error(stage, detail))?;
            run(&connection, &engine)
        })();
        // The engine refuses to checkpoint inside an open transaction, so roll it
        // back first or the frames committed earlier in this call stay in the WAL.
        let open = !connection.get_auto_commit();
        let rollback = if open {
            checkpoint_sql(&connection, &engine, "ROLLBACK")
        } else {
            Ok(())
        };
        // Turso does not checkpoint automatically. Never strand WAL frames when
        // stdout closes early or the user's SQL fails after earlier commits.
        let checkpoint = checkpoint_sql(&connection, &engine, CHECKPOINT);
        let value = result?;
        rollback.map_err(|(_, detail)| error("rollback", detail))?;
        close_result(open, checkpoint).map_err(|(stage, detail)| error(stage, detail))?;
        Ok(value)
    })
}

type SqlResult = std::result::Result<(), (&'static str, String)>;

fn close_result(rolled_back: bool, checkpoint: SqlResult) -> SqlResult {
    if rolled_back {
        return Err((
            "open-transaction",
            "BEGIN without COMMIT; rolled back".to_owned(),
        ));
    }
    checkpoint.map_err(|(_, detail)| {
        (
            "checkpoint",
            format!(
                "every statement ran and its changes are saved, but closing the database failed ({detail}); sending them again would do them twice"
            ),
        )
    })
}

/// Opens `main.db` for reading only, which is all a read-only storage grant allows.
///
/// Returns `Ok(None)` without calling `run` when the database was never created. One that was
/// opened for writing and never written is there, with no tables. Rows a cut-off writer left in
/// the write-ahead log are read, and the log is left for the next writer to checkpoint.
///
/// The engine refuses a write inside `run` with [`LimboError::ReadOnly`]; [`read_only_message`]
/// words it for a caller. It does not refuse `PRAGMA wal_checkpoint`: under a read-only grant the
/// storage host does, and that ends the whole call.
pub fn with_database_read_only<T, E>(
    storage: Storage<DurableFiles>,
    error: impl Fn(&'static str, String) -> E,
    run: impl FnOnce(&Arc<Connection>, &Arc<dyn IO>) -> std::result::Result<T, E>,
) -> std::result::Result<Option<T>, E> {
    with_storage(storage, || {
        let engine: Arc<dyn IO> = Arc::new(DekoponIo::new());
        let options = OpenOptions::new(Arc::new(SqliteDialect)).flags(OpenFlags::ReadOnly);
        let database = match Database::open(Arc::clone(&engine), DATABASE, options) {
            Ok(database) => database,
            // Only `main.db` can be missing here: the engine reads on without a log.
            Err(LimboError::CompletionError(CompletionError::IOError(
                std::io::ErrorKind::NotFound,
                _,
            ))) => return Ok(None),
            Err(e) => return Err(error("open", e.to_string())),
        };
        let connection = database
            .connect()
            .map_err(|e| error("connect", e.to_string()))?;
        checkpoint_sql(
            &connection,
            &engine,
            &format!("PRAGMA cache_size = {CACHE_PAGES}"),
        )
        .map_err(|(stage, detail)| error(stage, detail))?;
        run(&connection, &engine).map(Some)
    })
}

/// The engine's message for `error`, except that a write refused by
/// [`with_database_read_only`] says so in words that name the database.
pub fn read_only_message(error: &LimboError) -> String {
    if matches!(error, LimboError::ReadOnly) {
        "the database is open for reading only".to_owned()
    } else {
        error.to_string()
    }
}

fn checkpoint_sql(connection: &Arc<Connection>, engine: &Arc<dyn IO>, sql: &str) -> SqlResult {
    let mut statement = connection
        .prepare(sql)
        .map_err(|e| ("prepare", e.to_string()))?;
    loop {
        match statement.step().map_err(|e| ("step", e.to_string()))? {
            // Turso can signal a failed checkpoint in the first column and still reach Done.
            StepResult::Row if sql == CHECKPOINT => {
                let row = statement
                    .row()
                    .ok_or_else(|| ("step", "missing checkpoint row".to_owned()))?;
                if row.get::<i64>(0).map_err(|e| ("step", e.to_string()))? != 0 {
                    return Err(("busy", format!("{sql} returned busy")));
                }
            }
            StepResult::IO => engine.step().map_err(|e| ("io", e.to_string()))?,
            StepResult::Done => return Ok(()),
            StepResult::Interrupt => return Err(("interrupted", sql.to_owned())),
            StepResult::Busy => return Err(("busy", sql.to_owned())),
            _ => {}
        }
    }
}

/// The host rejects a `random-bytes` request above this outright.
const MAX_ENTROPY_PER_CALL: usize = 256;

// ---------- call trace ----------

/// Per-invocation host-call counters, so a component that links this adapter can
/// see the exact I/O an engine produced.
#[derive(Default, Clone)]
pub struct Trace {
    pub opens: Vec<String>,
    pub open_calls: u64,
    pub read_at: u64,
    pub read_bytes: u64,
    pub write_at: u64,
    pub write_bytes: u64,
    pub sync: u64,
    pub truncate: u64,
    pub size: u64,
    pub remove: u64,
    pub stat: u64,
    pub random: u64,
    pub monotonic: u64,
    pub wall: u64,
    pub short_reads: u64,
    pub zero_filled_bytes: u64,
}

thread_local! {
    static TRACE: RefCell<Trace> = RefCell::new(Trace::default());
}

pub fn trace_reset() {
    TRACE.with(|trace| *trace.borrow_mut() = Trace::default());
}

pub fn trace_snapshot() -> Trace {
    TRACE.with(|trace| trace.borrow().clone())
}

fn bump(update: impl FnOnce(&mut Trace)) {
    TRACE.with(|trace| update(&mut trace.borrow_mut()));
}

// ---------- error mapping ----------

fn completion_error(error: df::StorageError, scope: &'static str) -> CompletionError {
    use std::io::ErrorKind;
    let kind = match error {
        df::StorageError::NotFound => ErrorKind::NotFound,
        df::StorageError::AlreadyExists => ErrorKind::AlreadyExists,
        df::StorageError::InvalidName | df::StorageError::InvalidArgument => {
            ErrorKind::InvalidInput
        }
        df::StorageError::PermissionDenied => ErrorKind::PermissionDenied,
        df::StorageError::QuotaExceeded => ErrorKind::StorageFull,
        df::StorageError::Busy => ErrorKind::WouldBlock,
        df::StorageError::Timeout => ErrorKind::TimedOut,
        df::StorageError::Unsupported => ErrorKind::Unsupported,
        df::StorageError::Corrupt => ErrorKind::InvalidData,
        df::StorageError::Io => ErrorKind::Other,
    };
    CompletionError::IOError(kind, scope)
}

fn map_err(error: df::StorageError) -> LimboError {
    completion_error(error, "durable-files").into()
}

// ---------- entropy ----------

/// Fills `dest` from the broker's entropy import, one bounded call at a time.
/// Returns the number of bytes actually written, which is `dest.len()` unless
/// the invocation's entropy budget ran out.
pub fn fill_entropy(dest: &mut [u8]) -> usize {
    let mut filled = 0;
    while filled < dest.len() {
        let want = (dest.len() - filled).min(MAX_ENTROPY_PER_CALL);
        bump(|trace| trace.random += 1);
        let Ok(bytes) = storage(|df| df.random_bytes(want as u32)) else {
            return filled;
        };
        let taken = bytes.len().min(want);
        if taken == 0 {
            return filled;
        }
        dest[filled..filled + taken].copy_from_slice(&bytes[..taken]);
        filled += taken;
    }
    filled
}

// ---------- clock seam consumed by the patched turso_core ----------

#[unsafe(no_mangle)]
pub extern "Rust" fn __dekopon_monotonic_time_ns() -> u64 {
    bump(|trace| trace.monotonic += 1);
    storage(|df| df.monotonic_time_ns()).unwrap_or(0)
}

#[unsafe(no_mangle)]
pub extern "Rust" fn __dekopon_wall_time_ms() -> u64 {
    bump(|trace| trace.wall += 1);
    storage(|df| df.wall_time_ms()).unwrap_or(0)
}

// ---------- IO ----------

pub(crate) struct DekoponIo {
    base_ns: Cell<u64>,
}

// SAFETY: a provider invocation is a single-threaded component instance, and
// wit-bindgen resource handles are instance-local indices that never escape it.
unsafe impl Send for DekoponIo {}
unsafe impl Sync for DekoponIo {}

impl Default for DekoponIo {
    fn default() -> Self {
        Self::new()
    }
}

impl DekoponIo {
    pub fn new() -> Self {
        bump(|trace| trace.monotonic += 1);
        Self {
            base_ns: Cell::new(storage(|df| df.monotonic_time_ns()).unwrap_or(0)),
        }
    }
}

impl Clock for DekoponIo {
    fn current_time_monotonic(&self) -> MonotonicInstant {
        bump(|trace| trace.monotonic += 1);
        let now = storage(|df| df.monotonic_time_ns()).unwrap_or(0);
        MonotonicInstant::from_nanos(u128::from(now.saturating_sub(self.base_ns.get())))
    }

    fn current_time_wall_clock(&self) -> WallClockInstant {
        bump(|trace| trace.wall += 1);
        let ms = storage(|df| df.wall_time_ms()).unwrap_or(0);
        WallClockInstant {
            secs: (ms / 1000) as i64,
            micros: ((ms % 1000) * 1000) as u32,
        }
    }
}

impl IO for DekoponIo {
    fn open_file(&self, path: &str, flags: OpenFlags, _direct: bool) -> Result<Arc<dyn File>> {
        // The shared-memory WAL backend is compiled out on this target, so a
        // request for its sidecar means the engine took a path this adapter
        // does not implement. Fail loudly rather than silently creating a file
        // nothing will maintain.
        if path.ends_with("-shm") || path.ends_with("-tshm") {
            return Err(LimboError::InvalidArgument(format!(
                "shared-memory WAL is not available on this target: {path}"
            )));
        }
        bump(|trace| {
            trace.open_calls += 1;
            trace.opens.push(path.to_owned());
        });
        let read_only = flags.contains(OpenFlags::ReadOnly);
        let options = df::OpenOptions::new()
            .read(true)
            .write(!read_only)
            .create(!read_only && flags.contains(OpenFlags::Create));
        let file = storage(|df| df.open(path, options)).map_err(map_err)?;
        Ok(Arc::new(DekoponFile { file }))
    }

    fn remove_file(&self, path: &str) -> Result<()> {
        bump(|trace| trace.remove += 1);
        storage(|df| df.remove(path, df::Durability::DataAndMetadata)).map_err(map_err)
    }

    /// Keeps the `{db}-tshm` shared-memory path out of the engine entirely.
    /// This is already the trait default; it is stated so an upstream bump
    /// cannot flip it silently.
    fn supports_shared_wal_coordination(&self) -> bool {
        false
    }

    /// Every `durable-files` call completes inline before it returns, so there
    /// is never outstanding I/O to pump.
    fn step(&self) -> Result<()> {
        Ok(())
    }

    fn generate_random_number(&self) -> i64 {
        let mut bytes = [0_u8; 8];
        fill_entropy(&mut bytes);
        i64::from_le_bytes(bytes)
    }

    fn fill_bytes(&self, dest: &mut [u8]) {
        fill_entropy(dest);
    }

    fn yield_now(&self) {}

    /// `std::thread::sleep` panics "can't sleep" on wasm32-unknown-unknown and
    /// is reachable from the WAL read-lock backoff.
    fn sleep(&self, _duration: std::time::Duration) {}

    fn file_id(&self, path: &str) -> Result<turso_core::io::FileId> {
        bump(|trace| trace.stat += 1);
        match storage(|df| df.stat(path)) {
            Ok(Some(stat)) => Ok(turso_core::io::FileId {
                dev: 0,
                ino: stat.identity,
            }),
            _ => Ok(turso_core::io::FileId::from_path_hash(path)),
        }
    }
}

// ---------- File ----------

pub(crate) struct DekoponFile {
    file: df::File,
}

// SAFETY: as for `DekoponIo`.
unsafe impl Send for DekoponFile {}
unsafe impl Sync for DekoponFile {}

impl File for DekoponFile {
    // No host call: turso_core never calls this on wasm32, and the broker's namespace lease already
    // serializes invocations on one database.
    fn lock_file(&self, _exclusive: bool) -> Result<()> {
        Ok(())
    }

    fn unlock_file(&self) -> Result<()> {
        Ok(())
    }

    fn pread(&self, pos: u64, completion: Completion) -> Result<Completion> {
        let want = completion.as_read().buf().len();
        if want == 0 {
            completion.complete(0);
            return Ok(completion);
        }
        bump(|trace| trace.read_at += 1);
        match self.file.read_at(pos, want as u32) {
            Ok(bytes) => {
                let read = bytes.len().min(want);
                bump(|trace| {
                    trace.read_bytes += read as u64;
                    if read < want {
                        trace.short_reads += 1;
                        trace.zero_filled_bytes += (want - read) as u64;
                    }
                });
                let buffer = completion.as_read().buf();
                let slice = buffer.as_mut_slice();
                slice[..read].copy_from_slice(&bytes[..read]);
                // `durable-files` returns available bytes only. The contract
                // delegates the zero-fill to the adapter, and turso treats an
                // unfilled tail as a hard short-read error.
                slice[read..want].fill(0);
                completion.complete(read as i32);
            }
            Err(error) => completion.error(completion_error(error, "durable-files read-at")),
        }
        Ok(completion)
    }

    fn pwrite(&self, pos: u64, buffer: Arc<Buffer>, completion: Completion) -> Result<Completion> {
        let len = buffer.len();
        bump(|trace| {
            trace.write_at += 1;
            trace.write_bytes += len as u64;
        });
        // Return a synchronous refusal directly. Reporting it only through the
        // completion can leave a multi-page checkpoint waiting indefinitely.
        self.file
            .write_at(pos, buffer.as_slice())
            .map_err(|error| completion_error(error, "durable-files write-at"))?;
        completion.complete(len as i32);
        Ok(completion)
    }

    fn sync(&self, completion: Completion, sync_type: FileSyncType) -> Result<Completion> {
        bump(|trace| trace.sync += 1);
        let mode = match sync_type {
            FileSyncType::Fsync => df::Durability::DataAndMetadata,
            FileSyncType::FullFsync => df::Durability::Full,
        };
        match self.file.sync(mode) {
            Ok(()) => completion.complete(0),
            Err(error) => completion.error(completion_error(error, "durable-files sync")),
        }
        Ok(completion)
    }

    fn truncate(&self, len: u64, completion: Completion) -> Result<Completion> {
        bump(|trace| trace.truncate += 1);
        match self.file.truncate(len) {
            Ok(()) => completion.complete(0),
            Err(error) => completion.error(completion_error(error, "durable-files truncate")),
        }
        Ok(completion)
    }

    fn size(&self) -> Result<u64> {
        bump(|trace| trace.size += 1);
        self.file.size().map_err(map_err)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_failed_checkpoint_reports_saved_changes_only_without_a_rollback() {
        let failed = || Err(("step", "disk full".to_owned()));
        let (stage, detail) = close_result(false, failed()).unwrap_err();
        assert_eq!(stage, "checkpoint");
        assert_eq!(
            detail,
            "every statement ran and its changes are saved, but closing the database failed (disk full); sending them again would do them twice"
        );
        let (stage, detail) = close_result(true, failed()).unwrap_err();
        assert_eq!(stage, "open-transaction");
        assert_eq!(detail, "BEGIN without COMMIT; rolled back");
    }

    #[test]
    fn missing_storage_skips_the_operation() {
        let mut called = false;
        let result = storage(|_| {
            called = true;
            Ok(())
        });
        assert!(matches!(result, Err(df::StorageError::Io)));
        assert!(!called);
    }

    #[test]
    fn missing_storage_leaves_entropy_untouched() {
        let mut bytes = [0xa5; 8];
        assert_eq!(fill_entropy(&mut bytes), 0);
        assert_eq!(bytes, [0xa5; 8]);
    }

    #[test]
    fn missing_storage_preserves_clock_and_file_id_fallbacks() {
        assert_eq!(__dekopon_monotonic_time_ns(), 0);
        assert_eq!(__dekopon_wall_time_ms(), 0);
        let expected = turso_core::io::FileId::from_path_hash(DATABASE);
        assert!(
            DekoponIo::new()
                .file_id(DATABASE)
                .is_ok_and(|id| id == expected)
        );
    }
}
