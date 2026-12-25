//! Storage-authorized real broker fixture. One compiled registry per test binary;
//! distinct subject namespaces keep tests isolated while each test's invocations persist.
#![allow(dead_code, reason = "each suite uses its own part of the fixture")]

use dekopon_broker_host::{
    BrokerHostError, BrokerHostLimits, BrokerInvocationFailure, BrokerProviderRegistry,
    CommandRunOutcome, Streams, asset::AssetInputs,
};
use dekopon_capability::{
    ExecutionConstraints, ProposedInvocation, StorageAccess, StorageConstraints, StorageInterface,
    StorageScope, broker::AuthorizationGate,
};
use dekopon_core::{
    Actor, AgentId, CapabilityId, InvocationId, PrincipalId, ProviderId, Subject, TraceId,
};
use dekopon_storage_host::{
    ContinuityPolicy, StorageEvidence, StorageGrantRequest, StorageHost, StorageLimits,
};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::{
        Arc, OnceLock,
        atomic::{AtomicU64, Ordering},
    },
};

pub fn component() -> PathBuf {
    let path = PathBuf::from(
        std::env::var_os("DEKOPON_PROVIDER_COMPONENT")
            .expect("DEKOPON_PROVIDER_COMPONENT must point at the built component"),
    );
    assert!(path.exists(), "{} is missing", path.display());
    path.canonicalize().expect("canonical component")
}

struct Shared {
    _root: tempfile::TempDir,
    root: PathBuf,
    storage: StorageHost,
    registry: Arc<BrokerProviderRegistry>,
}
static SHARED: tokio::sync::OnceCell<Shared> = tokio::sync::OnceCell::const_new();
static SERIAL: OnceLock<Arc<tokio::sync::Mutex<()>>> = OnceLock::new();
static TEST: AtomicU64 = AtomicU64::new(0);
static REGISTRY_LOADS: AtomicU64 = AtomicU64::new(0);
pub fn registry_loads() -> u64 {
    REGISTRY_LOADS.load(Ordering::Relaxed)
}

pub struct Broker {
    shared: &'static Shared,
    subject: Subject,
    invocation: AtomicU64,
    _serial: tokio::sync::OwnedMutexGuard<()>,
    bytes_before: u64,
}

#[derive(Debug)]
pub enum TestError {
    Host(String),
    Invocation {
        failure: Box<BrokerInvocationFailure>,
        /// What the call had already printed when it failed.
        stdout: Vec<u8>,
    },
}
impl std::fmt::Display for TestError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Host(msg) => f.write_str(msg),
            Self::Invocation { failure, .. } => write!(f, "{failure}"),
        }
    }
}
impl TestError {
    pub fn provider_failure(&self) -> Option<(u8, &str)> {
        let Self::Invocation { failure, .. } = self else {
            return None;
        };
        match failure.error.as_ref() {
            BrokerHostError::ProviderFailure { status, stderr, .. } => Some((*status, stderr)),
            _ => None,
        }
    }
    pub fn stdout(&self) -> &[u8] {
        match self {
            Self::Host(_) => &[],
            Self::Invocation { stdout, .. } => stdout,
        }
    }
}
fn host(e: impl std::fmt::Display) -> TestError {
    TestError::Host(e.to_string())
}

pub async fn broker() -> Broker {
    broker_for(component).await
}

/// One component per test binary: the first caller's is the one that is loaded.
pub async fn broker_for(component: fn() -> PathBuf) -> Broker {
    let serial = SERIAL
        .get_or_init(|| Arc::new(tokio::sync::Mutex::new(())))
        .clone()
        .lock_owned()
        .await;
    let shared = SHARED
        .get_or_init(|| async {
            let root = tempfile::tempdir().expect("temporary storage root");
            let storage_root = root
                .path()
                .canonicalize()
                .expect("real path")
                .join("storage");
            let storage =
                StorageHost::open(&storage_root, StorageLimits::default()).expect("storage host");
            let registry = Arc::new(
                BrokerProviderRegistry::load_with_storage(
                    [component()],
                    BrokerHostLimits::default(),
                    Some(storage.clone()),
                )
                .await
                .expect("checked component loads"),
            );
            REGISTRY_LOADS.fetch_add(1, Ordering::Relaxed);
            // A test binary has one async initialization. All test tasks use this cached registry.
            Shared {
                _root: root,
                root: storage_root,
                storage,
                registry,
            }
        })
        .await;
    let id = TEST.fetch_add(1, Ordering::Relaxed);
    Broker {
        shared,
        subject: format!("drn:slack:user:t0123abc:u{id:08x}")
            .parse()
            .expect("test subject"),
        invocation: AtomicU64::new(0),
        _serial: serial,
        bytes_before: data_bytes(&shared.root),
    }
}
fn data_bytes(root: &Path) -> u64 {
    fn visit(path: &Path, total: &mut u64) {
        if let Ok(entries) = std::fs::read_dir(path) {
            for entry in entries.flatten() {
                if let Ok(metadata) = entry.metadata() {
                    if metadata.is_dir() {
                        visit(&entry.path(), total);
                    } else {
                        *total += metadata.len();
                    }
                }
            }
        }
    }
    let mut total = 0;
    visit(&root.join("namespaces"), &mut total);
    total
}
/// Every stored database file by path, to show that a call left each byte as it was. The host's
/// own lock and identity files beside them are left out.
pub type Files = BTreeMap<PathBuf, Vec<u8>>;

fn read_files(path: &Path, files: &mut Files) {
    for entry in std::fs::read_dir(path).expect("storage directory reads") {
        let path = entry.expect("storage entry").path();
        if path.is_dir() {
            read_files(&path, files);
        } else if path.parent().is_some_and(|dir| dir.ends_with("data")) {
            let bytes = std::fs::read(&path).expect("stored file reads");
            files.insert(path, bytes);
        }
    }
}
impl Broker {
    pub fn stored_files(&self) -> Files {
        let mut files = Files::new();
        read_files(&self.shared.root.join("namespaces"), &mut files);
        files
    }
    pub fn storage_bytes_added(&self) -> u64 {
        data_bytes(&self.shared.root).saturating_sub(self.bytes_before)
    }
    pub async fn run_command(
        &self,
        word: &str,
        args: &[String],
        stdin_piped: bool,
    ) -> Result<CommandRunOutcome, TestError> {
        self.shared
            .registry
            .run_command(word, args, stdin_piped)
            .await
            .map_err(host)
    }
    pub async fn invoke(&self, capability: &str, input: Value) -> Result<Value, TestError> {
        self.invoke_with_stdin(capability, input, None).await
    }
    pub async fn invoke_with_stdin(
        &self,
        capability: &str,
        input: Value,
        stdin: Option<&[u8]>,
    ) -> Result<Value, TestError> {
        self.invoke_inner(capability, input, stdin, None, StorageAccess::ReadWrite)
            .await
            .map(|(output, _)| output)
    }
    /// Also returns how many storage calls the host counted for the invocation.
    pub async fn invoke_counting_host_calls(
        &self,
        capability: &str,
        input: Value,
    ) -> Result<(Value, u64), TestError> {
        self.invoke_inner(capability, input, None, None, StorageAccess::ReadWrite)
            .await
            .map(|(output, evidence)| (output, evidence.operations))
    }
    /// Invokes under a read-only storage grant, with the host's own account of the call.
    pub async fn invoke_read_only(
        &self,
        capability: &str,
        input: Value,
    ) -> Result<(Value, StorageEvidence), TestError> {
        self.invoke_inner(capability, input, None, None, StorageAccess::ReadOnly)
            .await
    }
    /// Storage-backed equivalent of the SDK testkit's `close_stdout_after`: use
    /// its bounded reader/early-drop strategy but keep the explicit storage grant.
    pub async fn invoke_close_stdout_after(
        &self,
        capability: &str,
        input: Value,
        bytes: usize,
    ) -> Result<Value, TestError> {
        self.invoke_inner(
            capability,
            input,
            None,
            Some(bytes),
            StorageAccess::ReadWrite,
        )
        .await
        .map(|(output, _)| output)
    }
    async fn invoke_inner(
        &self,
        capability: &str,
        input: Value,
        stdin: Option<&[u8]>,
        close_after: Option<usize>,
        access: StorageAccess,
    ) -> Result<(Value, StorageEvidence), TestError> {
        let capability: CapabilityId = capability.parse().map_err(host)?;
        let invocation: InvocationId = format!(
            "turso-test-{}",
            self.invocation.fetch_add(1, Ordering::Relaxed) + TEST.load(Ordering::Relaxed) * 10000
        )
        .parse()
        .map_err(host)?;
        let (provider, _) = capability.as_str().split_once('.').expect("qualified id");
        // Each shipped capability gets its own fixture conversation, hence its own durable
        // store, without requiring any new host scopes. The test component's share one.
        let conversation = if provider == "turso" {
            capability.as_str()
        } else {
            provider
        }
        .to_owned();
        let provider: ProviderId = provider.parse().map_err(host)?;
        let agent: AgentId = "testkit-agent".parse().map_err(host)?;
        let grant = self
            .shared
            .storage
            .grant(StorageGrantRequest::new(
                invocation.clone(),
                capability.clone(),
                provider.clone(),
                StorageInterface::DurableFiles,
                access,
                StorageScope::PrivateConversation,
                agent.clone(),
                self.subject.clone(),
                "slack",
                "testkit-transport",
                "c0123abc",
                conversation,
                ContinuityPolicy::Relaxed,
                b"testkit-authority".to_vec(),
            ))
            .map_err(host)?;
        let proposed = ProposedInvocation::new(
            invocation,
            capability,
            Actor::Agent { agent },
            TraceId::new(*b"dekopon-testkit!").expect("trace id"),
            input,
        );
        let authorized = AuthorizationGate::new()
            .authorize(
                proposed,
                provider,
                "testkit-decision".into(),
                "testkit-broker".parse::<PrincipalId>().map_err(host)?,
                "7cc998dc813b1bd381621a5597e425437409862c7a8a426eac66c4bb66670e6a".into(),
                ExecutionConstraints {
                    asset: None,
                    timeout_ms: BrokerHostLimits::default().max_timeout.as_millis() as u64,
                    http: None,
                    storage: Some(StorageConstraints {
                        interface: StorageInterface::DurableFiles,
                        access,
                        scope: StorageScope::PrivateConversation,
                        retention: Default::default(),
                        namespace: None,
                    }),
                    secret_use: None,
                },
            )
            .map_err(host)?;
        let (writer, reader) = std::os::unix::net::UnixStream::pair().map_err(host)?;
        let (ready, started) = std::sync::mpsc::sync_channel(0);
        let captured = std::thread::spawn(move || {
            use std::io::Read as _;
            if close_after == Some(0) {
                drop(reader);
                let _ = ready.send(());
                return Ok::<_, std::io::Error>(Vec::new());
            }
            let _ = ready.send(());
            let mut bytes = Vec::new();
            reader
                .take(close_after.unwrap_or(16 * 1024 * 1024 + 1) as u64)
                .read_to_end(&mut bytes)
                .map(|_| bytes)
        });
        started.recv().map_err(host)?;
        let (stdin_end, feeder) = if let Some(bytes) = stdin {
            let (host_end, mut send) = std::os::unix::net::UnixStream::pair().map_err(host)?;
            let bytes = bytes.to_vec();
            let feeder = std::thread::spawn(move || {
                use std::io::Write as _;
                let _ = send.write_all(&bytes);
            });
            (Some(host_end.into()), Some(feeder))
        } else {
            (None, None)
        };
        let assets = AssetInputs {
            streams: Some(Streams {
                stdin: stdin_end,
                stdout: writer.into(),
            }),
            ..Default::default()
        };
        let result = self
            .shared
            .registry
            .invoke_with_storage(authorized, None, Some(grant), Default::default(), assets)
            .await;
        if let Some(feeder) = feeder {
            feeder.join().map_err(|_| host("stdin feeder panicked"))?;
        }
        let bytes = captured
            .join()
            .map_err(|_| host("stdout capture panicked"))?
            .map_err(host)?;
        if bytes.len() > 16 * 1024 * 1024 {
            return Err(host("stdout capture exceeded bound"));
        }
        match result {
            Ok(output) => {
                let evidence = output
                    .storage
                    .ok_or_else(|| host("no storage evidence for a storage call"))?;
                let output = serde_json::from_slice(&bytes).map_err(host)?;
                Ok((output, evidence))
            }
            Err(failure) => Err(TestError::Invocation {
                failure: Box::new(failure),
                stdout: bytes,
            }),
        }
    }
}
