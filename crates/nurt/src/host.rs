//! The host: what its operator allows the pipelines built on it.

mod file;
#[cfg(test)]
pub(crate) mod tests;
#[cfg(feature = "remote")]
mod tls;

use std::collections::BTreeMap;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use nurt_connector::{
    ConnectorSpec, DestinationConnector, DestinationFactory, Role, Secret, SourceConnector,
    SourceFactory, destination_factory, source_factory,
};
use nurt_engine::{EngineConfig, SystemEnv, Transform};
use nurt_host::{
    Config, Provider as _, Redactions, Registry, SecretError, SecretResolver, Secrets,
};
#[cfg(any(feature = "local", feature = "remote"))]
use nurt_host::{Kills, Options};
use tokio::sync::OnceCell;

pub use file::{HostFile, RemoteFiles};
#[cfg(feature = "remote")]
pub use tls::Tls;

use crate::document::{KEY_WRITTEN_OUT, refers_to_secret};
use crate::limits::BUILD_WAIT;
use crate::{Connector, Error, Side, codes};

/// What a host's operator allows the pipelines built on it: where local connectors are found and
/// how they run, which paths a pipeline may let a connector reach, which secrets a configuration
/// may refer to, how remote connectors are reached, and the code compiled in.
///
/// Nothing a pipeline's document says widens it. `Host::new()` runs local connectors in the
/// sandbox, finds them nowhere, lets a pipeline grant nothing and resolves no secret.
///
/// ```
/// # #[cfg(feature = "local")] {
/// let host = nurt::Host::new()
///     .connectors("/opt/nurt/bin")
///     .allow_write("/data")
///     .allow_env(["DB_PASSWORD"]);
/// # drop(host);
/// # }
/// ```
#[must_use]
pub struct Host {
    #[cfg(feature = "local")]
    local: LocalPolicy,
    secrets: Secrets,
    #[cfg(feature = "remote")]
    remote: Option<Tls>,
    sources: Vec<Arc<dyn SourceFactory>>,
    destinations: Vec<Arc<dyn DestinationFactory>>,
    transforms: BTreeMap<String, Arc<dyn Transform>>,
    env: Arc<OnceCell<Arc<SystemEnv>>>,
    build_wait: Duration,
    /// What kills the connectors the host spawns, and cuts its connections to remote ones.
    #[cfg(any(feature = "local", feature = "remote"))]
    kills: Option<Kills>,
    /// What is told the process id of each connector the host spawns.
    #[cfg(feature = "local")]
    on_spawn: Option<Arc<dyn Fn(u32) + Send + Sync>>,
}

/// A mask key's resolved reference, which is the secret alone.
#[derive(serde::Deserialize)]
struct Keyed {
    key: Secret<String>,
}

/// How local connectors are found and run.
#[cfg(feature = "local")]
#[derive(Clone, Debug, Default)]
struct LocalPolicy {
    trusted: bool,
    network: bool,
    connectors: Vec<PathBuf>,
    allow_write: Vec<PathBuf>,
    allow_read: Vec<PathBuf>,
    always_readable: Vec<PathBuf>,
    /// Directories the host keeps its own files in.
    guarded_dirs: Vec<PathBuf>,
    /// Files the host keeps that decide how it runs: its host file, its TLS files.
    guarded_files: Vec<PathBuf>,
}

impl Default for Host {
    fn default() -> Self {
        Self {
            #[cfg(feature = "local")]
            local: LocalPolicy::default(),
            secrets: Secrets::new(),
            #[cfg(feature = "remote")]
            remote: None,
            sources: Vec::new(),
            destinations: Vec::new(),
            transforms: BTreeMap::new(),
            env: Arc::new(OnceCell::new()),
            build_wait: BUILD_WAIT,
            #[cfg(any(feature = "local", feature = "remote"))]
            kills: None,
            #[cfg(feature = "local")]
            on_spawn: None,
        }
    }
}

impl Host {
    /// A host that allows nothing yet, and runs local connectors in the sandbox.
    pub fn new() -> Self {
        Self::default()
    }

    /// Runs local connectors with this process's own access, in no sandbox: for binaries the
    /// operator trusts as the host itself.
    #[cfg(feature = "local")]
    pub fn trust_binaries(mut self) -> Self {
        self.local.trusted = true;
        self
    }

    /// Lets a pipeline let its sandboxed connectors share this host's network, its loopback
    /// services included, which a document's `access: { network: true }` asks for and nothing
    /// but this allows.
    #[cfg(feature = "local")]
    pub fn allow_network(mut self) -> Self {
        self.local.network = true;
        self
    }

    /// Finds local connectors, as `nurt-connector-<the id's last segment>`, in `dir`, an
    /// absolute path no other user may write; nowhere else is searched.
    #[cfg(feature = "local")]
    pub fn connectors(mut self, dir: impl Into<PathBuf>) -> Self {
        self.local.connectors.push(dir.into());
        self
    }

    /// Lets a pipeline let its connectors read and write beneath `root`, an absolute path.
    #[cfg(feature = "local")]
    pub fn allow_write(mut self, root: impl Into<PathBuf>) -> Self {
        self.local.allow_write.push(root.into());
        self
    }

    /// Lets a pipeline let its connectors read beneath `root`, an absolute path.
    #[cfg(feature = "local")]
    pub fn allow_read(mut self, root: impl Into<PathBuf>) -> Self {
        self.local.allow_read.push(root.into());
        self
    }

    /// Lets every sandboxed connector read `path`, an absolute path.
    #[cfg(feature = "local")]
    pub fn always_readable(mut self, path: impl Into<PathBuf>) -> Self {
        self.local.always_readable.push(path.into());
        self
    }

    /// Names `dir`, an absolute path, as a directory the host keeps its own files in, as its
    /// state: no root a pipeline may let its connectors write beneath may hold it or lie within
    /// it.
    #[cfg(feature = "local")]
    pub fn guarded_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.local.guarded_dirs.push(dir.into());
        self
    }

    /// Names `file` as one the host keeps that decides how it runs: no root a pipeline may let
    /// its connectors write beneath may hold it, or the directory it is named in.
    #[cfg(feature = "local")]
    pub(crate) fn guarded_file(mut self, file: &Path) -> Self {
        // A relative path is the working directory's now, not wherever a placement is made.
        let absolute = std::path::absolute(file).unwrap_or_else(|_| file.to_owned());
        self.local.guarded_files.push(absolute);
        self
    }

    /// Runs this host's pipelines on `other`'s compute pool, the first run of either starting
    /// it: hosts that differ only in the code registered on them share one rather than each
    /// start their own.
    pub fn compute_of(mut self, other: &Host) -> Self {
        self.env = Arc::clone(&other.env);
        self
    }

    /// Spawns each local connector, and reaches each remote one, so that `kills` kills it: a
    /// kill ends a spawned connector's process group with `SIGKILL`, with no grace, and cuts every
    /// connection to a remote one.
    ///
    /// A kill reaches the connectors of the hosts given `kills` alone, where `StopsSpawned` stops
    /// every connector the process spawned; a connector in process it does not reach.
    #[cfg(any(feature = "local", feature = "remote"))]
    pub fn kills(mut self, kills: &Kills) -> Self {
        self.kills = Some(kills.clone());
        self
    }

    /// Tells `told` the process id of each connector this host spawns, as it is spawned, one
    /// spawned again after it was lost too: the id of the process group it leads.
    #[cfg(feature = "local")]
    pub fn on_spawn(mut self, told: impl Fn(u32) + Send + Sync + 'static) -> Self {
        self.on_spawn = Some(Arc::new(told));
        self
    }

    /// Gives each thing building a pipeline asks of something else, a connector's placement or
    /// a mask key's secret, `wait` to answer, in place of [`BUILD_WAIT`].
    pub fn build_wait(mut self, wait: Duration) -> Self {
        self.build_wait = wait;
        self
    }

    /// Lets a configuration's `${env:NAME}` reach each of `names`.
    pub fn allow_env(mut self, names: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.secrets = self.secrets.allow_env(names);
        self
    }

    /// Lets a configuration's `${file:/path}` reach private files beneath each of
    /// `directories`, each an absolute path.
    pub fn allow_secret_files(
        mut self,
        directories: impl IntoIterator<Item = impl Into<PathBuf>>,
    ) -> Self {
        self.secrets = self.secrets.allow_secret_files(directories);
        self
    }

    /// Resolves a configuration's `${secret:name}` with `store`.
    pub fn secret_store(mut self, store: impl SecretResolver + 'static) -> Self {
        self.secrets = self.secrets.secret_store(store);
        self
    }

    /// Reaches connectors whose reference names an endpoint over mutual TLS, as `tls` says: no
    /// root a pipeline may let its connectors write beneath may hold its files.
    #[cfg(feature = "remote")]
    pub fn remote(mut self, tls: Tls) -> Self {
        #[cfg(feature = "local")]
        for file in tls.files() {
            self = self.guarded_file(file);
        }
        self.remote = Some(tls);
        self
    }

    /// Runs source `C` in process, compiled in and trusted as the host's own code.
    ///
    /// ```
    /// use nurt_connector_reference::{MemoryDestination, MemorySource};
    ///
    /// let host = nurt::Host::new()
    ///     .source::<MemorySource>()
    ///     .destination::<MemoryDestination>();
    /// # drop(host);
    /// ```
    pub fn source<C: SourceConnector>(self) -> Self {
        self.source_factory(Arc::from(source_factory::<C>()))
    }

    /// Runs the source `factory` connects in process, trusted as the host's own code, under the
    /// id its spec gives.
    pub fn source_factory(mut self, factory: Arc<dyn SourceFactory>) -> Self {
        self.sources.push(factory);
        self
    }

    /// Runs destination `C` in process, compiled in and trusted as the host's own code.
    pub fn destination<C: DestinationConnector>(self) -> Self {
        self.destination_factory(Arc::from(destination_factory::<C>()))
    }

    /// Runs the destination `factory` connects in process, trusted as the host's own code, under
    /// the id its spec gives.
    pub fn destination_factory(mut self, factory: Arc<dyn DestinationFactory>) -> Self {
        self.destinations.push(factory);
        self
    }

    /// Lets a document's `transform: [{ code: name }]` run `transform`, the host's own code.
    ///
    /// ```
    /// use nurt::{Host, Op};
    ///
    /// let host = Host::new().transform("contact", Op::rename([("email", "contact")]));
    /// # drop(host);
    /// ```
    pub fn transform(mut self, name: impl Into<String>, transform: impl Transform) -> Self {
        self.transforms.insert(name.into(), Arc::new(transform));
        self
    }

    /// What `connector` says it is, as `role`, from its handshake, before any configuration
    /// reaches it; placed as a pipeline of the engine's default resources would place it.
    ///
    /// # Errors
    ///
    /// The placement's error, as building a pipeline reports it.
    pub async fn spec(&self, connector: &Connector, role: Role) -> Result<ConnectorSpec, Error> {
        let reference = crate::lower::reference(&Side::new(connector.clone()), role, None)?;
        self.provider(&EngineConfig::default(), None)
            .spec(&reference, role)
            .await
            .map_err(|error| Error::placement(role, error))
    }

    /// Whether this host can spawn local connectors here as it is set to: one that trusts its
    /// binaries always can, and one that sandboxes them only where its sandbox can be made here,
    /// which this tries as a placement tries it, running the sandbox's launcher, so it blocks
    /// while that runs.
    ///
    /// # Errors
    ///
    /// Where the sandbox cannot be made, a configuration error coded as a placement's:
    /// `sandbox_unsupported` on a platform with no sandbox, `sandbox_missing` where bubblewrap is
    /// not at `/usr/bin/bwrap`, `sandbox_launcher_shared` where another user may change it,
    /// `sandbox_unavailable` where it makes none, as where unprivileged user namespaces are off,
    /// and `sandbox_failed` where the system refuses a step of running it.
    #[cfg(feature = "local")]
    pub fn usable(&self) -> Result<(), Error> {
        use nurt_host::Bubblewrap;
        if self.local.trusted {
            return Ok(());
        }
        Bubblewrap::new().usable().map_err(Error::sandbox)
    }

    /// How long building a pipeline waits for each thing it asks of something else.
    pub(crate) fn wait(&self) -> Duration {
        self.build_wait
    }

    /// The registry a pipeline of an engine configured as `config` is placed by: the compiled-in
    /// connectors, then remote and local placement as this host allows them, each connector they
    /// place told and held to the limits `config` admits within, and each local one started in
    /// `dir`, the directory of the pipeline's document, where it has one.
    pub(crate) fn provider(
        &self,
        #[cfg_attr(
            not(any(feature = "local", feature = "remote")),
            expect(unused_variables, reason = "only a placed connector is told limits")
        )]
        config: &EngineConfig,
        #[cfg_attr(
            not(feature = "local"),
            expect(
                unused_variables,
                reason = "only a local connector starts in a directory"
            )
        )]
        dir: Option<&Path>,
    ) -> Registry {
        let mut registry = Registry::trusted().secrets(self.secrets.clone());
        for factory in &self.sources {
            registry = registry.trusted_source_factory(Arc::clone(factory));
        }
        for factory in &self.destinations {
            registry = registry.trusted_destination_factory(Arc::clone(factory));
        }
        #[cfg(feature = "remote")]
        if let Some(tls) = &self.remote {
            let mut remote = tls.remote().options(admitting(config));
            if let Some(kills) = &self.kills {
                remote = remote.kills(kills);
            }
            registry = registry.remote(remote.secrets(self.secrets.clone()));
        }
        #[cfg(feature = "local")]
        {
            let local = self.local(config);
            registry = registry.local(match dir {
                Some(dir) => local.working_dir(dir),
                None => local,
            });
        }
        registry
    }

    /// The mask key the secret reference `text` refers to, resolved as a configuration's
    /// references are.
    ///
    /// A key written out is refused, never resolved or shown: a document holding it would hold
    /// the secret. A store that does not answer within the host's wait fails retryably.
    pub(crate) async fn key(&self, text: &str) -> Result<Secret<String>, Error> {
        if !refers_to_secret(text) {
            return Err(Error::config(codes::MASK_KEY_LITERAL, KEY_WRITTEN_OUT));
        }
        let held = Config::from(&serde_json::json!({ "key": text }));
        // Nothing shows a mask key, so no text needs the key scrubbed from it.
        let redactions = Redactions::new();
        let resolving = held.resolved(&self.secrets, &redactions);
        let Ok(resolved) = tokio::time::timeout(self.build_wait, resolving).await else {
            return Err(Error::secret_expired(self.build_wait));
        };
        let resolved = resolved.map_err(Error::secret)?;
        let Keyed { key } =
            serde_json::from_str(&resolved).map_err(|_| Error::secret(SecretError::NotJson))?;
        Ok(key)
    }

    /// Refuses `side`, the pipeline's `role`, asking to share this host's network where its
    /// connector would run in the sandbox and the host has not allowed that: nothing a document
    /// says widens what its host allows.
    ///
    /// The refusal names what allows it on the command line and in a host file, the word
    /// `Host`'s builder takes.
    #[cfg(feature = "local")]
    pub(crate) fn admits_network(&self, side: &Side, role: Role) -> Result<(), Error> {
        if !side.access.network || self.local.network || !self.confines(&side.connector, role) {
            return Ok(());
        }
        Err(Error::refused(
            role,
            "asks in its `access` for the host's network, which this host does not allow: allow \
             it with `--allow-network` (`allow_network` in the host file)",
        ))
    }

    /// Whether this host runs `connector`, as `role`, in its sandbox, placed as its registry
    /// places it: in process where it is compiled in, remotely where its reference names an
    /// endpoint, else as a local binary, in the sandbox unless the host trusts its binaries.
    ///
    /// A connector compiled in, or a trusted binary, runs with the host's own rights, and a
    /// remote one on a machine of its own, so each holds every grant its access makes already:
    /// only a sandboxed connector is held to what the host allows.
    #[cfg(feature = "local")]
    fn confines(&self, connector: &Connector, role: Role) -> bool {
        let remote = matches!(
            connector,
            Connector::Reference(reference) if reference.endpoint.is_some()
        );
        !self.compiled_in(connector, role) && !remote && !self.local.trusted
    }

    /// Whether `connector`, as `role`, is one compiled into this host.
    #[cfg(feature = "local")]
    fn compiled_in(&self, connector: &Connector, role: Role) -> bool {
        let named = |spec: &ConnectorSpec| spec.id.as_str() == connector.id();
        match role {
            Role::Source => self.sources.iter().any(|factory| named(factory.spec())),
            Role::Destination => self
                .destinations
                .iter()
                .any(|factory| named(factory.spec())),
        }
    }

    /// The code transform registered as `name`.
    pub(crate) fn code(&self, name: &str) -> Option<Arc<dyn Transform>> {
        self.transforms.get(name).map(Arc::clone)
    }

    /// The names of the code transforms the host registered.
    pub(crate) fn codes(&self) -> impl Iterator<Item = &str> {
        self.transforms.keys().map(String::as_str)
    }

    /// The environment every pipeline of this host runs on: one compute pool of a thread a core
    /// the process may run on, started on first use by one pipeline however many build at once,
    /// and tried again by the next where it failed to start.
    pub(crate) async fn environment(&self) -> Result<Arc<SystemEnv>, Error> {
        let starting = || async {
            let started = SystemEnv::try_from_host().map_err(|error| {
                let message = "starting the compute pool";
                Error::internal(codes::ENVIRONMENT_UNAVAILABLE, message, error)
            })?;
            Ok(Arc::new(started))
        };
        self.env.get_or_try_init(starting).await.map(Arc::clone)
    }

    /// Local placement as this host allows it, for an engine configured as `config`: sandboxed,
    /// unless the host trusts its binaries.
    #[cfg(feature = "local")]
    fn local(&self, config: &EngineConfig) -> nurt_host::Local {
        use nurt_host::{Bubblewrap, Local};
        let policy = &self.local;
        let mut local = if policy.trusted {
            Local::trusting_binaries()
        } else {
            Local::sandboxed(Bubblewrap::new())
        };
        for dir in &policy.connectors {
            local = local.connectors(dir);
        }
        for root in &policy.allow_write {
            local = local.allow_write(root);
        }
        for root in &policy.allow_read {
            local = local.allow_read(root);
        }
        for path in &policy.always_readable {
            local = local.always_readable(path);
        }
        for dir in &policy.guarded_dirs {
            local = local.guarded_dir(dir);
        }
        for file in &policy.guarded_files {
            local = local.guarded_file(file);
        }
        if let Some(kills) = &self.kills {
            local = local.kills(kills);
        }
        if let Some(told) = &self.on_spawn {
            let told = Arc::clone(told);
            local = local.on_spawn(move |id| told(id));
        }
        local
            .options(admitting(config))
            .secrets(self.secrets.clone())
    }
}

/// How each connection to a connector placed for an engine configured as `config` runs: telling
/// the connector at its handshake, and holding it to, the limits `config` admits within, so what
/// it sends fits the engine's budget.
#[cfg(any(feature = "local", feature = "remote"))]
fn admitting(config: &EngineConfig) -> Options {
    Options {
        limits: config.limits(),
        ..Options::default()
    }
}

impl fmt::Debug for Host {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let named = |spec: &ConnectorSpec| spec.id.to_string();
        let sources: Vec<String> = self
            .sources
            .iter()
            .map(|factory| named(factory.spec()))
            .collect();
        let destinations: Vec<String> = self
            .destinations
            .iter()
            .map(|factory| named(factory.spec()))
            .collect();
        let transforms: Vec<&String> = self.transforms.keys().collect();
        let mut debug = formatter.debug_struct("Host");
        #[cfg(feature = "local")]
        debug.field("local", &self.local);
        #[cfg(feature = "remote")]
        debug.field("remote", &self.remote);
        #[cfg(any(feature = "local", feature = "remote"))]
        debug.field("kills", &self.kills);
        #[cfg(feature = "local")]
        debug.field("on_spawn", &self.on_spawn.is_some());
        debug
            .field("secrets", &self.secrets)
            .field("sources", &sources)
            .field("destinations", &destinations)
            .field("transforms", &transforms)
            .field("build_wait", &self.build_wait)
            .finish_non_exhaustive()
    }
}
