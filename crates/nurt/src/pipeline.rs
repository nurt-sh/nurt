//! Pipelines: reset from their destination alone, or built from a document on a host, then
//! checked, discovered and run.

#[cfg(test)]
mod tests;

use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use nurt_connector::{Catalog, Destination, Role, Source};
use nurt_engine::{
    Engine, EngineConfig, Env, PipelinePlan, ResetAllReport, ResetReport, ResetScope,
    StreamSelector, SystemEnv,
};
use nurt_host::{Placed, Provider as _, ProviderError};
use serde::Serialize;
use tokio::sync::broadcast;

use crate::limits::{EVENT_BUFFER, EVENT_BUFFER_MAX};
use crate::lower::{self, Lowered};
use crate::run::{Observed, Run};
use crate::{Commit, Defaults, Document, Error, Host, Resources, Retry, Side, Stream, Until};

/// A pipeline described in code: a builder of its [`Document`].
///
/// ```
/// use nurt::{Connector, Pipeline, Side, Stream, WriteMode};
///
/// let source = Side::new(Connector::new("sh.nurt.memory"))
///     .config(nurt::json!({ "streams": { "users": [{ "id": 1 }] } }));
/// let destination = Side::new(Connector::new("sh.nurt.memory"))
///     .config(nurt::json!({ "store": "users" }));
/// let builder = Pipeline::builder("users", source, destination)
///     .stream(Stream::new("users").write(WriteMode::merge(["id"])));
/// assert_eq!(builder.document().streams.len(), 1);
/// ```
#[derive(Clone, Debug)]
#[must_use]
pub struct PipelineBuilder {
    document: Document,
}

impl PipelineBuilder {
    /// The pipeline, selecting `stream` too.
    pub fn stream(mut self, stream: Stream) -> Self {
        self.document.streams.push(stream);
        self
    }

    /// The pipeline, every stream taking `defaults` where it says nothing.
    pub fn defaults(mut self, defaults: Defaults) -> Self {
        self.document.defaults = defaults;
        self
    }

    /// The pipeline, committing as `commit` says.
    pub fn commit(mut self, commit: Commit) -> Self {
        self.document.commit = Some(commit);
        self
    }

    /// The pipeline, using `resources`.
    pub fn resources(mut self, resources: Resources) -> Self {
        self.document.resources = resources;
        self
    }

    /// The pipeline, retrying as `retry` says.
    pub fn retry(mut self, retry: Retry) -> Self {
        self.document.retry = Some(retry);
        self
    }

    /// The pipeline, reading as long as `until` says.
    pub fn until(mut self, until: Until) -> Self {
        self.document.until = until;
        self
    }

    /// The pipeline's document as it stands.
    pub fn document(&self) -> &Document {
        &self.document
    }

    /// The source's catalog, the source placed alone as [`build`](Self::build) would place it,
    /// told the limits the document's resources admit: for a document whose streams are not
    /// chosen yet.
    ///
    /// # Errors
    ///
    /// The document's commit, resources or retry error, the source's reference or placement
    /// error, or its failure to discover, as building the pipeline reports them.
    pub async fn discover(&self, host: &Host) -> Result<Catalog, Error> {
        let config = lower::engine_config(&self.document)?;
        let dir = self.document.dir();
        let source = lower::reference(&self.document.source, Role::Source, dir)?;
        #[cfg(feature = "local")]
        host.admits_network(&self.document.source, Role::Source)?;
        let provider = host.provider(&config, dir);
        let placing = provider.source(&source, &self.document.source.config);
        let placed = placed(Role::Source, host.wait(), placing).await?;
        discovered(placed.connector.as_ref(), host.wait()).await
    }

    /// Resets `streams` of the pipeline, each by its name as the pipeline's state shows it or by
    /// its identity, as `scope` says, in one commit, the destination placed alone on `host` as
    /// [`build`](Self::build) would place it.
    ///
    /// The source is neither placed nor asked anything: which streams the pipeline recorded, and
    /// whether each one's source can read it again, are read from the destination's state, as the
    /// last run to commit found them. So a pipeline whose source connector is not installed, or
    /// whose source's server is down, resets all the same. Of the document, a reset reads its
    /// version, its pipeline's name, its commit, resources and retry, and its destination; its
    /// streams' entries take no part, and a stream it no longer selects resets too.
    ///
    /// The reset opens the destination, which fences every run of the pipeline in progress: a
    /// reset is a write.
    ///
    /// ```no_run
    /// # async fn example(host: &nurt::Host) -> Result<(), nurt::Error> {
    /// let builder = nurt::Pipeline::from_path("orders.yaml").await?;
    /// let reset = builder.reset(host, ["public.orders"], nurt::ResetScope::Positions).await?;
    /// println!("reset {:?} at epoch {}", reset.streams, reset.epoch.0);
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// Before the destination opens, fencing nothing: the document's version, name, commit,
    /// resources or retry error; `stream_invalid` for a name no stream can show as; the
    /// destination's reference or placement error, or `deadline_exceeded`, retryable, where it is
    /// not placed within the host's wait; `no_streams` for a reset that names none, and
    /// `drop_unsupported` for tables the destination cannot drop. Once it opened, which has
    /// fenced the pipeline's older sessions: `stream_not_found` for a stream the pipeline
    /// recorded nothing of, `stream_ambiguous` for a name two streams it recorded show as,
    /// `reset_unreplayable` for one whose source cannot read it again, and the destination's
    /// failure.
    pub async fn reset(
        &self,
        host: &Host,
        streams: impl IntoIterator<Item = impl Into<StreamSelector>>,
        scope: ResetScope,
    ) -> Result<ResetReport, Error> {
        let (pipeline, config) = lower::pipeline(&self.document)?;
        let selected: Vec<StreamSelector> = streams.into_iter().map(Into::into).collect();
        for selector in &selected {
            if let StreamSelector::Shown(shown) = selector {
                lower::showable(shown)?;
            }
        }
        let destination = self.placed_destination(host, &config).await?;
        let engine = Engine::new(config, host.environment().await? as Arc<dyn Env>);
        let resetting = engine.reset(&pipeline, &selected, scope, destination);
        resetting.await.map_err(Error::engine)
    }

    /// Resets the whole pipeline whose state no run reads in one commit, the destination placed
    /// alone on `host` as [`reset`](Self::reset) places it: deletes every record of its state,
    /// whatever the record holds, and drops every table the destination names as its own.
    ///
    /// It is how a pipeline whose state no run reads, as state of another format, starts again:
    /// the next run loads every stream from its beginning. The reset opens the destination, which
    /// fences every run of the pipeline in progress.
    ///
    /// # Errors
    ///
    /// The document's or the destination's error, as [`reset`](Self::reset) says; the engine's
    /// refusal, as `drop_unsupported` where the destination drops no tables, or as
    /// `reset_readable` where a run reads the state, whose streams [`reset`](Self::reset)
    /// resets; or the destination's failure.
    pub async fn reset_all(&self, host: &Host) -> Result<ResetAllReport, Error> {
        let (pipeline, config) = lower::pipeline(&self.document)?;
        let destination = self.placed_destination(host, &config).await?;
        let engine = Engine::new(config, host.environment().await? as Arc<dyn Env>);
        let resetting = engine.reset_all(&pipeline, destination);
        resetting.await.map_err(Error::engine)
    }

    /// The destination, placed alone on `host` as [`build`](Self::build) would place it, told the
    /// limits `config` admits.
    async fn placed_destination(
        &self,
        host: &Host,
        config: &EngineConfig,
    ) -> Result<Arc<dyn Destination>, Error> {
        let (side, dir) = (&self.document.destination, self.document.dir());
        let reference = lower::reference(side, Role::Destination, dir)?;
        #[cfg(feature = "local")]
        host.admits_network(side, Role::Destination)?;
        let provider = host.provider(config, dir);
        let placing = provider.destination(&reference, &side.config);
        let placed = placed(Role::Destination, host.wait(), placing).await?;
        Ok(Arc::from(placed.connector))
    }

    /// Builds the pipeline on `host`, checking everything that needs no data.
    ///
    /// First, before a connector is placed: the document's version and names, its connectors'
    /// references, its commit, resources and retry, each stream's modes, keys, columns, hints
    /// and transforms, with mask keys resolved through the host's secrets, SQL parsed and code
    /// transforms found among the host's, each once however many streams it selects; each
    /// stream then has a SQL transform of its own, which plans for its input schemas. Then both
    /// connectors are placed and handshaken, each told and held to the limits the engine admits
    /// within for the document's resources, the streams selected from the source's catalog,
    /// and each checked against the catalog and the destination's capabilities, as a run's
    /// start checks it.
    ///
    /// A relative path in either side's `access` is taken from the directory of the document's
    /// file ([`Document::dir`]), and each local connector starts in that directory, so a
    /// relative path in its configuration names a file there too.
    ///
    /// A connector not placed within the host's wait fails as `deadline_exceeded`, retryable.
    ///
    /// Nothing is read and no session opens. A run of the built pipeline can still refuse its
    /// configuration against what earlier runs committed, as a stream whose key differs from
    /// the key its table was created with.
    ///
    /// # Errors
    ///
    /// The first check that fails, with its code.
    pub async fn build(self, host: &Host) -> Result<Pipeline, Error> {
        let document = self.document;
        let prepared = lower::prepare(&document, host).await?;
        let dir = document.dir();
        let source = lower::reference(&document.source, Role::Source, dir)?;
        let destination = lower::reference(&document.destination, Role::Destination, dir)?;
        let provider = host.provider(prepared.config(), dir);
        let wait = host.wait();
        let placing_source = provider.source(&source, &document.source.config);
        let source = placed(Role::Source, wait, placing_source).await?;
        let placing_destination = provider.destination(&destination, &document.destination.config);
        let destination = placed(Role::Destination, wait, placing_destination).await?;
        let (source, source_placed) = shared(source);
        let (destination, destination_placed) = shared(destination);
        let catalog = discovered(source.as_ref(), prepared.connector_wait()).await?;
        let Lowered { plan, config } = prepared.bind(&catalog)?;
        let env = host.environment().await?;
        Engine::new(config.clone(), Arc::clone(&env) as Arc<dyn Env>)
            .check(&plan, Arc::clone(&source), Arc::clone(&destination))
            .await
            .map_err(Error::engine)?;
        Ok(Pipeline {
            document,
            plan,
            config,
            source,
            destination,
            placed: (source_placed, destination_placed),
            env,
            event_buffer: EVENTS,
        })
    }
}

/// The events each run of a pipeline keeps, unless it says.
const EVENTS: NonZeroUsize = NonZeroUsize::new(EVENT_BUFFER).expect("a run keeps events");

/// The most events a run keeps.
const MOST_EVENTS: NonZeroUsize = NonZeroUsize::new(EVENT_BUFFER_MAX).expect("a run keeps events");

/// A placed connector, shared by every run of the pipeline, and what it says it is.
fn shared<T: ?Sized>(placed: Placed<Box<T>>) -> (Arc<T>, PlacedConnector) {
    let summary = PlacedConnector {
        id: placed.spec.id.to_string(),
        version: placed.spec.version.clone(),
        placement: Placement::of(placed.placement),
    };
    (Arc::from(placed.connector), summary)
}

/// What `placing` places as `role`, within `wait`; given up at the wait, which drops all it had
/// begun.
async fn placed<T>(
    role: Role,
    wait: Duration,
    placing: impl Future<Output = Result<T, ProviderError>>,
) -> Result<T, Error> {
    let Ok(answered) = tokio::time::timeout(wait, placing).await else {
        return Err(Error::expired(role, "placing the connector", wait));
    };
    answered.map_err(|error| Error::placement(role, error))
}

/// The catalog `source` offers, answered within `wait`, the engine's wait for a connector's call.
async fn discovered(source: &dyn Source, wait: Duration) -> Result<Catalog, Error> {
    let context = "discovering the catalog";
    let Ok(answered) = tokio::time::timeout(wait, source.discover()).await else {
        return Err(Error::expired(Role::Source, context, wait));
    };
    answered.map_err(|error| Error::connector(Role::Source, context, error))
}

/// A built pipeline: its connectors placed and handshaken, its plan checked.
///
/// ```no_run
/// # async fn example(host: &nurt::Host, document: nurt::Document) -> Result<(), nurt::Error> {
/// let pipeline = nurt::Pipeline::from_document(document).build(host).await?;
/// let checked = pipeline.check().await?;
/// println!("{} loads {:?}", checked.pipeline, checked.streams);
/// # Ok(())
/// # }
/// ```
pub struct Pipeline {
    document: Document,
    plan: PipelinePlan,
    config: EngineConfig,
    source: Arc<dyn Source>,
    destination: Arc<dyn Destination>,
    placed: (PlacedConnector, PlacedConnector),
    env: Arc<SystemEnv>,
    event_buffer: NonZeroUsize,
}

impl Pipeline {
    /// A pipeline named `name` from `source` to `destination`, selecting no stream yet.
    pub fn builder(name: impl Into<String>, source: Side, destination: Side) -> PipelineBuilder {
        PipelineBuilder {
            document: Document::new(name, source, destination),
        }
    }

    /// The pipeline the document at `path` describes.
    ///
    /// ```no_run
    /// # async fn example(host: &nurt::Host) -> Result<(), nurt::Error> {
    /// let builder = nurt::Pipeline::from_path("orders.yaml").await?;
    /// let pipeline = builder.build(host).await?;
    /// # drop(pipeline);
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// As [`Document::from_path`].
    pub async fn from_path(path: impl AsRef<Path>) -> Result<PipelineBuilder, Error> {
        Document::from_path(path).await.map(Self::from_document)
    }

    /// The pipeline the document `text` describes, its errors starting with `origin`.
    ///
    /// # Errors
    ///
    /// As [`Document::from_text`].
    pub fn from_text(text: &str, origin: &str) -> Result<PipelineBuilder, Error> {
        Document::from_text(text, origin).map(Self::from_document)
    }

    /// The pipeline `document` describes.
    pub fn from_document(document: Document) -> PipelineBuilder {
        PipelineBuilder { document }
    }

    /// The pipeline as its document: what it was built from, every secret still a reference.
    pub fn document(&self) -> &Document {
        &self.document
    }

    /// The source, placed.
    pub fn source(&self) -> &PlacedConnector {
        &self.placed.0
    }

    /// The destination, placed.
    pub fn destination(&self) -> &PlacedConnector {
        &self.placed.1
    }

    /// The pipeline, each of its runs keeping at least its last `events` events for subscribers
    /// that fall behind: [`EVENT_BUFFER`] unless set, and at most [`EVENT_BUFFER_MAX`] asked for.
    #[must_use]
    pub fn with_event_buffer(mut self, events: NonZeroUsize) -> Self {
        self.event_buffer = events.min(MOST_EVENTS);
        self
    }

    /// Starts a run; nothing happens until it is awaited, and dropping it cancels it.
    ///
    /// Runs of one pipeline share its connectors; each opens the destination, which fences the
    /// runs begun before it.
    pub fn start(&self) -> Run {
        let (events, _) = broadcast::channel(self.event_buffer.get());
        let ended = Arc::new(AtomicBool::new(false));
        let env = Observed {
            base: Arc::clone(&self.env),
            events: events.clone(),
            ended: Arc::clone(&ended),
        };
        let engine = Engine::new(self.config.clone(), Arc::new(env));
        let (source, destination) = (Arc::clone(&self.source), Arc::clone(&self.destination));
        Run::new(
            engine.run(self.plan.clone(), source, destination),
            events,
            ended,
            self.document.pipeline.clone(),
        )
    }

    fn engine(&self) -> Engine {
        Engine::new(self.config.clone(), Arc::clone(&self.env) as Arc<dyn Env>)
    }

    /// Checks the pipeline again as building it did; no session opens, so no run is fenced.
    ///
    /// # Errors
    ///
    /// The first check that fails, as building the pipeline reports it.
    pub async fn check(&self) -> Result<Checked, Error> {
        let (source, destination) = (Arc::clone(&self.source), Arc::clone(&self.destination));
        let engine = self.engine();
        let checking = engine.check(&self.plan, source, destination);
        checking.await.map_err(Error::engine)?;
        Ok(Checked {
            pipeline: self.document.pipeline.clone(),
            streams: self
                .plan
                .streams()
                .iter()
                .map(|stream| stream.name().to_string())
                .collect(),
            source: self.placed.0.clone(),
            destination: self.placed.1.clone(),
        })
    }

    /// The source's catalog.
    ///
    /// # Errors
    ///
    /// The source's failure to discover it, or `deadline_exceeded`, retryable, where it does
    /// not answer within the engine's wait for a connector.
    pub async fn discover(&self) -> Result<Catalog, Error> {
        discovered(self.source.as_ref(), self.config.connector_wait()).await
    }
}

impl std::fmt::Debug for Pipeline {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Pipeline")
            .field("pipeline", &self.document.pipeline)
            .field("source", &self.placed.0)
            .field("destination", &self.placed.1)
            .finish_non_exhaustive()
    }
}

/// What checking a pipeline found: its streams, and where its connectors run.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub struct Checked {
    /// The pipeline.
    pub pipeline: String,
    /// The streams it loads, each by its name as the catalog shows it.
    pub streams: Vec<String>,
    /// The source.
    pub source: PlacedConnector,
    /// The destination.
    pub destination: PlacedConnector,
}

/// A connector as it was placed: who it says it is, and where it runs.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub struct PlacedConnector {
    /// Its id, from its handshake.
    pub id: String,
    /// Its version, from its handshake.
    pub version: String,
    /// Where it runs.
    pub placement: Placement,
}

/// Where a connector runs.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum Placement {
    /// In the host's process.
    InProcess,
    /// In a process of its own, spawned from `path`.
    Process {
        /// Its binary, as text: one whose name is not UTF-8 is shown as far as it can be.
        #[serde(serialize_with = "path_as_text")]
        path: PathBuf,
    },
    /// Listening at `endpoint`.
    Remote {
        /// The endpoint's host and port.
        endpoint: String,
    },
}

/// `path` as text, which a path whose name is not UTF-8 may otherwise not serialize as.
fn path_as_text<S: serde::Serializer>(path: &Path, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.collect_str(&path.display())
}

impl Placement {
    fn of(placement: nurt_host::Placement) -> Self {
        match placement {
            nurt_host::Placement::InProcess => Self::InProcess,
            nurt_host::Placement::Process { path } => Self::Process { path },
            // A reference's text may hold a credential: its host and port alone are shown.
            nurt_host::Placement::Remote { endpoint } => Self::Remote {
                endpoint: nurt_host::Endpoint::parse(&endpoint)
                    .map_or_else(|_| String::new(), |at| at.to_string()),
            },
            nurt_host::Placement::Connected => {
                unreachable!("the facade gives its registry no placement that connects")
            }
        }
    }
}
