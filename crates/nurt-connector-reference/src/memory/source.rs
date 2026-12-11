//! A source that reads rows given inline in its configuration.

#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::sync::Arc;

use nurt_connector::prelude::*;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Configuration of [`MemorySource`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MemorySourceConfig {
    /// Each stream's rows, by stream name: the streams in no namespace.
    pub streams: BTreeMap<String, Vec<serde_json::Value>>,
    /// The rows of the streams in a namespace, by namespace, then by stream name: `shop`
    /// holding `items` is the stream `shop.items`.
    #[serde(default)]
    pub namespaces: BTreeMap<String, BTreeMap<String, Vec<serde_json::Value>>>,
    /// Rows per push; a checkpoint follows each push but a stream's last.
    #[serde(default = "default_page_size")]
    pub page_size: usize,
}

fn default_page_size() -> usize {
    100
}

/// Reads the rows in its configuration as JSON, one checkpointed page at a time; a read that
/// does not follow sends no checkpoint after the last page, so it ends its partition done.
#[derive(Debug)]
pub struct MemorySource {
    streams: BTreeMap<StreamName, Arc<Vec<serde_json::Value>>>,
    page_size: usize,
}

#[source(id = "sh.nurt.memory")]
impl SourceConnector for MemorySource {
    type Config = MemorySourceConfig;

    async fn connect(config: MemorySourceConfig, _context: &ConnectContext) -> Result<Self> {
        if config.page_size == 0 {
            return Err(ConnectorError::config("page_size must be at least 1"));
        }
        let mut streams = BTreeMap::new();
        for (name, rows) in config.streams {
            let named = StreamName::new(&name).map_err(|refused| {
                ConnectorError::stream_name_invalid(format!("stream {}", in_quotes(&name)), refused)
            })?;
            streams.insert(named, Arc::new(rows));
        }
        for (namespace, named) in config.namespaces {
            for (name, rows) in named {
                let named = StreamName::with_namespace(&namespace, &name).map_err(|refused| {
                    let subject = format!(
                        "stream {} of namespace {}",
                        in_quotes(&name),
                        in_quotes(&namespace)
                    );
                    ConnectorError::stream_name_invalid(subject, refused)
                })?;
                streams.insert(named, Arc::new(rows));
            }
        }
        Ok(Self {
            streams,
            page_size: config.page_size,
        })
    }

    async fn check(&self) -> Result<()> {
        Ok(())
    }

    fn streams(&self) -> Streams<Self> {
        self.streams.keys().fold(Streams::new(), |streams, name| {
            streams.with(Rows { name: name.clone() })
        })
    }
}

struct Rows {
    name: StreamName,
}

/// The index of the next row to read.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
struct Offset {
    next: usize,
}

impl ReadStream<MemorySource> for Rows {
    type Cursor = Offset;

    fn spec(&self) -> StreamSpec {
        StreamSpec::new(self.name.clone())
    }

    async fn read(
        &self,
        source: &MemorySource,
        _partition: &Partition,
        cursor: Offset,
        out: &mut Emitter<Offset>,
    ) -> Result<()> {
        let rows = source
            .streams
            .get(&self.name)
            .map(Arc::clone)
            .unwrap_or_default();
        let mut next = cursor.next.min(rows.len());
        while next < rows.len() {
            let end = next.saturating_add(source.page_size).min(rows.len());
            out.rows(&rows[next..end]).await?;
            next = end;
            // A read that does not follow ends the stream's partition done at its last page.
            if next < rows.len() || out.follows() {
                out.checkpoint(&Offset { next }).await?;
            }
        }
        Ok(())
    }
}
