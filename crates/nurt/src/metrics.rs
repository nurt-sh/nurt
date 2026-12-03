//! A run's metrics through the `metrics` crate: counters and histograms from its events, gauges
//! sampled from its status; labelled by pipeline and stream alone.

#[cfg(test)]
mod tests;

use metrics::{counter, gauge, histogram};
use nurt_engine::{Event, EventKind, Scope, Status};
use tokio::sync::broadcast;

/// Records every event of a run of `pipeline` that `metered` holds, and counts those it fell
/// behind on; the metrics lag no engine task.
pub(crate) fn drained(pipeline: &str, metered: &mut broadcast::Receiver<Event>) {
    loop {
        match metered.try_recv() {
            Ok(event) => recorded(pipeline, &event),
            Err(broadcast::error::TryRecvError::Lagged(dropped)) => unmetered(pipeline, dropped),
            Err(_) => break,
        }
    }
}

/// Records what `event` of a run of `pipeline` tells.
pub(crate) fn recorded(pipeline: &str, event: &Event) {
    let pipeline = pipeline.to_owned();
    match &event.kind {
        EventKind::Committed {
            took,
            phases,
            streams,
            ..
        } => {
            counter!("nurt_commits_total", "pipeline" => pipeline.clone()).increment(1);
            histogram!("nurt_commit_seconds", "pipeline" => pipeline.clone())
                .record(took.as_secs_f64());
            histogram!("nurt_commit_flush_seconds", "pipeline" => pipeline.clone())
                .record(phases.flush.as_secs_f64());
            histogram!("nurt_commit_publish_seconds", "pipeline" => pipeline.clone())
                .record(phases.commit.as_secs_f64());
            histogram!("nurt_commit_ack_seconds", "pipeline" => pipeline.clone())
                .record(phases.ack.as_secs_f64());
            for (stream, report) in streams {
                let labels = [("pipeline", pipeline.clone()), ("stream", stream.clone())];
                counter!("nurt_rows_committed_total", &labels).increment(report.rows);
                counter!("nurt_bytes_committed_total", &labels).increment(report.bytes);
                counter!("nurt_rows_discarded_total", &labels).increment(report.discarded_rows);
                counter!("nurt_values_discarded_total", &labels).increment(report.discarded_values);
            }
        }
        EventKind::Credited { rows, .. } => {
            counter!("nurt_rows_credited_total", "pipeline" => pipeline).increment(*rows);
        }
        EventKind::Retrying {
            scope: Scope::Attempt,
            ..
        } => counter!("nurt_attempt_retries_total", "pipeline" => pipeline).increment(1),
        EventKind::Retrying {
            scope: Scope::Commit,
            ..
        } => counter!("nurt_commit_retries_total", "pipeline" => pipeline).increment(1),
        EventKind::SchemaChanged { .. } => {
            counter!("nurt_schema_changes_total", "pipeline" => pipeline).increment(1);
        }
        EventKind::AttemptStarted
        | EventKind::RetentionReset { .. }
        | EventKind::Forgotten { .. }
        | EventKind::RunEnded { .. } => {}
    }
}

/// Counts the events of a run of `pipeline` its metrics fell `dropped` behind on.
fn unmetered(pipeline: &str, dropped: u64) {
    counter!("nurt_events_unmetered_total", "pipeline" => pipeline.to_owned()).increment(dropped);
}

/// Sets the gauges of a run of `pipeline` from its `status`.
pub(crate) fn sampled(pipeline: &str, status: &Status) {
    let held = status.memory;
    for (name, bytes) in [
        ("nurt_memory_held_bytes_intake", held.intake),
        ("nurt_memory_held_bytes_work", held.work),
        ("nurt_memory_held_bytes_cursors", held.cursors),
        ("nurt_memory_held_bytes_tables", held.tables),
        ("nurt_memory_held_bytes_reads", held.reads),
        ("nurt_memory_held_bytes_control", held.control),
    ] {
        gauge!(name, "pipeline" => pipeline.to_owned()).set(approx(bytes));
    }
    let queued = status.writers.iter().map(|writer| writer.queued).sum();
    gauge!("nurt_writer_queued_writes", "pipeline" => pipeline.to_owned()).set(approx(queued));
    gauge!("nurt_partitions_reading", "pipeline" => pipeline.to_owned())
        .set(approx(status.partitions.reading));
    gauge!("nurt_partitions_waiting", "pipeline" => pipeline.to_owned())
        .set(approx(status.partitions.waiting));
    for (stream, freshness) in &status.streams {
        let labels = [
            ("pipeline", pipeline.to_owned()),
            ("stream", stream.clone()),
        ];
        gauge!("nurt_stream_behind_records", &labels).set(approx(freshness.behind.unwrap_or(0)));
    }
}

#[expect(
    clippy::cast_precision_loss,
    reason = "a gauge is a measure, which 53 bits of mantissa hold closely enough"
)]
fn approx(value: u64) -> f64 {
    value as f64
}
