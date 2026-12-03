//! A document's words for modes, policies and types as the engine's.

use nurt_connector::{DecimalType, LogicalType, TimeUnit};
use nurt_engine::SchemaSettings;

use crate::{
    Column, DeleteMode, Error, Hint, Nested, OnTruncate, OnUnsupported, ReadMode, RetentionLoss,
    SchemaPolicy, SchemaRules, Until, codes,
};

/// How a stream is read, as the source reads it.
pub(super) fn read(mode: ReadMode) -> nurt_connector::ReadMode {
    match mode {
        ReadMode::Full => nurt_connector::ReadMode::Full,
        ReadMode::Incremental => nurt_connector::ReadMode::Incremental,
        ReadMode::Cdc => nurt_connector::ReadMode::Cdc,
    }
}

/// What a change stream's deletes do, as the engine does it.
pub(super) fn deletes(mode: DeleteMode) -> nurt_engine::DeleteMode {
    match mode {
        DeleteMode::Hard => nurt_engine::DeleteMode::Hard,
        DeleteMode::Soft => nurt_engine::DeleteMode::Soft,
        DeleteMode::Ignore => nurt_engine::DeleteMode::Ignore,
    }
}

/// What a change stream's truncates do, as the engine does it.
pub(super) fn truncates(mode: OnTruncate) -> nurt_engine::OnTruncate {
    match mode {
        OnTruncate::Apply => nurt_engine::OnTruncate::Apply,
        OnTruncate::Ignore => nurt_engine::OnTruncate::Ignore,
    }
}

/// What a stream does when its source dropped where a read would resume, as the engine does it.
pub(super) fn retention(loss: RetentionLoss) -> nurt_engine::RetentionLoss {
    match loss {
        RetentionLoss::Fail => nurt_engine::RetentionLoss::Fail,
        RetentionLoss::Reset => nurt_engine::RetentionLoss::Reset,
    }
}

/// How long a run reads, as the engine reads it.
pub(super) fn until(until: Until) -> nurt_engine::Until {
    match until {
        Until::Exhausted => nurt_engine::Until::Exhausted,
        Until::Forever => nurt_engine::Until::Forever,
        Until::For(duration) => nurt_engine::Until::For(duration),
    }
}

/// The engine's schema settings of `rules` and `nested`.
pub(super) fn schema(rules: Option<&SchemaRules>, nested: Option<Nested>) -> SchemaSettings {
    let mut settings = SchemaSettings::new();
    if let Some(policy) = rules.and_then(|rules| rules.policy) {
        settings = settings.policy(self::policy(policy));
    }
    if let Some(unsupported) = rules.and_then(|rules| rules.on_unsupported) {
        settings = settings.on_unsupported(self::unsupported(unsupported));
    }
    if let Some(nested) = nested {
        settings = settings.nested(self::nested(nested));
    }
    settings
}

/// The engine's settings of `column`, where it sets any but its type.
pub(super) fn column(column: Column) -> Option<SchemaSettings> {
    let rules = SchemaRules {
        policy: column.policy,
        on_unsupported: column.on_unsupported,
    };
    let set = rules.policy.is_some() || rules.on_unsupported.is_some() || column.nested.is_some();
    set.then(|| schema(Some(&rules), column.nested))
}

fn policy(policy: SchemaPolicy) -> nurt_engine::SchemaPolicy {
    match policy {
        SchemaPolicy::Evolve => nurt_engine::SchemaPolicy::Evolve,
        SchemaPolicy::Freeze => nurt_engine::SchemaPolicy::Freeze,
        SchemaPolicy::DiscardRow => nurt_engine::SchemaPolicy::DiscardRow,
        SchemaPolicy::DiscardValue => nurt_engine::SchemaPolicy::DiscardValue,
    }
}

fn unsupported(unsupported: OnUnsupported) -> nurt_engine::OnUnsupported {
    match unsupported {
        OnUnsupported::VariantColumn => nurt_engine::OnUnsupported::VariantColumn,
        OnUnsupported::Refuse => nurt_engine::OnUnsupported::Refuse,
    }
}

fn nested(nested: Nested) -> nurt_engine::Nested {
    match nested {
        Nested::Native => nurt_engine::Nested::Native,
        Nested::Json => nurt_engine::Nested::Json,
        Nested::Normalize { max_depth } => nurt_engine::Nested::Normalize { max_depth },
    }
}

/// The logical type `hint` names.
pub(super) fn logical(hint: Hint) -> Result<LogicalType, Error> {
    Ok(match hint {
        Hint::Bool => LogicalType::Bool,
        Hint::Int8 => LogicalType::Int8,
        Hint::Int16 => LogicalType::Int16,
        Hint::Int32 => LogicalType::Int32,
        Hint::Int64 => LogicalType::Int64,
        Hint::Float32 => LogicalType::Float32,
        Hint::Float64 => LogicalType::Float64,
        Hint::Utf8 => LogicalType::Utf8,
        Hint::Binary => LogicalType::Binary,
        Hint::Date => LogicalType::Date,
        Hint::Uuid => LogicalType::Uuid,
        Hint::Json => LogicalType::Json,
        Hint::Timestamp => LogicalType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        Hint::Decimal { precision, scale } => {
            let decimal = DecimalType::new(precision, scale).map_err(|error| {
                let message = format!("a decimal hint's precision and scale are not one: {error}");
                Error::config_caused(codes::DOCUMENT_INVALID, message, error)
            })?;
            LogicalType::Decimal(decimal)
        }
    })
}
