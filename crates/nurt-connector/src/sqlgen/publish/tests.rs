use rusqlite::types::Value;

use super::super::tests::{
    apply, create, database, pipeline, query, run_all, segments, table, value,
};
use super::super::{
    BulkStage, Column, STAGING_COLUMNS, SqlDialect, SqlPlanner, Sqlite, Staged, Statement,
};
use crate::codes::{COLUMN_MISSING, SCHEMA_CONFLICT};
use crate::commit::ChildTable;
use crate::destination::{ChangeColumns, Deletion, HistoryColumns, MergeKey, RootKey};
use crate::error::{ConnectorErrorKind, Result};
use crate::id::{Epoch, GenerationId, SegmentId};
use crate::types::LogicalType;

fn columns(names: &[&str]) -> Vec<Column> {
    names
        .iter()
        .map(|name| Column {
            name: (*name).to_owned(),
            declared: "INTEGER".to_owned(),
        })
        .collect()
}

/// How `orders` is written, by each way a table publishes: appended, merged plainly, by a change
/// stream with hard or soft deletes, as a history, plain or of a change stream, and as a child.
fn ways() -> Vec<(&'static str, Option<MergeKey>)> {
    let plain = MergeKey {
        columns: vec!["id".into()],
        seq: "seq".into(),
        root: None,
        changes: None,
        history: None,
    };
    let changes = |deletion, unchanged: Option<&str>| {
        Some(ChangeColumns {
            op: "op".into(),
            unchanged: unchanged.map(Into::into),
            deletion,
        })
    };
    let soft = || Deletion::Soft {
        at: "deleted_at".into(),
    };
    let history = || {
        Some(HistoryColumns {
            valid_from: "valid_from".into(),
            valid_to: "valid_to".into(),
            is_current: "is_current".into(),
            row_hash: "row_hash".into(),
        })
    };
    let root = Some(RootKey {
        table: "roots".into(),
        id: "id".into(),
        seq: "seq".into(),
    });
    let keyed = |changes, history, root| {
        Some(MergeKey {
            root,
            changes,
            history,
            ..plain.clone()
        })
    };
    vec![
        ("append", None),
        ("plain merge", Some(plain.clone())),
        (
            "hard changes",
            keyed(changes(Deletion::Hard, Some("unchanged")), None, None),
        ),
        (
            "soft changes",
            keyed(changes(soft(), Some("unchanged")), None, None),
        ),
        ("history", keyed(None, history(), None)),
        (
            "changes' history",
            keyed(changes(soft(), None), history(), None),
        ),
        (
            "hard changes' history",
            keyed(changes(Deletion::Hard, None), history(), None),
        ),
        ("child", keyed(None, None, root)),
    ]
}

/// Every column `orders` has: those any way of writing it names, and its data.
const HELD: [&str; 9] = [
    "id",
    "seq",
    "deleted_at",
    "valid_from",
    "valid_to",
    "is_current",
    "row_hash",
    "nickname",
    "price",
];

/// The columns `orders`' rows are written with where its columns are `held` and `merge` merges
/// them: `held`, and a change stream's op and unchanged flags.
fn written<'a>(held: &[&'a str], merge: Option<&'a MergeKey>) -> Vec<&'a str> {
    let changes = merge.and_then(|key| key.changes.as_ref());
    let directing = changes
        .into_iter()
        .flat_map(|changes| std::iter::once(&*changes.op).chain(changes.unchanged.as_deref()));
    held.iter().copied().chain(directing).collect()
}

/// The plan publishing the rows of `orders`, or of its `generation`, written by `merge` with the
/// columns `written`, into a target whose columns are `target`, each of which its staging holds.
fn published(
    merge: Option<&MergeKey>,
    generation: Option<GenerationId>,
    target: &[Column],
    written: &[&str],
) -> Result<Vec<Statement>> {
    let planner = SqlPlanner::try_new(Sqlite).unwrap();
    let owned = planner.own(&pipeline("mine"), "orders");
    let orders = Staged {
        name: "orders".to_owned(),
        generation,
        merge: merge.cloned(),
        rows: 1,
    };
    let plan = planner.publish(
        &owned,
        &orders,
        [target, target],
        written,
        Epoch(1),
        &segments(&[1]),
    );
    plan.map(|publish| publish.statements)
}

/// Checks that `outcome` is a refusal as `column_missing` naming `nickname` and `price`.
fn refused(outcome: Result<Vec<Statement>>, context: &str) {
    let error = outcome.unwrap_err();
    assert_eq!(
        (error.kind(), error.code()),
        (ConnectorErrorKind::Data, Some(COLUMN_MISSING)),
        "{context}: {error}"
    );
    assert!(!error.is_retryable(), "{context}");
    for missing in ["nickname", "price"] {
        assert!(error.to_string().contains(missing), "{context}: {error}");
    }
}

#[test]
fn a_publish_into_a_table_lacking_columns_its_rows_were_written_with_is_refused() {
    let lacking: Vec<&str> = HELD[..7].to_vec();
    for (way, merge) in ways() {
        let written = written(&HELD, merge.as_ref());
        // Every column the table holds, and a change stream's flags beside them.
        let whole = published(merge.as_ref(), None, &columns(&HELD), &written);
        whole.unwrap_or_else(|error| panic!("{way}: {error}"));
        refused(
            published(merge.as_ref(), None, &columns(&lacking), &written),
            way,
        );
        // A column of the staging the rows were not written with holds none of their values.
        let fewer = written
            .iter()
            .filter(|name| !["nickname", "price"].contains(name));
        let fewer: Vec<&str> = fewer.copied().collect();
        let held = published(merge.as_ref(), None, &columns(&lacking), &fewer);
        held.unwrap_or_else(|error| panic!("{way}: {error}"));
    }
}

#[test]
fn a_generation_lacking_columns_its_rows_were_written_with_is_refused() {
    let generation = Some(GenerationId(3));
    let target = columns(&["id"]);
    refused(
        published(None, generation, &target, &["id", "nickname", "price"]),
        "generation",
    );
    // The staging it shares with its table may hold other columns, which its rows hold no value
    // in.
    published(None, generation, &target, &["id"]).unwrap();
}

#[test]
fn a_publish_of_staged_rows_told_none_of_their_columns_is_refused() {
    for (way, merge) in ways() {
        let error = published(merge.as_ref(), None, &columns(&HELD), &[]).unwrap_err();
        assert_eq!(error.kind(), ConnectorErrorKind::Internal, "{way}: {error}");
    }
}

#[test]
fn a_child_table_that_follows_its_root_publishes_told_no_columns() {
    let planner = SqlPlanner::try_new(Sqlite).unwrap();
    let (_, child) = ways().pop().expect("the last way is a child's");
    let child = child.expect("a child table merges");
    let root = child.root.clone().expect("a child table has a root");
    let roots = Staged {
        name: root.table.to_string(),
        generation: None,
        merge: Some(MergeKey {
            root: None,
            ..child.clone()
        }),
        rows: 1,
    };
    let listed = ChildTable {
        table: "orders".into(),
        merge: child,
    };
    let publishing = planner.publishing(vec![roots], &[listed]).unwrap();
    let follows = publishing.iter().find(|staged| staged.name == "orders");
    let follows = follows.expect("the child table follows its root");
    let owned = planner.own(&pipeline("mine"), "orders");
    let held = columns(&HELD);
    let plan = planner.publish(
        &owned,
        follows,
        [&held, &held],
        &[],
        Epoch(1),
        &segments(&[1]),
    );
    plan.unwrap();
}

#[test]
fn written_columns_are_compared_with_the_table_s_as_the_database_compares_names() {
    let target = columns(&["id", "Nickname"]);
    published(None, None, &target, &["ID", "nickname"]).unwrap();
}

const FIELDS: [(&str, LogicalType, bool); 2] = [
    ("id", LogicalType::Int64, false),
    ("name", LogicalType::Utf8, true),
];

/// The rows of `table`'s staging table, whole, in a fixed order.
fn staging_rows(
    connection: &rusqlite::Connection,
    planner: &SqlPlanner<Sqlite>,
    table: &str,
) -> Vec<Vec<Value>> {
    let staging = planner.dialect().quote(&planner.staging_table(table));
    let sql = format!("SELECT * FROM {staging} ORDER BY id");
    query(
        connection,
        &Statement {
            sql,
            params: Vec::new(),
        },
    )
}

/// The rows of `table`, in a fixed order.
fn rows_in(
    connection: &rusqlite::Connection,
    planner: &SqlPlanner<Sqlite>,
    table: &str,
) -> Vec<Vec<Value>> {
    let sql = format!(
        "SELECT id, name FROM {} ORDER BY id",
        planner.dialect().quote(table)
    );
    query(
        connection,
        &Statement {
            sql,
            params: Vec::new(),
        },
    )
}

/// One `INSERT` of every row of `rows` into the table `bulk` names, as a database's bulk copy
/// writes them.
fn copied_in(
    planner: &SqlPlanner<Sqlite>,
    bulk: &BulkStage,
    rows: &[[Value; 2]],
) -> (String, Vec<Value>) {
    let dialect = planner.dialect();
    let names: Vec<String> = bulk
        .columns
        .iter()
        .map(|name| dialect.quote(name))
        .collect();
    let mut params = Vec::new();
    let mut tuples = Vec::new();
    for row in rows {
        params.extend(bulk.leading.iter().map(value));
        params.extend(row.iter().cloned());
        let first = params.len() - bulk.columns.len();
        let marks: Vec<String> = (1..=bulk.columns.len())
            .map(|offset| dialect.placeholder(first + offset))
            .collect();
        tuples.push(format!("({})", marks.join(", ")));
    }
    let sql = format!(
        "INSERT INTO {} ({}) VALUES {}",
        dialect.quote(&bulk.table),
        names.join(", "),
        tuples.join(", ")
    );
    (sql, params)
}

/// Publishes the three rows staged for `table` as `mine` at `epoch` in `segment`.
fn published_as(
    connection: &rusqlite::Connection,
    planner: &SqlPlanner<Sqlite>,
    table: &str,
    [epoch, segment]: [u64; 2],
) {
    let staged = Staged {
        name: table.to_owned(),
        generation: None,
        merge: None,
        rows: 3,
    };
    let held = [("id", "INTEGER"), ("name", "TEXT")].map(|(name, declared)| Column {
        name: name.to_owned(),
        declared: declared.to_owned(),
    });
    let plan = planner
        .publish_as(
            &staged,
            &held,
            &pipeline("mine"),
            Epoch(epoch),
            &segments(&[segment]),
        )
        .unwrap();
    run_all(connection, &plan);
}

#[test]
fn a_bulk_stage_names_what_a_row_stage_writes() {
    let (connection, planner) = database();
    let mine = pipeline("mine");
    let (rowwise, bulkwise) = (table("rowwise"), table("bulkwise"));
    for table in [&rowwise, &bulkwise] {
        apply(&connection, &planner, &create(table, &FIELDS)).unwrap();
    }
    let (epoch, segment, columns) = (Epoch(4), SegmentId(7), ["id", "name"]);
    let rows = [
        [Value::Integer(1), Value::Text("a".into())],
        [Value::Integer(2), Value::Null],
        [Value::Integer(3), Value::Text("c".into())],
    ];

    let statement = planner.stage_as(&rowwise, &mine, epoch, segment, &columns);
    let bulk = planner
        .stage_bulk(
            &planner.own(&mine, "bulkwise"),
            &bulkwise,
            epoch,
            segment,
            &columns,
        )
        .unwrap();
    assert_eq!(bulk.table, planner.staging_table("bulkwise"));
    assert_eq!(
        bulk.columns,
        [STAGING_COLUMNS.as_slice(), columns.as_slice()].concat()
    );
    assert_eq!(bulk.leading.as_slice(), &statement.params[..4]);

    for row in &rows {
        let params = statement
            .params
            .iter()
            .map(value)
            .chain(row.iter().cloned());
        connection
            .execute(&statement.sql, rusqlite::params_from_iter(params))
            .unwrap();
    }
    let (sql, params) = copied_in(&planner, &bulk, &rows);
    connection
        .execute(&sql, rusqlite::params_from_iter(params))
        .unwrap();

    let [by_row, by_copy] =
        ["rowwise", "bulkwise"].map(|name| staging_rows(&connection, &planner, name));
    assert_eq!(by_row.len(), 3);
    assert_eq!(by_row, by_copy);
    for name in ["rowwise", "bulkwise"] {
        published_as(&connection, &planner, name, [epoch.0, segment.0]);
    }
    let published = rows_in(&connection, &planner, "bulkwise");
    assert_eq!(published.len(), 3);
    assert_eq!(published, rows_in(&connection, &planner, "rowwise"));
}

#[test]
fn a_bulk_stage_refuses_a_reserved_column() {
    let (_, planner) = database();
    let owned = planner.own(&pipeline("mine"), "orders");
    for reserved in STAGING_COLUMNS {
        let error = planner
            .stage_bulk(
                &owned,
                &table("orders"),
                Epoch(1),
                SegmentId(1),
                &["id", reserved],
            )
            .unwrap_err();
        assert_eq!(
            (error.kind(), error.code()),
            (ConnectorErrorKind::Config, Some("column_name_reserved")),
            "{reserved}"
        );
    }
}

#[test]
fn a_bulk_stage_refuses_a_table_yet_to_be_created() {
    let (_, planner) = database();
    let claiming = planner.claiming(&pipeline("mine"), "orders");
    let error = planner
        .stage_bulk(&claiming, &table("orders"), Epoch(1), SegmentId(1), &["id"])
        .unwrap_err();
    assert_eq!(error.kind(), ConnectorErrorKind::Internal);
}

/// `HELD` as `orders` declares them: its sequence and hash bytes, its nickname text, whether a
/// version is current a boolean, and the rest integers.
fn declared() -> Vec<Column> {
    HELD.iter()
        .map(|name| Column {
            name: (*name).to_owned(),
            declared: match *name {
                "seq" | "row_hash" => "BLOB",
                "nickname" => "TEXT",
                "is_current" => "BOOLEAN",
                _ => "INTEGER",
            }
            .to_owned(),
        })
        .collect()
}

/// The plan publishing `orders`, declared as [`declared`] says, written by `merge`.
fn publishing_declared(way: &str, merge: Option<&MergeKey>) -> Vec<Statement> {
    let written = written(&HELD, merge);
    published(merge, None, &declared(), &written).unwrap_or_else(|error| panic!("{way}: {error}"))
}

#[test]
fn no_plan_writes_a_literal_of_bytes() {
    // Standard SQL reads `X'01'` as bytes, and PostgreSQL as a string of bits.
    for (way, merge) in ways() {
        for statement in publishing_declared(way, merge.as_ref()) {
            let sql = &statement.sql;
            assert!(!sql.contains("X'") && !sql.contains("x'"), "{way}: {sql}");
        }
    }
}

#[test]
fn every_placeholder_and_null_a_union_selects_is_cast_to_its_column_s_type() {
    // A database typing a union's columns from its branches, as PostgreSQL does, types a value
    // whose type no branch states as text.
    let declared = declared();
    let staging = [
        ("_nurt_pipeline", "TEXT"),
        ("_nurt_epoch", "INTEGER"),
        ("_nurt_segment", "INTEGER"),
        ("_nurt_generation", "INTEGER"),
        ("op", "INTEGER"),
        ("unchanged", "BLOB"),
    ];
    let type_of = |column: &str| {
        let held = declared.iter().find(|held| held.name == column);
        let staged = staging.iter().find(|(name, _)| *name == column);
        held.map(|held| held.declared.as_str())
            .or(staged.map(|(_, declared)| *declared))
    };
    let mut united = 0;
    for (way, merge) in ways() {
        for statement in publishing_declared(way, merge.as_ref()) {
            for (item, column) in union_items(&statement.sql) {
                united += 1;
                let Some(value) = untyped(&item) else {
                    continue;
                };
                let wanted = column.as_deref().and_then(type_of);
                let cast = wanted.map(|wanted| format!("CAST({value} AS {wanted})"));
                assert_eq!(
                    Some(&item),
                    cast.as_ref(),
                    "{way}: {item}, filling {column:?}: {}",
                    statement.sql
                );
            }
        }
    }
    assert!(united > 0, "no plan selects a union");
}

#[test]
fn a_plan_computing_rows_of_a_column_of_a_type_the_dialect_does_not_declare_is_refused() {
    // A change merge's and a history's computed rows hold a null of each column's type, which
    // the planner writes only as the dialect renders it.
    let target: Vec<Column> = declared()
        .into_iter()
        .map(|column| match column.name.as_str() {
            "price" => Column {
                declared: "VARCHAR(7)".to_owned(),
                ..column
            },
            _ => column,
        })
        .collect();
    for (way, merge) in ways() {
        let computes = merge
            .as_ref()
            .is_some_and(|key| key.changes.is_some() || key.history.is_some());
        let written = written(&HELD, merge.as_ref());
        let outcome = published(merge.as_ref(), None, &target, &written);
        if computes {
            let error = outcome.unwrap_err();
            assert_eq!(
                (error.kind(), error.code()),
                (ConnectorErrorKind::Data, Some(SCHEMA_CONFLICT)),
                "{way}: {error}"
            );
        } else {
            outcome.unwrap_or_else(|error| panic!("{way}: {error}"));
        }
    }
}

#[test]
fn no_plan_takes_the_greatest_or_least_of_a_row_s_data() {
    // Not every database has `MAX` and `MIN` of every type: PostgreSQL has none of a boolean, a
    // `json` or a `uuid`, nor of bytes before 16. A history's validity times are ordered.
    let ordered = ["valid_from", "valid_to"];
    let data: Vec<&str> = HELD
        .iter()
        .copied()
        .filter(|name| !ordered.contains(name))
        .collect();
    let quoted = regex::Regex::new(r#""((?:[^"]|"")*)""#).unwrap();
    let mut aggregates = 0;
    for (way, merge) in ways() {
        for statement in publishing_declared(way, merge.as_ref()) {
            for argument in aggregated(&statement.sql) {
                aggregates += 1;
                let read = quoted
                    .captures_iter(argument)
                    .find(|name| data.contains(&&name[1]));
                assert!(read.is_none(), "{way}: {argument}: {}", statement.sql);
            }
        }
    }
    assert!(aggregates > 0, "no plan takes a greatest or least");
}

#[test]
fn no_plan_aggregates_an_expression_holding_a_subquery() {
    // SQL Server refuses one, as error 130.
    for (way, merge) in ways() {
        for statement in publishing_declared(way, merge.as_ref()) {
            for argument in aggregated(&statement.sql) {
                assert!(!argument.contains("SELECT"), "{way}: {argument}");
            }
        }
    }
}

/// The argument of each `MAX` and `MIN` in `sql`.
fn aggregated(sql: &str) -> Vec<&str> {
    let groups = groups(sql);
    let calls = regex::Regex::new(r"\b(MAX|MIN)\(").unwrap();
    calls
        .find_iter(sql)
        .filter(|call| groups[call.start()].is_some())
        .map(|call| {
            let open = call.end() - 1;
            let group = groups[open];
            let close = (open + 1..sql.len())
                .find(|at| sql.as_bytes()[*at] == b')' && groups[*at] == group)
                .unwrap();
            &sql[open + 1..close]
        })
        .collect()
}

/// The placeholder or `NULL` that `item`, a select list's item without its alias, selects, bare or
/// cast; `None` for any other item.
fn untyped(item: &str) -> Option<&str> {
    let value = item
        .strip_prefix("CAST(")
        .and_then(|cast| cast.split_once(" AS "))
        .map_or(item, |(value, _)| value);
    let placeholder = value
        .strip_prefix('?')
        .is_some_and(|index| !index.is_empty() && index.bytes().all(|byte| byte.is_ascii_digit()));
    (placeholder || value == "NULL").then_some(value)
}

/// Each item of the select list of each branch of each union in `sql`, without its alias, beside
/// the column it fills: the insert's, where the union is what the statement inserts, or else the
/// column the union's first branch selects there, where it selects one.
fn union_items(sql: &str) -> Vec<(String, Option<String>)> {
    let groups = groups(sql);
    let words = regex::Regex::new(r"\b(SELECT|UNION|FROM)\b").unwrap();
    let marks: Vec<(usize, &str, usize)> = words
        .find_iter(sql)
        .filter_map(|word| Some((groups[word.start()]?, word.as_str(), word.start())))
        .collect();
    let united: std::collections::BTreeSet<usize> = marks
        .iter()
        .filter(|(_, word, _)| *word == "UNION")
        .map(|(group, ..)| *group)
        .collect();
    let mut items = Vec::new();
    for group in united {
        let marked: Vec<&(usize, &str, usize)> =
            marks.iter().filter(|(of, ..)| *of == group).collect();
        let end = if group == 0 {
            sql.len()
        } else {
            groups.iter().rposition(|of| *of == Some(group)).unwrap()
        };
        let mut branches: Vec<Vec<String>> = Vec::new();
        for (index, (_, word, start)) in marked.iter().enumerate() {
            if *word != "SELECT" {
                continue;
            }
            let ends = marked[index + 1..]
                .iter()
                .find(|(_, word, _)| *word != "SELECT");
            let listed = (start + "SELECT".len())..ends.map_or(end, |(_, _, at)| *at);
            branches.push(split(sql, &groups, group, listed));
        }
        let filled: Vec<Option<String>> = if group == 0 && sql.starts_with("INSERT") {
            let open = sql.find('(').unwrap();
            let inserted = groups[open].unwrap();
            let close = groups.iter().rposition(|of| *of == Some(inserted)).unwrap();
            split(sql, &groups, inserted, open + 1..close)
                .iter()
                .map(|name| named(name))
                .collect()
        } else {
            branches[0].iter().map(|item| named(item)).collect()
        };
        for branch in branches {
            items.extend(branch.into_iter().zip(filled.iter().cloned()));
        }
    }
    items
}

/// The paren group each byte of `sql` is in, numbered as they open, the statement's own `0`;
/// `None` within a quoted name or a string.
fn groups(sql: &str) -> Vec<Option<usize>> {
    let (mut open, mut opened, mut quote) = (vec![0], 0, None);
    sql.bytes()
        .map(|byte| {
            if let Some(quoting) = quote {
                if byte == quoting {
                    quote = None;
                }
                return None;
            }
            match byte {
                b'"' | b'\'' => {
                    quote = Some(byte);
                    None
                }
                b'(' => {
                    opened += 1;
                    open.push(opened);
                    Some(opened)
                }
                b')' => open.pop(),
                _ => open.last().copied(),
            }
        })
        .collect()
}

/// The items `listed`, a range of `sql`, holds, split at the commas of `group`, each without its
/// alias.
fn split(
    sql: &str,
    groups: &[Option<usize>],
    group: usize,
    listed: std::ops::Range<usize>,
) -> Vec<String> {
    let mut items = Vec::new();
    let mut from = listed.start;
    for at in listed.clone() {
        if sql.as_bytes()[at] == b',' && groups[at] == Some(group) {
            items.push(sql[from..at].to_owned());
            from = at + 1;
        }
    }
    items.push(sql[from..listed.end].to_owned());
    items
        .iter()
        .map(|item| {
            let item = item.trim();
            match item.rfind(" AS \"") {
                Some(at) if item.ends_with('"') => item[..at].to_owned(),
                _ => item.to_owned(),
            }
        })
        .collect()
}

/// The column `item` names last, where it names one.
fn named(item: &str) -> Option<String> {
    let quoted = regex::Regex::new(r#""((?:[^"]|"")*)""#).unwrap();
    let last = quoted.captures_iter(item).last()?;
    Some(last[1].replace("\"\"", "\""))
}
