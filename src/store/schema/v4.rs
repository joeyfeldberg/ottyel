//! Index recorded relationships in both directions. A span can carry several
//! tool call IDs. Replacing or expiring the span also removes its memberships.
use anyhow::Result;
use rusqlite::Connection;

use super::{
    v1::{TableDefinition, ascending, column, index},
    v3,
};
use crate::{
    domain::{AttributeMap, extract_llm_attributes, run},
    store::Store,
};

macro_rules! run_keys_sql {
    () => {
        "CREATE TABLE run_keys (
            trace_id TEXT NOT NULL,
            span_id TEXT NOT NULL,
            relation TEXT NOT NULL,
            PRIMARY KEY (trace_id, span_id, relation),
            FOREIGN KEY (trace_id, span_id) REFERENCES spans (trace_id, span_id) ON DELETE CASCADE
        )"
    };
}

pub(super) const DDL: &str = concat!(
    run_keys_sql!(),
    ";
CREATE INDEX idx_run_relation ON run_keys(relation, trace_id);"
);

pub(super) fn validate_strict(conn: &Connection) -> Result<()> {
    const TABLE: TableDefinition = TableDefinition {
        name: "run_keys",
        columns: &[
            column("trace_id", "TEXT", true, 1),
            column("span_id", "TEXT", true, 2),
            column("relation", "TEXT", true, 3),
        ],
        autoincrement: false,
        create_sql: run_keys_sql!(),
    };
    const INDEX: super::v1::IndexDefinition = index(
        "idx_run_relation",
        "run_keys",
        &[ascending("relation"), ascending("trace_id")],
    );
    v3::validate_with(conn, &[TABLE], &[INDEX])
}

pub(super) fn backfill(conn: &Connection) -> Result<()> {
    let mut source = conn.prepare(
        "SELECT trace_id, span_id, attributes_json, service_name, status_code, duration_ms, llm_json
         FROM spans"
    )?;
    let mut events = conn.prepare(
        "SELECT attributes_json FROM span_events
         WHERE trace_id=?1 AND span_id=?2 AND name=?3 ORDER BY timestamp_unix_nano,id",
    )?;
    let mut rows = source.query([])?;
    while let Some(row) = rows.next()? {
        let trace: String = row.get(0)?;
        let span: String = row.get(1)?;
        let mut attrs: AttributeMap = serde_json::from_str(&row.get::<_, String>(2)?)?;
        let mut details = events.query([&trace, &span, run::DETAIL_EVENT])?;
        while let Some(event) = details.next()? {
            run::add_details(
                &mut attrs,
                serde_json::from_str(&event.get::<_, String>(0)?)?,
            );
        }
        Store::insert_run_keys(conn, &trace, &span, &attrs)?;
        // Preserve legacy projections when the original AI attributes are absent.
        if run::classify(&attrs).is_none()
            && !attrs.contains_key("input.value")
            && !attrs.contains_key("output.value")
        {
            continue;
        }
        let llm =
            extract_llm_attributes(&attrs, Some(&row.get::<_, String>(4)?), Some(row.get(5)?));
        if llm.is_some() || row.get::<_, Option<String>>(6)?.is_some() {
            conn.execute(
                "UPDATE spans SET llm_json=?3 WHERE trace_id=?1 AND span_id=?2",
                rusqlite::params![
                    trace,
                    span,
                    llm.as_ref().map(serde_json::to_string).transpose()?
                ],
            )?;
        }
        Store::replace_llm_row(conn, &trace, &span, &row.get::<_, String>(3)?, llm.as_ref())?;
    }
    Ok(())
}
