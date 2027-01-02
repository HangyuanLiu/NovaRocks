// SPDX-License-Identifier: Apache-2.0

//! SQL admission, scan validation and the seven protocol fields, with no
//! data objects installed. The peer records every HMS and S3 request.
use super::{
    connector::require_three_backends,
    hive_scan_fixture::{
        Fixture, Reply, details, filtered_names, names, part,
        statistics::{DAYS, JOIN, declaration, replies, start, statistics},
        table,
    },
    show_metadata_type_signatures::query,
};
use crate::{
    actors::trino_protocol::TrinoClient,
    scenario::{
        Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioLaunchConfig,
    },
};
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::{fs, path::Path, sync::Mutex};

#[derive(Default)]
pub(super) struct StatsVisibility(Mutex<Option<Fixture>>);

fn no_row_counts() -> Vec<Reply> {
    let ids = ["ds=7", "ds=__HIVE_DEFAULT_PARTITION__"];
    vec![
        table(&[("amount", "bigint")], &[("ds", "int")], false),
        names(&ids),
        filtered_names(&[""], &ids),
        details(
            &ids,
            &[
                part("7", "s3://warehouse/seven", true),
                part("__HIVE_DEFAULT_PARTITION__", "s3://warehouse/nil", true),
            ],
        ),
        statistics(&ids, false),
    ]
}

fn show(
    f: &Fixture,
    actor: &TrinoClient,
    target: &str,
    script: Vec<Reply>,
    evidence: &mut Vec<Value>,
) -> Result<Vec<Value>> {
    f.install(script);
    let sql = format!("SHOW STATS FOR {target}");
    let (columns, rows) =
        query(actor, &sql).with_context(|| format!("{sql}, calls {:?}", f.observed()))?;
    let expected = [
        ("column_name", "varchar"),
        ("data_size", "double"),
        ("distinct_values_count", "double"),
        ("nulls_fraction", "double"),
        ("row_count", "double"),
        ("low_value", "varchar"),
        ("high_value", "varchar"),
    ];
    let calls = f.observed();
    evidence.push(json!({"sql":sql,"rows":rows,"calls":calls}));
    ensure!(
        columns.len() == expected.len()
            && columns
                .iter()
                .zip(expected)
                .all(|(c, (n, t))| c["name"] == n && c["type"] == t),
        "{sql}: {columns:?}"
    );
    ensure!(
        !calls.iter().any(|c| c == "unexpected call") && f.storage.request_log().is_empty(),
        "{sql}: {calls:?}"
    );
    ensure!(
        rows.len() >= 2
            && rows
                .iter()
                .all(|r| r.as_array().is_some_and(|a| a.len() == 7)),
        "{sql}: {rows:?}"
    );
    let (last, fields) = rows.split_last().unwrap();
    ensure!(
        fields.iter().all(|r| r[0].is_string() && r[4].is_null())
            && [0, 1, 2, 3, 5, 6]
                .iter()
                .all(|&i: &usize| last[i].is_null()),
        "{sql}: {rows:?}"
    );
    Ok(rows)
}

const TABLE: &str = "stats.sales.items";
const SELECT: &str = "(SELECT * FROM stats.sales.items)";

fn check(f: &Fixture, actor: &TrinoClient, evidence: &mut Vec<Value>) -> Result<()> {
    let session = |value: &str| actor.with_session(&[("x-trino-session", value)]);
    let sample = session("stats.partition_statistics_sample_size=2");
    let direct = show(f, &sample, TABLE, replies(false), evidence)?;
    ensure!(
        direct.len() == 3
            && direct[0][0] == "amount"
            && direct[1] == json!(["ds", null, 3.0, 0.0, null, "2026-01-02", "2026-01-04"])
            && direct[2][4] == 4.5,
        "fractional count: {direct:?}"
    );
    ensure!(direct == show(f, &sample, SELECT, replies(false), evidence)?);
    ensure!(
        f.observed()
            .iter()
            .filter(|c| c.starts_with("statistics "))
            .count()
            == 1,
        "{:?}",
        f.observed()
    );

    let repeated = show(
        f,
        actor,
        "(SELECT ds AS k, amount AS k, ds AS k FROM stats.sales.items WHERE ds=DATE '2026-01-02')",
        replies(false),
        evidence,
    )?;
    ensure!(
        repeated.len() == 4
            && repeated[0] == repeated[2]
            && repeated[0] == json!(["k", null, 1.0, 0.0, null, "2026-01-02", "2026-01-02"])
            && repeated[1] == json!(["k", null, 10.0, 0.0, null, "1", "20"])
            && repeated[3][4] == 10.0,
        "duplicate names: {repeated:?}"
    );
    let unknown = show(f, actor, TABLE, no_row_counts(), evidence)?;
    ensure!(
        unknown[1] == json!(["ds", null, 1.0, 0.5, null, "7", "7"]) && unknown[2][4].is_null(),
        "unknown rows: {unknown:?}"
    );

    let required = session(
        "stats.query_partition_filter_required=true,stats.partition_statistics_sample_size=2",
    );
    let both = show(f, &required, &format!("({JOIN})"), replies(false), evidence)?;
    ensure!(
        both.len() == 2 && both[0][0] == "amount" && both[1][4].is_number(),
        "{both:?}"
    );
    for day in &DAYS[..2] {
        ensure!(
            f.observed()
                .iter()
                .filter(|s| **s == format!("statistics {day}"))
                .count()
                == 1,
            "{:?}",
            f.observed()
        );
    }
    let disabled =
        session("stats.query_partition_filter_required=true,stats.statistics_enabled=false");
    for (client, target) in [
        (&required, TABLE),
        (&required, SELECT),
        (&disabled, TABLE),
        (&disabled, SELECT),
        (
            &required,
            "(SELECT a.amount FROM stats.sales.items a JOIN stats.sales.items b ON a.amount=b.amount WHERE a.ds=DATE '2026-01-02')",
        ),
        (
            &session("deferred.query_partition_filter_required=true"),
            "deferred.sales.items",
        ),
    ] {
        f.install(replies(false));
        let sql = format!("SHOW STATS FOR {target}");
        let pages = client.execute(&sql)?;
        let error = pages.last().context("missing terminal page")?.json()?["error"].clone();
        evidence.push(json!({"sql":sql,"error":error["errorName"],"calls":f.observed()}));
        ensure!(
            error["errorName"] == "QUERY_REJECTED" && error["errorType"] == "USER_ERROR",
            "{sql}: {error}, {:?}",
            f.observed()
        );
        ensure!(!f.observed().iter().any(|c| c == "unexpected call"));
    }
    let empty = show(
        f,
        &required,
        "(SELECT amount FROM stats.sales.items WHERE false)",
        replies(false),
        evidence,
    )?;
    ensure!(empty[1][4] == 0.0, "{empty:?}");
    for source in [TABLE, SELECT] {
        let rows = show(
            f,
            &session("stats.statistics_enabled=false"),
            source,
            replies(false),
            evidence,
        )?;
        ensure!(
            rows.iter().all(|r| (1usize..7).all(|i| r[i].is_null())),
            "{rows:?}"
        );
        ensure!(
            !f.observed()
                .iter()
                .any(|s| s.starts_with("details ") || s.starts_with("statistics "))
        );
    }
    ensure!(f.storage.request_log().is_empty());
    Ok(())
}

impl Scenario for StatsVisibility {
    fn name(&self) -> &'static str {
        "connector/hive-stats-visibility"
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "statistics",
            secondary: &["optimizer.plan", "query.result", "trino.protocol"],
        }
    }
    fn declaration(&self) -> ScenarioDeclaration {
        declaration(file!())
    }
    fn launch_config(&self, root: &Path) -> Result<ScenarioLaunchConfig> {
        let (fixture, launch) = start(root)?;
        *self.0.lock().unwrap() = Some(fixture);
        Ok(launch)
    }
    fn teardown(&self) -> Result<()> {
        self.0.lock().unwrap().take();
        Ok(())
    }
    fn run(&self, cx: &mut ScenarioContext) -> Result<()> {
        require_three_backends(cx)?;
        cx.action("check optimized SHOW STATS output and partition rejection");
        let dir = cx.scenario_root().canonicalize()?;
        let lock = self.0.lock().unwrap();
        let f = lock.as_ref().context("missing Hive fixture")?;
        let client = TrinoClient::new(
            cx.trino_port(),
            "reader",
            cx.deadline(),
            &dir.join("reader"),
        )?;
        let mut evidence = Vec::new();
        let result = check(f, &client, &mut evidence);
        fs::write(
            dir.join("visibility.json"),
            serde_json::to_vec_pretty(&json!({"cases":evidence,"last":f.observed()}))?,
        )?;
        result
    }
}
