// SPDX-License-Identifier: Apache-2.0

//! Shared sample and independent single-day estimates for one table.
use super::*;

pub(crate) fn declaration(file: &str) -> ScenarioDeclaration {
    let mut scenario = super::declaration(file);
    scenario
        .owned_inputs
        .push(definition_input(file!(), InputKind::Container));
    scenario
}

pub(crate) fn start(root: &Path) -> Result<(Fixture, ScenarioLaunchConfig)> {
    Fixture::start_with(root, |shop| {
        let mut stats = shop.clone();
        stats.name = "stats".into();
        stats
            .properties
            .insert("hive.table-statistics-enabled".into(), "true".into());
        // Each statement installs independent statistics, including
        // corrupt replies. Keep only the query-local cache for this test.
        stats
            .properties
            .insert("hive.metastore-stats-cache-ttl".into(), "0s".into());
        let mut deferred = stats.clone();
        deferred.name = "deferred".into();
        deferred
            .properties
            .insert("hive.max-partitions-for-eager-load".into(), "1".into());
        vec![stats, deferred]
    })
}

pub(crate) const DAYS: [&str; 3] = ["ds=2026-01-02", "ds=2026-01-03", "ds=2026-01-04"];
pub(crate) const JOIN: &str = "SELECT a.amount FROM stats.sales.items a JOIN stats.sales.items b ON a.amount=b.amount WHERE a.ds=DATE '2026-01-02' AND b.ds=DATE '2026-01-03'";

fn partition(id: &str, rows: &str) -> Vec<u8> {
    let mut value = part(&id[3..], &format!("s3://warehouse/{id}"), true);
    value.pop();
    value.extend([13, 0, 7, 11, 11, 0, 0, 0, 1]);
    value.extend(text("numRows"));
    value.extend(text(rows));
    value.push(0);
    value
}
fn int(id: u8, n: i64) -> Vec<u8> {
    [vec![10, 0, id], n.to_be_bytes().to_vec()].concat()
}

pub(crate) fn statistics(ids: &[&str], corrupt: bool) -> Reply {
    let method = "get_partitions_statistics_req";
    let request = [
        header(method, 1, 2),
        vec![12, 0, 1],
        field(1, "sales"),
        field(2, "items"),
        strings(3, &["amount"]),
        strings(4, ids),
        field(5, "east"),
        field(7, "hive"),
        vec![0, 0],
    ]
    .concat();
    let mut answer = header(method, 2, 2);
    answer.extend([12, 0, 0, 13, 0, 1, 11, 15]);
    answer.extend((ids.len() as i32).to_be_bytes());
    for id in ids {
        answer.extend(text(id));
        let column = [
            field(1, "amount"),
            field(2, "bigint"),
            vec![12, 0, 3, 12, 0, 2],
            int(1, 1),
            int(2, 20),
            int(3, if corrupt { -2 } else { 0 }),
            int(4, 10),
            vec![0, 0, 0],
        ]
        .concat();
        answer.extend_from_slice(&list(1, 12, &[column])[3..]);
    }
    answer.extend([0, 0]);
    Reply {
        user: "warehouse_reader",
        tag: format!("statistics {}", ids.join(",")),
        request,
        answer,
    }
}

pub(crate) fn replies(corrupt: bool) -> Vec<Reply> {
    let table = table_with(&[("amount", "bigint")], &[("ds", "date")], false, None);
    let mut script = vec![table, names(&DAYS), filtered_names(&[""], &DAYS)];
    for (day, count) in [(DAYS[0], "10"), (DAYS[1], "100000000")] {
        script.push(filtered_names(&[&day[3..]], &[day]));
        script.push(details(&[day], &[partition(day, count)]));
        script.push(statistics(&[day], corrupt));
    }
    let sample = [DAYS[0], DAYS[2]];
    script.push(details(
        &sample,
        &[partition(sample[0], "1"), partition(sample[1], "2")],
    ));
    script.push(statistics(&sample, corrupt));
    // The filtered side of a self join can have cached the first day
    // before the other side requests this sample.
    script.push(details(&[sample[1]], &[partition(sample[1], "2")]));
    script.push(statistics(&[sample[1]], corrupt));
    script
}
