use super::*;
use crate as delta_kernel;
use crate::arrow::array::{Date32Array, Int64Array, TimestampMicrosecondArray};
use crate::expressions::Scalar;
use serde_json::Value;

#[path = "../../../tests/fixtures/temporal_checkpoint.rs"]
mod fixture;
use fixture::{temporal_checkpoint, LOGICAL_DAY};

fn temporal_metadata(
    root: &Url,
    engine: Arc<dyn Engine>,
    declarative: bool,
    stats: StatsOptions,
    predicate: Option<Pred>,
) -> Vec<RecordBatch> {
    let engine: Arc<dyn Engine> = if declarative {
        Arc::new(
            DelegatingEngine::new(engine)
                .with_plan_executor(SyncEngine::new().plan_executor().unwrap()),
        )
    } else {
        engine
    };
    let snapshot = Snapshot::builder_for(root).build(engine.as_ref()).unwrap();
    let mut builder = snapshot
        .scan_builder()
        .with_stats(stats)
        .with_partition_values(PartitionValuesOptions::with_struct());
    if let Some(predicate) = predicate {
        builder = builder.with_predicate(Arc::new(predicate));
    }
    let scan = builder.build().unwrap();
    if declarative {
        declarative_metadata(&scan, engine.as_ref()).unwrap()
    } else {
        imperative_metadata(scan, engine.as_ref()).unwrap()
    }
}

fn date_eq(name: &str) -> Pred {
    Expr::column([name]).eq(lit(Scalar::Date(LOGICAL_DAY)))
}

#[rstest]
fn temporal_checkpoint_partition_uses_logical_string(
    #[values(false, true)] declarative: bool,
    #[values(false, true)] legacy: bool,
    #[values(false, true)] mapped: bool,
) {
    let engine: Arc<dyn Engine> = Arc::new(SyncEngine::new());
    let (_dir, root) = temporal_checkpoint(engine.as_ref(), legacy, true, true, mapped, true);

    let batches = temporal_metadata(
        &root,
        engine,
        declarative,
        StatsOptions::all_struct(),
        Some(date_eq("p")),
    );
    assert_eq!(
        metadata_row_count(&batches),
        1,
        "logical ancient partition must survive pruning"
    );
    let batch = &batches[0];
    let partitions = batch
        .column_by_name(PARTITION_VALUES_PARSED)
        .unwrap()
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    let name = if mapped { "physical.p" } else { "p" };
    let days = partitions
        .column_by_name(name)
        .unwrap()
        .as_any()
        .downcast_ref::<Date32Array>()
        .unwrap();
    assert_eq!(days.value(0), LOGICAL_DAY);
    assert_eq!(
        batch
            .column_by_name("path")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "ancient.parquet"
    );
}

#[rstest]
fn temporal_checkpoint_stats_use_json_or_unknown(
    #[values(false, true)] declarative: bool,
    #[values(false, true)] json_stats: bool,
    #[values(false, true)] mapped: bool,
) {
    let engine: Arc<dyn Engine> = Arc::new(SyncEngine::new());
    let (_dir, root) = temporal_checkpoint(engine.as_ref(), true, json_stats, true, mapped, true);

    let batches = temporal_metadata(
        &root,
        engine,
        declarative,
        StatsOptions::all(),
        Some(date_eq("d")),
    );
    assert_eq!(
        metadata_row_count(&batches),
        2,
        "native hybrid data bounds must not prune logical matches"
    );
    for batch in &batches {
        let stats = batch
            .column_by_name(STATS_PARSED)
            .unwrap()
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        assert_eq!(
            stats
                .column_by_name("numRecords")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            3
        );
        let name = |n: &str| {
            if mapped {
                format!("physical.{n}")
            } else {
                n.to_string()
            }
        };
        assert!(stats
            .column_by_name("tightBounds")
            .unwrap()
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap()
            .value(0));
        let nulls = stats
            .column_by_name("nullCount")
            .unwrap()
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        for column in ["d", "ts", "ntz", "i"] {
            assert_eq!(
                nulls
                    .column_by_name(&name(column))
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .value(0),
                0
            );
        }
        for bound in ["minValues", "maxValues"] {
            let bounds = stats
                .column_by_name(bound)
                .unwrap()
                .as_any()
                .downcast_ref::<StructArray>()
                .unwrap();
            assert_eq!(
                bounds
                    .column_by_name(&name("i"))
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .value(0),
                7
            );
            let date = bounds
                .column_by_name(&name("d"))
                .unwrap()
                .as_any()
                .downcast_ref::<Date32Array>()
                .unwrap();
            assert_eq!(date.is_valid(0), json_stats);
            if json_stats {
                assert_eq!(date.value(0), LOGICAL_DAY);
            }
            for ts in ["ts", "ntz"] {
                let ts = bounds
                    .column_by_name(&name(ts))
                    .unwrap()
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .unwrap();
                assert_eq!(ts.is_valid(0), json_stats);
                if json_stats {
                    assert_eq!(ts.value(0), i64::from(LOGICAL_DAY) * 86_400_000_000);
                }
            }
            let nested = bounds
                .column_by_name(&name("n"))
                .unwrap()
                .as_any()
                .downcast_ref::<StructArray>()
                .unwrap();
            let nested_date = nested
                .column_by_name(&name("d"))
                .unwrap()
                .as_any()
                .downcast_ref::<Date32Array>()
                .unwrap();
            assert_eq!(nested.is_valid(0), json_stats);
            assert_eq!(nested_date.is_valid(0), json_stats);
            if json_stats {
                assert_eq!(nested_date.value(0), LOGICAL_DAY);
            }
        }
        let json = batch
            .column_by_name("stats")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for row in 0..batch.num_rows() {
            let stats: Value = serde_json::from_str(json.value(row)).unwrap();
            assert_ne!(stats["minValues"][name("d")], "1000-01-06");
            if !json_stats {
                assert!(stats["minValues"][name("d")].is_null());
            }
        }
    }
}

#[rstest]
fn temporal_checkpoint_untrusted_bounds_keep_partitions_and_integer_pruning(
    #[values(false, true)] declarative: bool,
    #[values(false, true)] checkpoint_file: bool,
    #[values(false, true)] native_stats: bool,
) {
    let engine: Arc<dyn Engine> = Arc::new(SyncEngine::new());
    let (_dir, root) = temporal_checkpoint(
        engine.as_ref(),
        true,
        true,
        native_stats,
        false,
        checkpoint_file,
    );

    let options = StatsOptions::all_struct().with_temporal_min_max_trusted(false);
    let matching = temporal_metadata(
        &root,
        engine.clone(),
        declarative,
        options.clone(),
        Some(date_eq("d")),
    );
    assert_eq!(metadata_row_count(&matching), 2);
    let stats = matching[0]
        .column_by_name(STATS_PARSED)
        .unwrap()
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    for bound in ["minValues", "maxValues"] {
        let bounds = stats
            .column_by_name(bound)
            .unwrap()
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        for name in ["d", "ts", "ntz", "n"] {
            assert!(
                bounds.column_by_name(name).unwrap().is_null(0),
                "untrusted {bound}.{name}"
            );
        }
    }
    let partition = temporal_metadata(
        &root,
        engine.clone(),
        declarative,
        options.clone(),
        Some(date_eq("p")),
    );
    assert_eq!(
        metadata_row_count(&partition),
        1,
        "partition pruning must still work"
    );
    let integer = temporal_metadata(
        &root,
        engine,
        declarative,
        options,
        Some(col!("i").eq(lit(-1i64))),
    );
    assert_eq!(
        metadata_row_count(&integer),
        0,
        "integer pruning must still work"
    );
}
