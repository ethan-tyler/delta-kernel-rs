use std::sync::Arc;

use buoyant_kernel as delta_kernel;
use delta_kernel::arrow::array::{Date32Array, StringArray, StructArray};
use delta_kernel::engine::arrow_data::EngineDataArrowExt as _;
use delta_kernel::expressions::{lit, Expression, Scalar};
use delta_kernel::object_store::local::LocalFileSystem;
use delta_kernel::scan::{PartitionValuesOptions, StatsOptions};
use delta_kernel::Snapshot;
use rstest::rstest;
use test_utils::delta_kernel_default_engine::DefaultEngineBuilder;

#[path = "../../fixtures/temporal_checkpoint.rs"]
mod fixture;

#[rstest]
fn temporal_checkpoint_default_engine_retains_logical_matches(
    #[values(false, true)] legacy: bool,
    #[values(false, true)] json_stats: bool,
    #[values("p", "d", "ts")] column: &str,
) {
    let engine = DefaultEngineBuilder::new(Arc::new(LocalFileSystem::new())).build();
    let (_dir, root) = fixture::temporal_checkpoint(&engine, legacy, json_stats, true, false, true);
    let literal = if column == "ts" {
        Scalar::Timestamp(i64::from(fixture::LOGICAL_DAY) * 86_400_000_000)
    } else {
        Scalar::Date(fixture::LOGICAL_DAY)
    };
    let scan = Snapshot::builder_for(root)
        .build(&engine)
        .unwrap()
        .scan_builder()
        .with_stats(StatsOptions::all())
        .with_partition_values(PartitionValuesOptions::with_struct())
        .with_predicate(Arc::new(Expression::column([column]).eq(lit(literal))))
        .build()
        .unwrap();
    let mut files = Vec::new();
    for metadata in scan.scan_metadata(&engine).unwrap() {
        let (data, selection) = metadata.unwrap().scan_files.into_parts();
        let batch = data.try_into_record_batch().unwrap();
        let paths = batch
            .column_by_name("path")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let parts = batch
            .column_by_name("partitionValues_parsed")
            .unwrap()
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let dates = parts
            .column_by_name("p")
            .unwrap()
            .as_any()
            .downcast_ref::<Date32Array>()
            .unwrap();
        for (row, selected) in selection.iter().enumerate() {
            if *selected {
                files.push(paths.value(row).to_string());
                if paths.value(row) == "ancient.parquet" {
                    assert_eq!(dates.value(row), fixture::LOGICAL_DAY);
                }
            }
        }
    }
    files.sort();
    let expected = if column == "p" {
        vec!["ancient.parquet"]
    } else {
        vec!["ancient.parquet", "modern.parquet"]
    };
    assert_eq!(files, expected);
}
