use super::delta_kernel;
use std::fs::{self, File};
use std::sync::Arc;

use delta_kernel::actions::get_commit_schema;
use delta_kernel::arrow::array::{Date32Array, StringArray, StructArray};
use delta_kernel::arrow::record_batch::RecordBatch;
use delta_kernel::engine::arrow_data::{ArrowEngineData, EngineDataArrowExt as _};
use delta_kernel::parquet::arrow::ArrowWriter;
use delta_kernel::parquet::file::metadata::KeyValue;
use delta_kernel::parquet::file::properties::WriterProperties;
use delta_kernel::schema::{schema, DataType, SchemaStructPatchBuilder, StructField, StructType};
use delta_kernel::{Engine, EngineData};
use serde_json::{json, Value};
use tempfile::TempDir;
use url::Url;

const STATS_PARSED: &str = "stats_parsed";
const PARTITION_VALUES_PARSED: &str = "partitionValues_parsed";

fn json_data(strings: StringArray) -> Box<dyn EngineData> {
    Box::new(ArrowEngineData::new(
        RecordBatch::try_from_iter([("json", Arc::new(strings) as _)]).unwrap(),
    ))
}

pub(super) const LOGICAL_DAY: i32 = -354285; // Gregorian 1000-01-01.
const RAW_DAY: i32 = LOGICAL_DAY + 5; // Julian 1000-01-01, interpreted as Gregorian.

// The builder cannot write disagreeing logical/physical checkpoint representations. Write a real
// Parquet checkpoint with Spark LEGACY footer metadata and explicit hybrid-calendar day counts.
pub(super) fn temporal_checkpoint(
    engine: &dyn Engine,
    legacy: bool,
    json_stats: bool,
    native_stats: bool,
    mapped: bool,
    checkpoint_file: bool,
) -> (TempDir, Url) {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    let root = Url::from_directory_path(dir.path()).unwrap();
    let physical = |name: &str| {
        if mapped {
            format!("physical.{name}")
        } else {
            name.to_string()
        }
    };
    let mut id = 0;
    let mut field = |name: &str, data_type: Value| {
        id += 1;
        let metadata = if mapped {
            json!({"delta.columnMapping.id": id, "delta.columnMapping.physicalName": physical(name)})
        } else {
            json!({})
        };
        json!({"name": name, "type": data_type, "nullable": true, "metadata": metadata})
    };
    let nested = json!({"type": "struct", "fields": [field("d", json!("date"))]});
    let table_schema = json!({"type": "struct", "fields": [
        field("p", json!("date")), field("d", json!("date")),
        field("ts", json!("timestamp")), field("ntz", json!("timestamp_ntz")),
        field("i", json!("long")), field("n", nested),
    ]});
    let protocol = json!({"protocol": {
        "minReaderVersion": 3, "minWriterVersion": 7,
        "readerFeatures": if mapped { vec!["timestampNtz", "columnMapping"] } else { vec!["timestampNtz"] },
        "writerFeatures": if mapped { vec!["timestampNtz", "columnMapping"] } else { vec!["timestampNtz"] },
    }});
    let metadata = json!({"metaData": {
        "id": "temporal-checkpoint", "format": {"provider": "parquet", "options": {}},
        "schemaString": table_schema.to_string(), "partitionColumns": ["p"],
        "configuration": if mapped { json!({"delta.columnMapping.mode": "name", "delta.columnMapping.maxColumnId": "7"}) } else { json!({}) },
    }});
    let bounds = StructType::new_unchecked([
        StructField::nullable(physical("d"), DataType::DATE),
        StructField::nullable(physical("ts"), DataType::TIMESTAMP),
        StructField::nullable(physical("ntz"), DataType::TIMESTAMP_NTZ),
        StructField::nullable(physical("i"), DataType::LONG),
        StructField::nullable(
            physical("n"),
            StructType::new_unchecked([StructField::nullable(physical("d"), DataType::DATE)]),
        ),
    ]);
    let nulls = StructType::new_unchecked([
        StructField::nullable(physical("d"), DataType::LONG),
        StructField::nullable(physical("ts"), DataType::LONG),
        StructField::nullable(physical("ntz"), DataType::LONG),
        StructField::nullable(physical("i"), DataType::LONG),
        StructField::nullable(
            physical("n"),
            StructType::new_unchecked([StructField::nullable(physical("d"), DataType::LONG)]),
        ),
    ]);
    let stats_schema = schema! {
        nullable "numRecords": LONG,
        nullable "minValues": (bounds.clone()),
        nullable "maxValues": (bounds),
        nullable "nullCount": (nulls),
        nullable "tightBounds": BOOLEAN,
    };
    let mut patch = SchemaStructPatchBuilder::new().append_at(
        ["add"],
        StructField::nullable(
            PARTITION_VALUES_PARSED,
            StructType::new_unchecked([StructField::nullable(physical("p"), DataType::DATE)]),
        ),
    );
    if native_stats {
        patch = patch.append_at(["add"], StructField::nullable(STATS_PARSED, stats_schema));
    }
    let checkpoint_schema = Arc::new(patch.build(get_commit_schema().as_ref()).unwrap());
    let stats = |day: &str, integer: i64| {
        let bound = json!({physical("d"): day, physical("ts"): format!("{day}T00:00:00Z"),
            physical("ntz"): format!("{day}T00:00:00"), physical("i"): integer,
            physical("n"): {physical("d"): day}});
        json!({"numRecords": 3, "minValues": bound, "maxValues": bound,
            "nullCount": {physical("d"): 0, physical("ts"): 0, physical("ntz"): 0,
                physical("i"): 0, physical("n"): {physical("d"): 0}}, "tightBounds": true})
    };
    let raw_day = if legacy { "1000-01-06" } else { "1000-01-01" };
    let add = |path: &str, partition: &str, typed_partition: &str| {
        let mut add = json!({"path": path, "size": 1, "modificationTime": 1, "dataChange": true,
            "partitionValues": {physical("p"): partition},
            "partitionValues_parsed": {physical("p"): typed_partition}});
        if json_stats {
            // The integer disagreement verifies that only temporal bounds are replaced.
            add["stats"] = stats(
                if !checkpoint_file && legacy {
                    "1000-01-06"
                } else {
                    "1000-01-01"
                },
                if native_stats { 99 } else { 7 },
            )
            .to_string()
            .into();
        }
        if native_stats {
            add[STATS_PARSED] = stats(raw_day, 7);
        }
        json!({"add": add})
    };
    let rows = [
        protocol,
        metadata,
        add("ancient.parquet", "1000-01-01", raw_day),
        add("modern.parquet", "2000-01-01", "2000-01-01"),
    ];
    if !checkpoint_file {
        fs::write(
            log.join("00000000000000000001.json"),
            rows.iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join("\n"),
        )
        .unwrap();
        return (dir, root);
    }
    let checkpoint = engine
        .json_handler()
        .parse_json(
            json_data(StringArray::from_iter_values(
                rows.iter().map(ToString::to_string),
            )),
            checkpoint_schema,
        )
        .unwrap()
        .try_into_record_batch()
        .unwrap();
    let adds = checkpoint
        .column_by_name("add")
        .unwrap()
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    let parts = adds
        .column_by_name(PARTITION_VALUES_PARSED)
        .unwrap()
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    let days = parts
        .column_by_name(&physical("p"))
        .unwrap()
        .as_any()
        .downcast_ref::<Date32Array>()
        .unwrap();
    assert_eq!(days.value(2), if legacy { RAW_DAY } else { LOGICAL_DAY });
    let properties = WriterProperties::builder()
        .set_key_value_metadata(Some(vec![
            KeyValue::new("org.apache.spark.version".into(), Some("3.5.7".into())),
            KeyValue::new("org.apache.spark.timeZone".into(), Some("UTC".into())),
            KeyValue::new(
                if legacy {
                    "org.apache.spark.legacyDateTime"
                } else {
                    "fixture.corrected"
                }
                .into(),
                Some("".into()),
            ),
        ]))
        .build();
    let file = File::create(log.join("00000000000000000001.checkpoint.parquet")).unwrap();
    let mut writer = ArrowWriter::try_new(file, checkpoint.schema(), Some(properties)).unwrap();
    writer.write(&checkpoint).unwrap();
    writer.close().unwrap();
    fs::write(log.join("_last_checkpoint"), r#"{"version":1,"size":4}"#).unwrap();
    (dir, root)
}
