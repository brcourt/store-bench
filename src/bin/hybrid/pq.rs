//! Parquet without a query engine.
//!
//! The file footer says which row groups can hold rows since the cutoff. Only
//! those are read, only the columns that the query needs, and the decoded
//! arrays go to the loops of `fast.rs`. The file is mapped, so the reader gets
//! the bytes of a column with no copy before the decode.

use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int64Type, UInt32Type, UInt8Type};
use arrow_array::{ArrayRef, Int64Array, RecordBatch, UInt32Array, UInt8Array};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ParquetRecordBatchReaderBuilder};
use parquet::arrow::{ArrowWriter, ProjectionMask};
use parquet::basic::{Compression, Encoding};
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::file::statistics::Statistics;
use parquet::schema::types::ColumnPath;
use rayon::prelude::*;

use crate::fast::{sum, State};

/// The rows of one row group.
pub struct Group<'a> {
    pub ts: &'a [i64],
    pub kind: &'a [u8],
    pub tokens: &'a [u32],
    pub cost: &'a [u32],
}

/// One row group for each `Group`. No compression. The numbers are stored
/// plain, so a decode is a copy. No column can hold a null, so no page has
/// definition levels.
pub fn write(path: &Path, groups: &[Group]) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("ts", DataType::Int64, false),
        Field::new("kind", DataType::UInt8, false),
        Field::new("tokens", DataType::UInt32, false),
        Field::new("cost", DataType::UInt32, false),
    ]));
    let mut props = WriterProperties::builder()
        .set_compression(Compression::UNCOMPRESSED)
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .set_max_row_group_row_count(Some(usize::MAX >> 1))
        .set_data_page_size_limit(1 << 30);
    for plain in ["ts", "tokens", "cost"] {
        props = props
            .set_column_dictionary_enabled(ColumnPath::from(plain), false)
            .set_column_encoding(ColumnPath::from(plain), Encoding::PLAIN);
    }
    let mut w = ArrowWriter::try_new(File::create(path).unwrap(), schema.clone(), Some(props.build())).unwrap();
    for g in groups {
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(g.ts.to_vec())),
            Arc::new(UInt8Array::from(g.kind.to_vec())),
            Arc::new(UInt32Array::from(g.tokens.to_vec())),
            Arc::new(UInt32Array::from(g.cost.to_vec())),
        ];
        w.write(&RecordBatch::try_new(schema.clone(), columns).unwrap()).unwrap();
        w.flush().unwrap();
    }
    w.close().unwrap();
}

pub fn map(path: &Path) -> Bytes {
    Bytes::from_owner(unsafe { memmap2::Mmap::map(&File::open(path).unwrap()).unwrap() })
}

/// The query. `by_kind` says that the rows of each row group are in order of
/// kind, so that the sums of a kind are plain sums of a slice.
pub fn state(file: &Bytes, cutoff: i64, by_kind: bool, parallel: bool) -> State {
    let meta = ArrowReaderMetadata::load(file, Default::default()).unwrap();
    // (row group, true when some of its rows are before the cutoff)
    let mut live: Vec<(usize, bool)> = Vec::new();
    for (i, group) in meta.metadata().row_groups().iter().enumerate() {
        let Some(Statistics::Int64(ts)) = group.column(0).statistics() else { panic!("no ts statistics") };
        if *ts.max_opt().unwrap() >= cutoff {
            live.push((i, *ts.min_opt().unwrap() < cutoff));
        }
    }
    let read = |&(i, partial): &(usize, bool)| -> State {
        let columns = if partial { vec![0, 1, 2, 3] } else { vec![1, 2, 3] };
        let rows = meta.metadata().row_group(i).num_rows() as usize;
        let reader = ParquetRecordBatchReaderBuilder::new_with_metadata(file.clone(), meta.clone())
            .with_projection(ProjectionMask::leaves(meta.parquet_schema(), columns))
            .with_row_groups(vec![i])
            .with_batch_size(rows)
            .build()
            .unwrap();
        let mut s = State::ZERO;
        for batch in reader {
            let batch = batch.unwrap();
            let at = if partial { 1 } else { 0 };
            let kind = batch.column(at).as_primitive::<UInt8Type>().values();
            let tokens = batch.column(at + 1).as_primitive::<UInt32Type>().values();
            let cost = batch.column(at + 2).as_primitive::<UInt32Type>().values();
            if partial {
                let ts = batch.column(0).as_primitive::<Int64Type>().values();
                for r in 0..kind.len() {
                    if ts[r] >= cutoff {
                        s.push(kind[r], tokens[r], cost[r]);
                    }
                }
            } else if by_kind {
                let mut from = 0;
                while from < kind.len() {
                    let k = kind[from];
                    let to = from + kind[from..].partition_point(|&x| x == k);
                    s.add_run(k, sum(&tokens[from..to]), sum(&cost[from..to]), (to - from) as u64);
                    from = to;
                }
            } else {
                s = s.add(&State::of(kind, tokens, cost));
            }
        }
        s
    };
    if parallel {
        live.par_iter().map(read).reduce(|| State::ZERO, |a, b| a.add(&b))
    } else {
        live.iter().map(read).fold(State::ZERO, |a, b| a.add(&b))
    }
}
