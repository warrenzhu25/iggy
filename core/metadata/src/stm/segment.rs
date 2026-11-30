// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! The payload of a segment file: the streams that one checkpoint wrote.
//!
//! ```text
//! records      the entries of the streams, back to back, each the msgpack
//!              pair [stream id, StreamSnapshot]
//! index        msgpack array of [stream id, record length], one per entry,
//!              in record order. Length 0: the stream was removed, and it
//!              has no record bytes
//! index_len    u64 little endian: the byte length of the index
//! ```
//!
//! The record of an entry starts where the record before it ends, so the
//! index stores no offset.
//!
//! The file is this payload, then the integrity trailer of a snapshot file.

use crate::stm::snapshot::{SnapshotError, encode_array_len, encode_value};
use crate::stm::stream::{Stream, StreamSnapshot, StreamSteps};
use ahash::AHashSet;
use bit_set::BitSet;
use rmp_serde::Deserializer;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use server_common::sharding::MAX_STREAMS;
use std::io::Cursor;
use std::sync::Arc;

pub(crate) const SEGMENT_FILE_PREFIX: &str = "streams-";
const SEGMENT_FILE_EXTENSION: &str = ".seg";
/// The hex digits of a segment id in a file name, as many as a `u64` has.
pub(crate) const SEGMENT_ID_HEX_DIGITS: usize = 2 * size_of::<u64>();
/// The radix of those digits: [`segment_file_name`] writes the id with `x`.
pub(crate) const SEGMENT_ID_RADIX: u32 = 16;
/// The bytes of the `index_len` field.
const INDEX_LEN_BYTES: usize = size_of::<u64>();
/// The record length that the index holds for a removed stream. No record is
/// this short: each starts with its key.
const REMOVED_RECORD_LEN: u64 = 0;
/// A run joins a merge while its size is at most this many times the bytes
/// that the merge collected from the newer runs.
pub(crate) const MERGE_SIZE_RATIO: u64 = 2;
/// A merge takes every listed file once the files hold more than this many
/// index entries for each live stream. It bounds the listed entries at this
/// many times the live streams, as of each merge. At 2, a rewrite of every
/// file writes fewer entries than it removes.
pub(crate) const FULL_MERGE_ENTRY_RATIO: usize = 2;

/// One segment file, as a root lists it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SegmentRef {
    pub id: u64,
    /// The id of the first file of the write that produced this file. The
    /// files of one checkpoint or of one merge share it.
    pub run: u64,
    /// The bytes of the file, with its trailer.
    pub len: u64,
    /// The checksum in the trailer of the file, over its payload.
    pub checksum: u128,
}

impl SegmentRef {
    /// The name of the file, in the directory of the root that lists it.
    pub(crate) fn file_name(&self) -> String {
        segment_file_name(self.id)
    }
}

/// What the segment files of a list hold. No root holds these counts. Each
/// fold and each writer of the files counts them, and memory keeps them.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct SegmentCounts {
    /// The index entries of the files.
    pub(crate) entries: usize,
    /// The streams that the files fold to.
    pub(crate) streams: usize,
}

impl SegmentCounts {
    /// Whether the next merge takes every file of the list, whatever
    /// [`first_merge_input`] gives: the entries exceed
    /// [`FULL_MERGE_ENTRY_RATIO`] times the streams.
    ///
    /// Each entry above the streams is a record that a newer entry replaced,
    /// or a removed entry. Only a merge from the oldest file drops them all,
    /// and the size rule can stay above that file after a large delete.
    pub(crate) const fn merge_takes_every_file(self) -> bool {
        self.entries > self.streams.saturating_mul(FULL_MERGE_ENTRY_RATIO)
    }
}

/// The name of the file of the segment `id`.
pub(crate) fn segment_file_name(id: u64) -> String {
    format!("{SEGMENT_FILE_PREFIX}{id:0SEGMENT_ID_HEX_DIGITS$x}{SEGMENT_FILE_EXTENSION}")
}

/// The position in `segments`, a list oldest first, of the first input of a
/// merge. The inputs are the runs from there to the end, at least two.
///
/// The newest run starts the merge. Each older run joins while its size is at
/// most [`MERGE_SIZE_RATIO`] times the bytes collected so far. So the run that
/// stops a merge is more than twice the size of the runs merged. The run sizes
/// stay geometric, and the list holds O(log n) runs. A run is copied again
/// only after newer runs of at least half its size arrived.
pub(crate) fn first_merge_input(segments: &[SegmentRef]) -> Option<usize> {
    let mut runs = segments
        .chunk_by(|older, newer| older.run == newer.run)
        .rev();
    let newest = runs.next()?;
    let newest_start = segments.len() - newest.len();
    let mut collected = run_bytes(newest);
    let mut start = newest_start;
    for run in runs {
        let bytes = run_bytes(run);
        if bytes > collected.saturating_mul(MERGE_SIZE_RATIO) {
            break;
        }
        collected = collected.saturating_add(bytes);
        start -= run.len();
    }
    (start < newest_start).then_some(start)
}

/// The size of `run`. The lengths come from a root, so the sum saturates.
fn run_bytes(run: &[SegmentRef]) -> u64 {
    run.iter()
        .map(|segment| segment.len)
        .fold(0, u64::saturating_add)
}

/// Encodes a list of changed streams into the payloads of one or more segment
/// files, one step at a time.
///
/// A file ends after the record that takes its records to `file_bytes_max`
/// bytes, so no record spans two files.
#[derive(Debug)]
pub(crate) struct SegmentEncoder {
    changes: std::vec::IntoIter<(usize, Option<Arc<Stream>>)>,
    /// The record that the steps are inside.
    record: Option<OpenRecord>,
    /// The index of this file so far.
    index: SegmentIndex,
    /// Whether the records of this file ended, so the steps write its index.
    records_ended: bool,
}

#[derive(Debug)]
struct OpenRecord {
    stream_id: usize,
    steps: StreamSteps,
    /// The bytes of the record so far. A chunk can end inside a record, so no
    /// offset into a chunk gives them.
    bytes: u64,
}

impl SegmentEncoder {
    pub(crate) fn new(changes: Vec<(usize, Option<Arc<Stream>>)>, file_bytes_max: u64) -> Self {
        Self {
            changes: changes.into_iter(),
            record: None,
            index: SegmentIndex::new(file_bytes_max),
            records_ended: false,
        }
    }

    /// Whether a file remains to write. A list of no changes has none.
    pub(crate) fn has_file(&self) -> bool {
        self.record.is_some() || !self.index.is_empty() || !self.changes.as_slice().is_empty()
    }

    /// Append the next bytes of the current file to `chunk`, cutting between
    /// two steps once `chunk` holds at least `chunk_bytes`. Returns whether
    /// bytes of this file remain. After the last bytes of a file, the next
    /// call starts the next file.
    ///
    /// # Errors
    /// [`SnapshotError::InvalidState`] without a file to write, see
    /// [`Self::has_file`], else what the steps of a stream return.
    pub(crate) fn fill(
        &mut self,
        chunk: &mut Vec<u8>,
        chunk_bytes: usize,
    ) -> Result<bool, SnapshotError> {
        if !self.has_file() {
            return Err(SnapshotError::InvalidState(
                "no segment file remains to encode",
            ));
        }
        while self.encode_next(chunk)? {
            if chunk.len() >= chunk_bytes {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Append the next step of the current file to `out` and return whether
    /// steps of this file remain.
    fn encode_next(&mut self, out: &mut Vec<u8>) -> Result<bool, SnapshotError> {
        if self.records_ended {
            let more = self.index.encode_next(out)?;
            self.records_ended = more;
            return Ok(more);
        }
        let before = out.len();
        if let Some(record) = &mut self.record {
            let more = record.steps.encode_next(out)?;
            record.bytes += (out.len() - before) as u64;
            if !more {
                self.records_ended = self.index.push(record.stream_id, record.bytes);
                self.record = None;
            }
        } else {
            match self.changes.next() {
                Some((stream_id, Some(stream))) => {
                    let steps = StreamSteps::begin(out, stream_id, stream)?;
                    self.record = Some(OpenRecord {
                        stream_id,
                        steps,
                        bytes: (out.len() - before) as u64,
                    });
                }
                Some((stream_id, None)) => {
                    self.records_ended = self.index.push(stream_id, REMOVED_RECORD_LEN);
                }
                None => self.records_ended = true,
            }
        }
        Ok(true)
    }
}

/// The index of one payload: its entries while the records arrive, then the
/// steps that write the index and `index_len` after the records. Both writers
/// of segment payloads use it, so their files end by one rule.
#[derive(Debug)]
struct SegmentIndex {
    file_bytes_max: u64,
    /// Each entry so far: the stream with the length of its record.
    entries: Vec<(usize, u64)>,
    /// The record bytes of the entries.
    record_bytes: u64,
    /// The index bytes written so far.
    index_bytes: u64,
    next: IndexStep,
}

/// The next step of an index.
#[derive(Debug, Clone, Copy)]
enum IndexStep {
    /// The header of the index.
    Head,
    /// The entry at this position. Past the last one, `index_len`.
    Entry(usize),
}

impl SegmentIndex {
    const fn new(file_bytes_max: u64) -> Self {
        Self {
            file_bytes_max,
            entries: Vec::new(),
            record_bytes: 0,
            index_bytes: 0,
            next: IndexStep::Head,
        }
    }

    const fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Add the entry of `stream_id`, whose record is `record_len` bytes long,
    /// [`REMOVED_RECORD_LEN`] for a removed stream. Returns whether the payload
    /// ends after it: a record took the record bytes to `file_bytes_max`. So
    /// no record spans two payloads.
    fn push(&mut self, stream_id: usize, record_len: u64) -> bool {
        self.entries.push((stream_id, record_len));
        self.record_bytes += record_len;
        record_len != REMOVED_RECORD_LEN && self.record_bytes >= self.file_bytes_max
    }

    /// Append the next step of the index to `out`: its header, an entry, or at
    /// last `index_len`. Returns whether steps remain. After the last one, the
    /// index is empty for the next payload.
    fn encode_next(&mut self, out: &mut Vec<u8>) -> Result<bool, SnapshotError> {
        let before = out.len();
        match self.next {
            IndexStep::Head => {
                encode_array_len(out, self.entries.len())?;
                self.next = IndexStep::Entry(0);
            }
            IndexStep::Entry(position) => {
                let Some(entry) = self.entries.get(position) else {
                    out.extend_from_slice(&self.index_bytes.to_le_bytes());
                    self.entries.clear();
                    self.record_bytes = 0;
                    self.index_bytes = 0;
                    self.next = IndexStep::Head;
                    return Ok(false);
                };
                encode_value(out, entry)?;
                self.next = IndexStep::Entry(position + 1);
            }
        }
        self.index_bytes += (out.len() - before) as u64;
        Ok(true)
    }
}

/// Merges the payloads of adjacent segment files into payloads that fold to
/// the same streams over every older file.
///
/// It takes the inputs newest first, one at a time. An entry goes out unless
/// a newer input held its stream. A record goes out as its bytes and is never
/// decoded. The entries go out in the order they were found, and no stream is
/// in two outputs. So the order of the outputs in a list does not change the
/// fold. An output ends as a file of [`SegmentEncoder`] ends.
///
/// The merge holds only the output that is still open and one bit per stream
/// id. The caller adds one input at a time and takes the outputs that it
/// completed before it adds the next one.
#[derive(Debug)]
pub(crate) struct SegmentMerge {
    /// Whether a removed entry goes out. Without a file under the inputs, it
    /// hides no record.
    keeps_removed: bool,
    /// Each stream that an input so far held, also one that it removed.
    held: BitSet,
    /// The records of the open output.
    records: Vec<u8>,
    /// The index of the open output.
    index: SegmentIndex,
    counts: MergeCounts,
}

/// What a [`SegmentMerge`] did with the entries of its inputs.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct MergeCounts {
    /// The entries that went to an output.
    pub kept: usize,
    /// The entries that a newer input hid, and the removed entries that
    /// hide nothing.
    pub dropped: usize,
}

impl SegmentMerge {
    /// A merge whose outputs end once they hold `file_bytes_max` record bytes.
    /// `keeps_removed` may be false only when the oldest file of the list is an
    /// input.
    pub(crate) fn new(file_bytes_max: u64, keeps_removed: bool) -> Self {
        Self {
            keeps_removed,
            held: BitSet::new(),
            records: Vec::new(),
            index: SegmentIndex::new(file_bytes_max),
            counts: MergeCounts::default(),
        }
    }

    /// Merge in `payload`, the input before the ones added so far. Returns
    /// the outputs that it completed, in order.
    ///
    /// # Errors
    /// What [`segment_entries`] returns, and [`SnapshotError::InvalidState`]
    /// for a stream id that no stream can hold. Such an input changes
    /// nothing. An error while an output ends leaves a part of the input in
    /// the merge, so drop the merge after any error.
    pub(crate) fn add(&mut self, payload: &[u8]) -> Result<Vec<Vec<u8>>, SnapshotError> {
        let entries = segment_entries(payload)?;
        if entries.iter().any(|entry| entry.stream_id >= MAX_STREAMS) {
            return Err(SnapshotError::InvalidState(
                "a segment holds a stream id past the stream limit",
            ));
        }
        let mut finished = Vec::new();
        for entry in entries {
            let newest = self.held.insert(entry.stream_id);
            if !newest || (entry.record.is_empty() && !self.keeps_removed) {
                self.counts.dropped += 1;
                continue;
            }
            self.counts.kept += 1;
            self.records.extend_from_slice(entry.record);
            if self.index.push(entry.stream_id, entry.record.len() as u64) {
                finished.push(self.end_output()?);
            }
        }
        Ok(finished)
    }

    /// The output that is still open, `None` without an entry, and the
    /// counts of all inputs.
    ///
    /// # Errors
    /// What the encoding of the index returns.
    pub(crate) fn finish(mut self) -> Result<(Option<Vec<u8>>, MergeCounts), SnapshotError> {
        let last = if self.index.is_empty() {
            None
        } else {
            Some(self.end_output()?)
        };
        Ok((last, self.counts))
    }

    fn end_output(&mut self) -> Result<Vec<u8>, SnapshotError> {
        let mut output = std::mem::take(&mut self.records);
        while self.index.encode_next(&mut output)? {}
        Ok(output)
    }
}

/// One entry of a segment: the stream and the bytes of its record, empty for
/// a removed stream.
#[derive(Debug)]
pub(crate) struct SegmentEntry<'a> {
    pub stream_id: usize,
    pub record: &'a [u8],
}

impl SegmentEntry<'_> {
    /// The stream that the record holds, `None` for a removed stream.
    fn stream(&self) -> Result<Option<StreamSnapshot>, SnapshotError> {
        if self.record.is_empty() {
            return Ok(None);
        }
        let (key, stream): (usize, StreamSnapshot) =
            decode_exact(self.record, "bytes follow a record of a segment")?;
        if key != self.stream_id {
            return Err(SnapshotError::InvalidState(
                "a record of a segment holds the key of another stream",
            ));
        }
        Ok(Some(stream))
    }
}

/// The entries of the segment `payload`, in record order.
///
/// # Errors
/// [`SnapshotError::InvalidState`] unless the records, the index and
/// `index_len` fill the payload exactly, and for a stream that the segment
/// holds twice. [`SnapshotError::Deserialize`] if the index does not decode.
pub(crate) fn segment_entries(payload: &[u8]) -> Result<Vec<SegmentEntry<'_>>, SnapshotError> {
    let (body, index_len) =
        payload
            .split_last_chunk::<INDEX_LEN_BYTES>()
            .ok_or(SnapshotError::InvalidState(
                "a segment is shorter than its index length",
            ))?;
    let records_len = usize::try_from(u64::from_le_bytes(*index_len))
        .ok()
        .and_then(|index_len| body.len().checked_sub(index_len))
        .ok_or(SnapshotError::InvalidState(
            "the index of a segment is longer than the segment",
        ))?;
    let (mut records, index) = body.split_at(records_len);
    let index: Vec<(usize, u64)> = decode_exact(index, "bytes follow the index of a segment")?;
    let mut entries = Vec::with_capacity(index.len());
    let mut held = AHashSet::with_capacity(index.len());
    for (stream_id, record_len) in index {
        if !held.insert(stream_id) {
            return Err(SnapshotError::InvalidState(
                "a segment holds a stream twice",
            ));
        }
        let (record, rest) = usize::try_from(record_len)
            .ok()
            .and_then(|record_len| records.split_at_checked(record_len))
            .ok_or(SnapshotError::InvalidState(
                "the index of a segment covers more than its records",
            ))?;
        entries.push(SegmentEntry { stream_id, record });
        records = rest;
    }
    if !records.is_empty() {
        return Err(SnapshotError::InvalidState(
            "the index of a segment covers less than its records",
        ));
    }
    Ok(entries)
}

/// Folds segments, newest first, into the streams they hold.
///
/// The newest entry of a stream wins: its record replaces every older record
/// of the stream, and a removed entry hides them.
#[derive(Debug, Default)]
pub(crate) struct SegmentFold {
    /// Each stream that a segment so far held, also one whose newest entry
    /// removed it.
    held: AHashSet<usize>,
    streams: Vec<(usize, StreamSnapshot)>,
    /// The index entries of the segments folded so far.
    entries: usize,
}

impl SegmentFold {
    /// Fold in `payload`, the segment before the ones folded so far. A record
    /// that a newer segment replaced is not decoded.
    ///
    /// # Errors
    /// What [`segment_entries`] returns, [`SnapshotError::InvalidState`] for
    /// a record under the key of another stream and for bytes after a
    /// record, and [`SnapshotError::Deserialize`] if a record does not
    /// decode. An error leaves a part of the segment folded in, so drop the
    /// fold after one.
    pub(crate) fn add(&mut self, payload: &[u8]) -> Result<(), SnapshotError> {
        let entries = segment_entries(payload)?;
        self.entries += entries.len();
        for entry in entries {
            if self.held.insert(entry.stream_id)
                && let Some(stream) = entry.stream()?
            {
                self.streams.push((entry.stream_id, stream));
            }
        }
        Ok(())
    }

    /// What the segments folded so far hold.
    pub(crate) const fn counts(&self) -> SegmentCounts {
        SegmentCounts {
            entries: self.entries,
            streams: self.streams.len(),
        }
    }

    /// The streams that the segments hold, ascending by id: the `items` of a
    /// [`StreamsSnapshot`](crate::stm::stream::StreamsSnapshot).
    pub(crate) fn finish(mut self) -> Vec<(usize, StreamSnapshot)> {
        self.streams
            .sort_unstable_by_key(|&(stream_id, _)| stream_id);
        self.streams
    }
}

/// Decode `bytes` as one value that ends where they end, or refuse with
/// `trailing`.
fn decode_exact<T: DeserializeOwned>(
    bytes: &[u8],
    trailing: &'static str,
) -> Result<T, SnapshotError> {
    let mut deserializer = Deserializer::new(Cursor::new(bytes));
    let value = T::deserialize(&mut deserializer).map_err(SnapshotError::Deserialize)?;
    if deserializer.position() != bytes.len() as u64 {
        return Err(SnapshotError::InvalidState(trailing));
    }
    Ok(value)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::stm::StateHandler;
    use crate::stm::lifecycle::apply_with_lifecycle_completion;
    use crate::stm::shadow::{ShadowRetention, ShadowStream, ShadowTopic};
    use crate::stm::stream::tests::populated_catalog;
    use crate::stm::stream::{StreamsInner, StreamsSnapshot};
    use ahash::AHashMap;
    use iggy_binary_protocol::primitives::partition_assignment::CreatedPartitionAssignment;
    use iggy_binary_protocol::requests::streams::{CreateStreamRequest, DeleteStreamRequest};
    use iggy_binary_protocol::requests::topics::{
        CreateTopicRequest, CreateTopicWithAssignmentsRequest,
    };
    use iggy_binary_protocol::{WireIdentifier, WireName, WireOptions};
    use iggy_common::{GeoMode, IggyTimestamp};
    use std::fmt::Debug;

    const FILE_BYTES_MAX: u64 = 1_024;
    /// A chunk that the first step with bytes fills.
    const ONE_STEP: usize = 1;
    /// Above every consensus group of [`populated_catalog`].
    const FIRST_FREE_GROUP: u64 = 1_000;
    /// A msgpack marker that no value starts with.
    const RESERVED_MARKER: u8 = 0xc1;
    const NIL_MARKER: u8 = 0xc0;
    /// The removed entries of a merge go out, as over a file under its inputs.
    pub const KEEPS_REMOVED: bool = true;
    pub const DROPS_REMOVED: bool = false;

    /// Commits `request` at the next metadata op.
    fn commit<R: StateHandler<State = StreamsInner>>(inner: &mut StreamsInner, request: &R) {
        let reply = apply_with_lifecycle_completion(request, inner, IggyTimestamp::now());
        assert_eq!(reply.code, 0);
    }

    pub fn create_stream(inner: &mut StreamsInner, name: &str) {
        commit(
            inner,
            &CreateStreamRequest {
                name: WireName::new(name).unwrap(),
                options: WireOptions::empty(),
            },
        );
    }

    pub fn delete_stream(inner: &mut StreamsInner, stream_id: u32) {
        commit(
            inner,
            &DeleteStreamRequest {
                stream_id: WireIdentifier::numeric(stream_id),
            },
        );
    }

    pub fn create_topic(inner: &mut StreamsInner, stream_id: u32, name: &str, partitions: u32) {
        commit(
            inner,
            &CreateTopicWithAssignmentsRequest {
                request: CreateTopicRequest {
                    stream_id: WireIdentifier::numeric(stream_id),
                    partitions_count: partitions,
                    name: WireName::new(name).unwrap(),
                    options: WireOptions::empty(),
                },
                derived_options: WireOptions::empty(),
                partitions: (0..partitions)
                    .map(|partition_id| CreatedPartitionAssignment {
                        initial_view: 0,
                        partition_id,
                        consensus_group_id: FIRST_FREE_GROUP
                            + u64::from(stream_id * 100 + partition_id),
                        members: Vec::new(),
                    })
                    .collect(),
            },
        );
    }

    /// The streams of [`populated_catalog`], then nine streams of one topic
    /// with one to three partitions. The last one is a shadow stream, so its
    /// record ends in a value where the others end in nil. Its shadow fields
    /// are set directly: the codec reads the catalog, whatever op wrote it.
    fn catalog() -> StreamsInner {
        const SHADOW_STREAM: usize = 11;
        let mut inner = populated_catalog();
        for stream_id in 3..12 {
            create_stream(&mut inner, &format!("stream-{stream_id}"));
            create_topic(&mut inner, stream_id, "topic", 1 + stream_id % 3);
        }
        let op = inner.apply_context.metadata_op;
        let stream = inner.items.make_mut(SHADOW_STREAM, op).unwrap();
        stream.shadow = Some(ShadowStream {
            origin: "eu".to_owned(),
            cluster_uid: u128::MAX - 1,
            stream_id: 7,
        });
        let topic = &mut stream.topics[0];
        topic.shadow = Some(ShadowTopic {
            created_revision: 3,
            deleted_at: Some(5),
            retention: ShadowRetention {
                message_expiry: 11,
                max_topic_size: 13,
            },
            geo_mode: GeoMode::GeoTiered,
        });
        topic.recovered_from = Some(u128::MAX);
        inner
    }

    /// Every stream of `inner`, the list of a checkpoint with no checkpoint
    /// before it.
    pub fn every_stream(inner: &StreamsInner) -> Vec<(usize, Option<Arc<Stream>>)> {
        inner
            .items
            .iter()
            .map(|(stream_id, stream)| (stream_id, Some(Arc::clone(stream))))
            .collect()
    }

    /// Each stream of `changes` with whether it is still there.
    fn kinds(changes: &[(usize, Option<Arc<Stream>>)]) -> Vec<(usize, bool)> {
        changes
            .iter()
            .map(|(stream_id, stream)| (*stream_id, stream.is_some()))
            .collect()
    }

    /// The chunks of each file of `changes`. Every call gets an empty chunk,
    /// as the file writer clears its chunk after each write.
    fn encode_chunks(
        changes: Vec<(usize, Option<Arc<Stream>>)>,
        file_bytes_max: u64,
        chunk_bytes: usize,
    ) -> Vec<Vec<Vec<u8>>> {
        let mut encoder = SegmentEncoder::new(changes, file_bytes_max);
        let mut files = Vec::new();
        while encoder.has_file() {
            let mut chunks = Vec::new();
            loop {
                let mut chunk = Vec::new();
                let more = encoder.fill(&mut chunk, chunk_bytes).unwrap();
                chunks.push(chunk);
                if !more {
                    break;
                }
            }
            files.push(chunks);
        }
        files
    }

    /// The payload of each file of `changes`.
    pub fn encode_files(
        changes: Vec<(usize, Option<Arc<Stream>>)>,
        file_bytes_max: u64,
        chunk_bytes: usize,
    ) -> Vec<Vec<u8>> {
        payloads(&encode_chunks(changes, file_bytes_max, chunk_bytes))
    }

    fn payloads(files: &[Vec<Vec<u8>>]) -> Vec<Vec<u8>> {
        files.iter().map(|chunks| chunks.concat()).collect()
    }

    /// What the fold of `newest_first` encodes as.
    pub fn folded<'a>(newest_first: impl IntoIterator<Item = &'a Vec<u8>>) -> Vec<u8> {
        let mut fold = SegmentFold::default();
        for payload in newest_first {
            fold.add(payload).unwrap();
        }
        rmp_serde::to_vec(&fold.finish()).unwrap()
    }

    /// What the `items` of the [`StreamsSnapshot`] of `inner` encode as.
    pub fn snapshot_items(inner: &StreamsInner) -> Vec<u8> {
        rmp_serde::to_vec(&StreamsSnapshot::from(inner.capture()).items).unwrap()
    }

    /// Merges the files of `list`, oldest first, from `start` on, and checks
    /// what a merge promises. The outputs fold over the files before `start`
    /// as the inputs do, listed in either order. Each output ends as a file of
    /// the encoder ends. Each output entry is the newest entry of its stream
    /// in the inputs, with the same record bytes, and no stream is in two
    /// outputs. Returns the outputs in the order they came, and the counts.
    pub fn merged(
        list: &[Vec<u8>],
        start: usize,
        file_bytes_max: u64,
        keeps_removed: bool,
    ) -> (Vec<Vec<u8>>, MergeCounts) {
        let (base, inputs) = list.split_at(start);
        let mut merge = SegmentMerge::new(file_bytes_max, keeps_removed);
        let mut outputs = Vec::new();
        for input in inputs.iter().rev() {
            outputs.extend(merge.add(input).unwrap());
        }
        let (open, counts) = merge.finish().unwrap();
        outputs.extend(open);

        let mut newest = AHashMap::new();
        let mut input_entries = 0;
        for input in inputs.iter().rev() {
            for entry in segment_entries(input).unwrap() {
                input_entries += 1;
                newest.entry(entry.stream_id).or_insert(entry.record);
            }
        }
        let mut held = AHashSet::new();
        for (position, output) in outputs.iter().enumerate() {
            let entries = segment_entries(output).unwrap();
            let record_bytes: usize = entries.iter().map(|entry| entry.record.len()).sum();
            let final_entry = entries
                .last()
                .expect("an output without an entry")
                .record
                .len();
            assert!(
                position + 1 == outputs.len() || record_bytes as u64 >= file_bytes_max,
                "output {position} ends at {record_bytes} bytes, below {file_bytes_max}"
            );
            assert!(
                ((record_bytes - final_entry) as u64) < file_bytes_max,
                "output {position} went on after it reached {file_bytes_max} bytes"
            );
            for entry in entries {
                let stream_id = entry.stream_id;
                assert!(
                    held.insert(stream_id),
                    "stream {stream_id} is in two outputs"
                );
                assert_eq!(
                    Some(&entry.record),
                    newest.get(&stream_id),
                    "stream {stream_id} goes out without its newest input record"
                );
                assert!(
                    keeps_removed || !entry.record.is_empty(),
                    "removed stream {stream_id} goes out with no file under the merge"
                );
            }
        }
        assert_eq!(
            counts,
            MergeCounts {
                kept: held.len(),
                dropped: input_entries - held.len(),
            }
        );
        let state = folded(list.iter().rev());
        assert_eq!(
            folded(outputs.iter().rev().chain(base.iter().rev())),
            state,
            "the outputs, listed in the order they came"
        );
        assert_eq!(
            folded(outputs.iter().chain(base.iter().rev())),
            state,
            "the outputs, listed in reverse"
        );
        (outputs, counts)
    }

    /// The files of a checkpoint of `inner` above `floor`, which then moves
    /// to the op of `inner`.
    fn checkpoint(inner: &StreamsInner, floor: &mut u64) -> Vec<Vec<u8>> {
        let files = encode_files(inner.written_after(*floor), FILE_BYTES_MAX, usize::MAX);
        *floor = inner.apply_context.metadata_op;
        files
    }

    /// Each entry of `payloads`: the stream with its record bytes.
    fn entries_of(payloads: &[Vec<u8>]) -> Vec<(usize, Vec<u8>)> {
        payloads
            .iter()
            .flat_map(|payload| segment_entries(payload).unwrap())
            .map(|entry| (entry.stream_id, entry.record.to_vec()))
            .collect()
    }

    /// The record that a checkpoint writes for stream `stream_id` of `inner`.
    fn record_of(inner: &StreamsInner, stream_id: usize) -> Vec<u8> {
        let items = StreamsSnapshot::from(inner.capture()).items;
        let entry = items.iter().find(|(id, _)| *id == stream_id).unwrap();
        rmp_serde::to_vec(entry).unwrap()
    }

    /// A payload of `records`, `index` and the length of `index`, whether or
    /// not they agree.
    fn payload(records: &[u8], index: &[u8]) -> Vec<u8> {
        [records, index, &(index.len() as u64).to_le_bytes()].concat()
    }

    fn index_of(entries: &[(usize, u64)]) -> Vec<u8> {
        rmp_serde::to_vec(entries).unwrap()
    }

    /// A segment of one entry: `record` under `stream_id`.
    pub fn one_record(stream_id: usize, record: &[u8]) -> Vec<u8> {
        payload(record, &index_of(&[(stream_id, record.len() as u64)]))
    }

    /// Stream `orders` of [`populated_catalog`], and its record under `key`.
    fn orders_record(key: usize) -> (StreamSnapshot, Vec<u8>) {
        let (_, orders) = StreamsSnapshot::from(populated_catalog().capture())
            .items
            .swap_remove(0);
        let record = rmp_serde::to_vec(&(key, &orders)).unwrap();
        (orders, record)
    }

    /// The reason of the invalid state that `result` refuses with.
    fn refusal<T: Debug>(result: Result<T, SnapshotError>) -> &'static str {
        match result {
            Err(SnapshotError::InvalidState(reason)) => reason,
            other => panic!("expected an invalid state, got {other:?}"),
        }
    }

    fn assert_decode_error<T: Debug>(result: Result<T, SnapshotError>, case: &str) {
        match result {
            Err(SnapshotError::Deserialize(_)) => {}
            other => panic!("{case}: expected a decode error, got {other:?}"),
        }
    }

    #[test]
    fn given_a_segment_id_when_naming_its_file_should_write_every_hex_digit_in_lower_case() {
        let file_name = |id| {
            SegmentRef {
                id,
                run: 0,
                len: 0,
                checksum: 0,
            }
            .file_name()
        };

        assert_eq!(file_name(0), "streams-0000000000000000.seg");
        assert_eq!(file_name(0xab), "streams-00000000000000ab.seg");
        assert_eq!(file_name(u64::MAX), "streams-ffffffffffffffff.seg");
    }

    #[test]
    fn given_streams_over_several_files_when_folding_the_files_should_restore_every_stream() {
        const FILES_MIN: usize = 3;
        let inner = catalog();
        let records: Vec<(usize, Vec<u8>)> = StreamsSnapshot::from(inner.capture())
            .items
            .iter()
            .map(|entry| (entry.0, rmp_serde::to_vec(entry).unwrap()))
            .collect();
        let total: usize = records.iter().map(|(_, record)| record.len()).sum();
        let file_bytes_max = total / (FILES_MIN + 1);
        let (_, shadow_record) = records.last().unwrap();
        assert_ne!(*shadow_record.last().unwrap(), NIL_MARKER);

        let files = encode_files(every_stream(&inner), file_bytes_max as u64, usize::MAX);

        assert!(files.len() >= FILES_MIN, "{} files", files.len());
        let mut restored = Vec::new();
        let mut most_entries = 0;
        for (position, file) in files.iter().enumerate() {
            let entries = segment_entries(file).unwrap();
            let record_bytes: usize = entries.iter().map(|entry| entry.record.len()).sum();
            let last = entries.last().unwrap().record.len();
            assert!(
                position + 1 == files.len() || record_bytes >= file_bytes_max,
                "file {position} ends at {record_bytes} bytes, below {file_bytes_max}"
            );
            assert!(
                record_bytes - last < file_bytes_max,
                "file {position} went on after it reached {file_bytes_max} bytes"
            );
            most_entries = most_entries.max(entries.len());
            restored.extend(
                entries
                    .iter()
                    .map(|entry| (entry.stream_id, entry.record.to_vec())),
            );
        }
        assert!(most_entries > 1, "no file holds two records");
        assert_eq!(restored, records);
        assert_eq!(folded(files.iter().rev()), snapshot_items(&inner));
    }

    #[test]
    fn given_small_or_large_chunks_when_encoding_should_write_the_same_files() {
        const CHUNK_BYTES: usize = 64;
        let inner = catalog();
        let encode = |chunk_bytes| encode_chunks(every_stream(&inner), FILE_BYTES_MAX, chunk_bytes);
        let by_step = encode(ONE_STEP);
        let by_chunk = encode(CHUNK_BYTES);
        let whole = encode(usize::MAX);

        assert!(whole.len() > 1, "one file");
        assert_eq!(payloads(&by_step), payloads(&whole));
        assert_eq!(payloads(&by_chunk), payloads(&whole));
        let largest_step = by_step.iter().flatten().map(Vec::len).max().unwrap();
        let mut largest_record = 0;
        for ((whole, by_step), by_chunk) in whole.iter().zip(&by_step).zip(&by_chunk) {
            let [payload] = whole.as_slice() else {
                panic!("a chunk with room took {} calls", whole.len());
            };
            let entries = segment_entries(payload).unwrap();
            largest_record = entries
                .iter()
                .map(|entry| entry.record.len())
                .fold(largest_record, usize::max);
            assert_eq!(
                by_step.last().unwrap().len(),
                INDEX_LEN_BYTES,
                "the index and its length left in one step"
            );
            let (_, full) = by_chunk.split_last().unwrap();
            assert!(
                full.iter().all(|chunk| chunk.len() >= CHUNK_BYTES),
                "a call ended with room in its chunk and bytes left"
            );
            assert!(
                by_chunk
                    .iter()
                    .all(|chunk| chunk.len() < CHUNK_BYTES + largest_step),
                "a call went on after its chunk was full"
            );
        }
        assert!(
            largest_step < largest_record,
            "a step of {largest_step} bytes holds a whole record"
        );
    }

    #[test]
    fn given_removed_streams_between_records_when_a_record_reaches_the_limit_should_end_the_file_there()
     {
        const EVERY_RECORD_REACHES: u64 = 1;
        let mut inner = populated_catalog();
        for name in ["kept", "dropped", "changed"] {
            create_stream(&mut inner, name);
        }
        let floor = inner.apply_context.metadata_op;
        delete_stream(&mut inner, 0);
        create_topic(&mut inner, 1, "more", 1);
        delete_stream(&mut inner, 4);
        create_topic(&mut inner, 5, "more", 1);

        let changes = inner.written_after(floor);
        assert_eq!(
            kinds(&changes),
            [(0, false), (1, true), (4, false), (5, true)]
        );
        let files = encode_files(changes, EVERY_RECORD_REACHES, usize::MAX);

        let held: Vec<Vec<(usize, bool)>> = files
            .iter()
            .map(|file| {
                segment_entries(file)
                    .unwrap()
                    .iter()
                    .map(|entry| (entry.stream_id, !entry.record.is_empty()))
                    .collect()
            })
            .collect();
        assert_eq!(
            held,
            [[(0, false), (1, true)], [(4, false), (5, true)]],
            "a file ends after each record, and no file follows the last one"
        );
    }

    #[test]
    fn given_a_record_that_ends_at_the_limit_when_encoding_should_end_the_file_there() {
        let inner = populated_catalog();
        let first = rmp_serde::to_vec(&StreamsSnapshot::from(inner.capture()).items[0]).unwrap();

        let files = encode_files(every_stream(&inner), first.len() as u64, usize::MAX);

        let entries = segment_entries(&files[0]).unwrap();
        let [entry] = entries.as_slice() else {
            panic!("{} entries in the first file", entries.len());
        };
        assert_eq!(entry.record, first);
    }

    #[test]
    fn given_a_file_in_progress_when_asking_for_a_file_should_have_one_until_its_last_bytes() {
        let mut one_stream = every_stream(&populated_catalog());
        one_stream.truncate(1);
        let mut encoder = SegmentEncoder::new(one_stream, FILE_BYTES_MAX);

        let mut calls = 0;
        loop {
            assert!(encoder.has_file(), "no file after {calls} calls");
            calls += 1;
            if !encoder.fill(&mut Vec::new(), ONE_STEP).unwrap() {
                break;
            }
        }

        assert!(calls > 1, "the file took one call");
        assert!(!encoder.has_file());
    }

    #[test]
    fn given_deltas_over_a_base_when_folding_newest_first_should_restore_the_last_state() {
        let mut inner = populated_catalog();
        let base = encode_files(every_stream(&inner), FILE_BYTES_MAX, usize::MAX);
        let base_floor = inner.apply_context.metadata_op;
        create_topic(&mut inner, 0, "more", 2);
        create_stream(&mut inner, "added");
        delete_stream(&mut inner, 1);

        let changes = inner.written_after(base_floor);
        assert_eq!(kinds(&changes), [(0, true), (1, false), (3, true)]);
        let delta = encode_files(changes, FILE_BYTES_MAX, usize::MAX);
        let delta_floor = inner.apply_context.metadata_op;

        let state = snapshot_items(&inner);
        assert_eq!(folded(delta.iter().chain(&base)), state);
        assert_ne!(
            folded(base.iter().chain(&delta)),
            state,
            "the older record of a stream won"
        );
        let ids = |inner: &StreamsInner| -> Vec<usize> {
            inner.items.iter().map(|(stream_id, _)| stream_id).collect()
        };
        assert_eq!(ids(&inner), [0, 2, 3]);

        create_stream(&mut inner, "reborn");
        let changes = inner.written_after(delta_floor);
        assert_eq!(kinds(&changes), [(1, true)]);
        let reuse = encode_files(changes, FILE_BYTES_MAX, usize::MAX);

        assert_eq!(ids(&inner), [0, 1, 2, 3]);
        assert_eq!(inner.items[1].name.as_ref(), "reborn");
        assert_eq!(
            folded(reuse.iter().chain(&delta).chain(&base)),
            snapshot_items(&inner)
        );
    }

    #[test]
    fn given_no_change_when_asking_for_a_file_should_have_none() {
        let mut encoder = SegmentEncoder::new(Vec::new(), FILE_BYTES_MAX);
        let mut chunk = Vec::new();

        assert!(!encoder.has_file());
        assert_eq!(
            refusal(encoder.fill(&mut chunk, usize::MAX)),
            "no segment file remains to encode"
        );
        assert_eq!(chunk, b"");
    }

    #[test]
    fn given_only_removed_streams_when_encoding_should_write_one_file_without_records() {
        let mut inner = populated_catalog();
        let base = encode_files(every_stream(&inner), FILE_BYTES_MAX, usize::MAX);
        let floor = inner.apply_context.metadata_op;
        delete_stream(&mut inner, 0);
        delete_stream(&mut inner, 1);

        let changes = inner.written_after(floor);
        assert_eq!(kinds(&changes), [(0, false), (1, false)]);
        let files = encode_files(changes, FILE_BYTES_MAX, usize::MAX);

        assert_eq!(files, [payload(&[], &index_of(&[(0, 0), (1, 0)]))]);
        assert_eq!(StreamsSnapshot::from(inner.capture()).items.len(), 1);
        assert_eq!(folded(files.iter().chain(&base)), snapshot_items(&inner));
    }

    #[test]
    fn given_a_payload_that_its_parts_do_not_fill_when_reading_its_entries_should_refuse() {
        const RECORDS: [u8; 5] = [NIL_MARKER; 5];
        let index = index_of(&[(0, 5)]);
        let refused = [
            (
                vec![0; INDEX_LEN_BYTES - 1],
                "a segment is shorter than its index length",
            ),
            (
                [index.as_slice(), &(index.len() as u64 + 1).to_le_bytes()].concat(),
                "the index of a segment is longer than the segment",
            ),
            (
                [index.as_slice(), &u64::MAX.to_le_bytes()].concat(),
                "the index of a segment is longer than the segment",
            ),
            (
                payload(&RECORDS, &index_of(&[(0, 6)])),
                "the index of a segment covers more than its records",
            ),
            // A sum that wraps gives the 5 bytes of the records.
            (
                payload(&RECORDS, &index_of(&[(0, u64::MAX), (1, 6)])),
                "the index of a segment covers more than its records",
            ),
            (
                payload(&RECORDS, &index_of(&[(0, 4)])),
                "the index of a segment covers less than its records",
            ),
            (
                payload(&RECORDS, &[index.as_slice(), &[NIL_MARKER]].concat()),
                "bytes follow the index of a segment",
            ),
        ];

        assert_eq!(
            segment_entries(&payload(&RECORDS, &index)).unwrap().len(),
            1
        );
        for (payload, reason) in &refused {
            assert_eq!(refusal(segment_entries(payload)), *reason);
        }
        assert_decode_error(
            segment_entries(&payload(&RECORDS, &index[..index.len() - 1])),
            "a cut index",
        );
        assert_decode_error(
            segment_entries(&payload(&RECORDS, &[RESERVED_MARKER])),
            "an index that is no msgpack",
        );
        assert_decode_error(
            segment_entries(&payload(&RECORDS, &rmp_serde::to_vec("index").unwrap())),
            "an index that is no array",
        );
    }

    #[test]
    fn given_a_stream_twice_in_one_segment_when_folding_should_refuse() {
        let twice = payload(&[], &index_of(&[(3, 0), (3, 0)]));

        assert_eq!(
            refusal(SegmentFold::default().add(&twice)),
            "a segment holds a stream twice"
        );
        let mut fold = SegmentFold::default();
        fold.add(&payload(&[], &index_of(&[(3, 0)]))).unwrap();
        assert_eq!(
            refusal(fold.add(&twice)),
            "a segment holds a stream twice",
            "a newer segment that holds the stream must not hide the fault"
        );
    }

    #[test]
    fn given_a_record_that_is_not_the_stream_of_its_entry_when_folding_should_refuse() {
        const KEY: usize = 5;
        let (_, record) = orders_record(KEY);
        let fold = |segment: &[u8]| SegmentFold::default().add(segment);

        fold(&one_record(KEY, &record)).unwrap();
        assert_eq!(
            refusal(fold(&one_record(KEY + 1, &record))),
            "a record of a segment holds the key of another stream"
        );
        assert_eq!(*record.last().unwrap(), NIL_MARKER);
        assert_eq!(
            refusal(fold(&one_record(
                KEY,
                &[record.as_slice(), &[NIL_MARKER]].concat()
            ))),
            "bytes follow a record of a segment"
        );
        assert_decode_error(
            fold(&one_record(KEY, &record[..record.len() - 1])),
            "a cut record",
        );
        assert_decode_error(
            fold(&one_record(KEY, &[RESERVED_MARKER; 3])),
            "a record that is no msgpack",
        );
    }

    #[test]
    fn given_a_stream_of_a_newer_segment_when_folding_an_older_one_should_not_decode_its_record() {
        const KEY: usize = 5;
        let (orders, record) = orders_record(KEY);
        let mut fold = SegmentFold::default();
        fold.add(&one_record(KEY, &record)).unwrap();

        fold.add(&one_record(KEY, &[RESERVED_MARKER; 3])).unwrap();

        assert_eq!(
            rmp_serde::to_vec(&fold.finish()).unwrap(),
            rmp_serde::to_vec(&[(KEY, orders)]).unwrap()
        );
    }

    #[test]
    fn given_lists_of_runs_when_choosing_the_inputs_of_a_merge_should_take_the_newest_runs_within_the_ratio()
     {
        /// The file lengths of each run, oldest first.
        type Runs<'a> = &'a [&'a [u64]];
        let cases: &[(&str, Runs, Option<usize>)] = &[
            ("an empty list", &[], None),
            ("one run", &[&[100]], None),
            ("one run of several files", &[&[100, 50, 30]], None),
            ("two equal runs", &[&[100], &[100]], Some(0)),
            (
                "a base over deltas below half of it",
                &[&[1_000], &[100], &[100], &[100]],
                Some(1),
            ),
            (
                "a base over deltas of half of it",
                &[&[1_000], &[200], &[150], &[150]],
                Some(0),
            ),
            (
                "a base over a delta of half of it",
                &[&[1_000], &[500]],
                Some(0),
            ),
            (
                "a base over a delta one byte short",
                &[&[1_000], &[499]],
                None,
            ),
            (
                "a chain that pulls in every run",
                &[&[8], &[4], &[2], &[1], &[1]],
                Some(0),
            ),
            (
                "the files of one run as one run",
                &[&[100], &[10, 10]],
                None,
            ),
            (
                "the same files as two runs",
                &[&[100], &[10], &[10]],
                Some(1),
            ),
            (
                "a large run in the middle",
                &[&[10], &[1_000], &[100], &[100]],
                Some(2),
            ),
            (
                "lengths that overflow a sum",
                &[&[u64::MAX], &[u64::MAX, u64::MAX]],
                Some(0),
            ),
            (
                "the largest length over a small one",
                &[&[u64::MAX], &[1]],
                None,
            ),
        ];

        for (case, runs, first_input) in cases {
            let mut segments = Vec::new();
            for files in *runs {
                let run = segments.len() as u64;
                for &len in *files {
                    let id = segments.len() as u64;
                    segments.push(SegmentRef {
                        id,
                        run,
                        len,
                        checksum: 0,
                    });
                }
            }
            assert_eq!(first_merge_input(&segments), *first_input, "{case}");
        }
    }

    #[test]
    fn given_entries_at_and_above_the_ratio_to_the_streams_when_asking_for_every_file_should_take_them_only_above_it()
     {
        const STREAMS: usize = 10;
        let at_the_ratio = SegmentCounts {
            entries: FULL_MERGE_ENTRY_RATIO * STREAMS,
            streams: STREAMS,
        };
        let above_the_ratio = SegmentCounts {
            entries: at_the_ratio.entries + 1,
            ..at_the_ratio
        };
        let no_stream = SegmentCounts {
            entries: 1,
            streams: 0,
        };

        assert!(!at_the_ratio.merge_takes_every_file());
        assert!(above_the_ratio.merge_takes_every_file());
        assert!(
            no_stream.merge_takes_every_file(),
            "an entry of no stream is dead"
        );
        assert!(
            !SegmentCounts::default().merge_takes_every_file(),
            "no file holds no entry"
        );
    }

    #[test]
    fn given_a_stream_in_three_inputs_when_merging_over_a_base_should_keep_its_newest_record_once()
    {
        let mut inner = populated_catalog();
        let mut list = encode_files(every_stream(&inner), FILE_BYTES_MAX, usize::MAX);
        let start = list.len();
        let mut floor = inner.apply_context.metadata_op;
        for name in ["first", "second", "third"] {
            create_topic(&mut inner, 0, name, 1);
            list.extend(checkpoint(&inner, &mut floor));
        }
        let held: Vec<usize> = entries_of(&list[start..])
            .iter()
            .map(|(stream_id, _)| *stream_id)
            .collect();
        assert_eq!(held, [0, 0, 0]);
        assert_eq!(folded(list.iter().rev()), snapshot_items(&inner));

        let (outputs, counts) = merged(&list, start, FILE_BYTES_MAX, KEEPS_REMOVED);

        assert_eq!(entries_of(&outputs), [(0, record_of(&inner, 0))]);
        assert_eq!(
            counts,
            MergeCounts {
                kept: 1,
                dropped: 2
            }
        );
    }

    #[test]
    fn given_a_removed_stream_with_a_record_in_the_base_when_merging_should_keep_the_removed_entry()
    {
        let mut inner = populated_catalog();
        let mut list = encode_files(every_stream(&inner), FILE_BYTES_MAX, usize::MAX);
        let start = list.len();
        let mut floor = inner.apply_context.metadata_op;
        create_topic(&mut inner, 1, "more", 1);
        list.extend(checkpoint(&inner, &mut floor));
        delete_stream(&mut inner, 1);
        list.extend(checkpoint(&inner, &mut floor));
        assert_eq!(folded(list.iter().rev()), snapshot_items(&inner));

        let (outputs, _) = merged(&list, start, FILE_BYTES_MAX, KEEPS_REMOVED);

        assert_eq!(entries_of(&outputs), [(1, Vec::new())]);
    }

    #[test]
    fn given_a_removed_stream_whose_id_is_taken_again_when_merging_should_keep_the_new_stream() {
        let mut inner = populated_catalog();
        let mut list = encode_files(every_stream(&inner), FILE_BYTES_MAX, usize::MAX);
        let start = list.len();
        let mut floor = inner.apply_context.metadata_op;
        delete_stream(&mut inner, 1);
        list.extend(checkpoint(&inner, &mut floor));
        create_stream(&mut inner, "reborn");
        list.extend(checkpoint(&inner, &mut floor));
        assert_eq!(inner.items[1].name.as_ref(), "reborn");
        assert_eq!(folded(list.iter().rev()), snapshot_items(&inner));

        let (outputs, _) = merged(&list, start, FILE_BYTES_MAX, KEEPS_REMOVED);

        assert_eq!(entries_of(&outputs), [(1, record_of(&inner, 1))]);
    }

    #[test]
    fn given_a_stream_removed_in_a_newer_input_when_merging_should_write_no_record_of_it() {
        const SHORT_LIVED: u32 = 3;
        let mut inner = populated_catalog();
        let mut list = encode_files(every_stream(&inner), FILE_BYTES_MAX, usize::MAX);
        let start = list.len();
        let mut floor = inner.apply_context.metadata_op;
        create_stream(&mut inner, "short-lived");
        list.extend(checkpoint(&inner, &mut floor));
        delete_stream(&mut inner, SHORT_LIVED);
        list.extend(checkpoint(&inner, &mut floor));
        assert_eq!(folded(list.iter().rev()), snapshot_items(&inner));

        let (outputs, _) = merged(&list, start, FILE_BYTES_MAX, KEEPS_REMOVED);

        assert_eq!(entries_of(&outputs), [(SHORT_LIVED as usize, Vec::new())]);
    }

    #[test]
    fn given_the_oldest_file_as_an_input_when_merging_should_write_only_the_streams_that_remain() {
        let mut inner = populated_catalog();
        let mut list = encode_files(every_stream(&inner), FILE_BYTES_MAX, usize::MAX);
        let mut floor = inner.apply_context.metadata_op;
        delete_stream(&mut inner, 0);
        create_topic(&mut inner, 1, "more", 1);
        list.extend(checkpoint(&inner, &mut floor));
        create_stream(&mut inner, "reborn");
        delete_stream(&mut inner, 1);
        list.extend(checkpoint(&inner, &mut floor));
        assert_eq!(folded(list.iter().rev()), snapshot_items(&inner));

        let (outputs, counts) = merged(&list, 0, FILE_BYTES_MAX, DROPS_REMOVED);

        let mut written: Vec<usize> = entries_of(&outputs)
            .iter()
            .map(|(stream_id, _)| *stream_id)
            .collect();
        written.sort_unstable();
        let remaining: Vec<usize> = inner.items.iter().map(|(stream_id, _)| stream_id).collect();
        assert_eq!(remaining, [0, 2]);
        assert_eq!(written, remaining);
        assert!(counts.dropped > 0);
    }

    #[test]
    fn given_a_small_file_limit_when_merging_should_end_each_output_at_a_record_border() {
        const OUTPUTS_MIN: usize = 3;
        let mut inner = catalog();
        let mut list = encode_files(every_stream(&inner), FILE_BYTES_MAX, usize::MAX);
        let mut floor = inner.apply_context.metadata_op;
        for stream_id in [3, 5, 7] {
            create_topic(&mut inner, stream_id, "more", 1);
        }
        delete_stream(&mut inner, 4);
        list.extend(checkpoint(&inner, &mut floor));
        let record_bytes: usize = StreamsSnapshot::from(inner.capture())
            .items
            .iter()
            .map(|entry| rmp_serde::to_vec(entry).unwrap().len())
            .sum();
        let file_bytes_max = (record_bytes / (OUTPUTS_MIN + 1)) as u64;

        for keeps_removed in [KEEPS_REMOVED, DROPS_REMOVED] {
            let (outputs, _) = merged(&list, 0, file_bytes_max, keeps_removed);

            assert!(outputs.len() >= OUTPUTS_MIN, "{} outputs", outputs.len());
            assert!(
                outputs
                    .iter()
                    .any(|output| segment_entries(output).unwrap().len() > 1),
                "no output holds two entries"
            );
        }
    }

    #[test]
    fn given_inputs_whose_every_entry_is_dropped_when_merging_should_give_no_output() {
        let mut inner = StreamsInner::new();
        let mut floor = inner.apply_context.metadata_op;
        create_stream(&mut inner, "short-lived");
        let mut list = checkpoint(&inner, &mut floor);
        delete_stream(&mut inner, 0);
        list.extend(checkpoint(&inner, &mut floor));
        assert_eq!(list.len(), 2);

        let (outputs, counts) = merged(&list, 0, FILE_BYTES_MAX, DROPS_REMOVED);

        assert_eq!(outputs, Vec::<Vec<u8>>::new());
        assert_eq!(
            counts,
            MergeCounts {
                kept: 0,
                dropped: 2
            }
        );
    }

    /// An input is read whole before it changes the merge. So a refused input
    /// leaves no record in the open output and marks no stream as held.
    #[test]
    fn given_a_damaged_input_when_merging_should_refuse_it_and_hand_out_nothing_of_it() {
        const KEY: usize = 5;
        let (_, record) = orders_record(KEY);
        let record_len = record.len() as u64;
        let index = index_of(&[(KEY, record_len)]);
        let damaged = [
            ("a cut index", payload(&record, &index[..index.len() - 1])),
            (
                "a stream twice",
                payload(
                    &record,
                    &index_of(&[(KEY, record_len), (KEY, REMOVED_RECORD_LEN)]),
                ),
            ),
        ];
        let good = one_record(KEY, &record);

        for (damage, input) in damaged {
            let mut merge = SegmentMerge::new(FILE_BYTES_MAX, KEEPS_REMOVED);

            match (merge.add(&input), segment_entries(&input)) {
                (
                    Err(SnapshotError::InvalidState(by_merge)),
                    Err(SnapshotError::InvalidState(by_read)),
                ) => {
                    assert_eq!(by_merge, by_read, "{damage}");
                }
                (Err(SnapshotError::Deserialize(_)), Err(SnapshotError::Deserialize(_))) => {}
                (by_merge, by_read) => {
                    panic!("{damage}: the merge gave {by_merge:?}, the read {by_read:?}")
                }
            }

            assert_eq!(merge.add(&good).unwrap(), Vec::<Vec<u8>>::new(), "{damage}");
            let (last, counts) = merge.finish().unwrap();
            assert_eq!(last, Some(good.clone()), "{damage}");
            assert_eq!(
                counts,
                MergeCounts {
                    kept: 1,
                    dropped: 0
                },
                "{damage}"
            );
        }
    }

    #[test]
    fn given_a_stream_id_that_no_stream_can_hold_when_merging_should_refuse_the_input() {
        let removed = |stream_id| payload(&[], &index_of(&[(stream_id, REMOVED_RECORD_LEN)]));
        let mut merge = SegmentMerge::new(FILE_BYTES_MAX, KEEPS_REMOVED);

        for stream_id in [MAX_STREAMS, usize::MAX] {
            assert_eq!(
                refusal(merge.add(&removed(stream_id))),
                "a segment holds a stream id past the stream limit",
                "stream {stream_id}"
            );
        }
        let highest = removed(MAX_STREAMS - 1);
        assert_eq!(merge.add(&highest).unwrap(), Vec::<Vec<u8>>::new());
        assert_eq!(merge.finish().unwrap().0, Some(highest));
    }
}
