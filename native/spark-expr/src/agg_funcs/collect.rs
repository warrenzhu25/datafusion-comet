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

//! Spark `collect_list` / `collect_set`, wrapping `datafusion_spark`'s implementations with a
//! `GroupsAccumulator` so grouped aggregation does not go through DataFusion's
//! `GroupsAccumulatorAdapter`.
//!
//! The adapter keeps one boxed `Accumulator` per group and slices every input batch into a
//! per-group `update_batch` call, which dominates the runtime once a query groups by a
//! high-cardinality key. See <https://github.com/apache/datafusion-comet/issues/5797>.

use arrow::array::{
    new_empty_array, Array, ArrayRef, AsArray, BooleanArray, ListArray, UInt32Array,
};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::compute::{cast, concat, interleave, take};
use arrow::datatypes::{DataType, Field, FieldRef};
use arrow::row::{RowConverter, SortField};
use datafusion::common::{internal_err, DataFusionError, Result as DFResult, ScalarValue};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{
    Accumulator, AggregateUDFImpl, EmitTo, GroupsAccumulator, Signature,
};
use datafusion_spark::function::aggregate::collect::{SparkCollectList, SparkCollectSet};
use std::collections::VecDeque;
use std::mem::{size_of, take as take_field};
use std::ops::Range;
use std::sync::Arc;
use twox_hash::XxHash64;

/// Spark's `collect_list`.
///
/// Everything except grouped aggregation is delegated to [`SparkCollectList`]; this type only
/// adds the [`CollectListGroupsAccumulator`].
#[derive(Debug, PartialEq, Eq, Hash, Default)]
pub struct CometCollectList {
    inner: SparkCollectList,
}

impl CometCollectList {
    pub fn new() -> Self {
        Self::default()
    }
}

impl AggregateUDFImpl for CometCollectList {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn signature(&self) -> &Signature {
        self.inner.signature()
    }

    fn return_type(&self, arg_types: &[DataType]) -> DFResult<DataType> {
        self.inner.return_type(arg_types)
    }

    fn state_fields(&self, args: StateFieldsArgs) -> DFResult<Vec<FieldRef>> {
        self.inner.state_fields(args)
    }

    fn accumulator(&self, acc_args: AccumulatorArgs) -> DFResult<Box<dyn Accumulator>> {
        self.inner.accumulator(acc_args)
    }

    fn default_value(&self, data_type: &DataType) -> DFResult<ScalarValue> {
        self.inner.default_value(data_type)
    }

    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool {
        !args.is_distinct && args.order_bys.is_empty()
    }

    fn create_groups_accumulator(
        &self,
        args: AccumulatorArgs,
    ) -> DFResult<Box<dyn GroupsAccumulator>> {
        Ok(Box::new(CollectListGroupsAccumulator::new(
            args.expr_fields[0].data_type().clone(),
        )))
    }
}

/// Spark's `collect_set`.
///
/// Everything except grouped aggregation is delegated to [`SparkCollectSet`].
#[derive(Debug, PartialEq, Eq, Hash, Default)]
pub struct CometCollectSet {
    inner: SparkCollectSet,
}

impl CometCollectSet {
    pub fn new() -> Self {
        Self::default()
    }
}

impl AggregateUDFImpl for CometCollectSet {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn signature(&self) -> &Signature {
        self.inner.signature()
    }

    fn return_type(&self, arg_types: &[DataType]) -> DFResult<DataType> {
        self.inner.return_type(arg_types)
    }

    fn state_fields(&self, args: StateFieldsArgs) -> DFResult<Vec<FieldRef>> {
        self.inner.state_fields(args)
    }

    fn accumulator(&self, acc_args: AccumulatorArgs) -> DFResult<Box<dyn Accumulator>> {
        self.inner.accumulator(acc_args)
    }

    fn default_value(&self, data_type: &DataType) -> DFResult<ScalarValue> {
        self.inner.default_value(data_type)
    }

    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool {
        !args.is_distinct && args.order_bys.is_empty()
    }

    fn create_groups_accumulator(
        &self,
        args: AccumulatorArgs,
    ) -> DFResult<Box<dyn GroupsAccumulator>> {
        Ok(Box::new(CollectSetGroupsAccumulator::try_new(
            args.expr_fields[0].data_type().clone(),
        )?))
    }
}

/// Casts `array` to `datatype` when the two have drifted apart, which a dictionary-encoded input
/// or nested field nullability surviving a shuffle round trip can both cause. The cast is
/// metadata-only when only nullability differs.
fn coerce(array: &ArrayRef, datatype: &DataType) -> DFResult<ArrayRef> {
    if array.data_type() == datatype {
        Ok(Arc::clone(array))
    } else {
        Ok(cast(array.as_ref(), datatype)?)
    }
}

/// The list field a `collect_list` / `collect_set` state or result is built from. Spark's element
/// type is always nullable, and the group's own list entry is never null.
fn list_field(element_type: &DataType) -> FieldRef {
    Arc::new(Field::new_list_field(element_type.clone(), true))
}

/// `GroupsAccumulator` for Spark's `collect_list`.
/// Sentinel index for the end of a per-group intrusive linked list.
const NO_NODE: u32 = u32::MAX;

/// Head and tail indices into a flat node/entry table for one group.
#[derive(Debug, Clone, Copy)]
struct GroupList {
    head: u32,
    tail: u32,
}

impl GroupList {
    const EMPTY: Self = Self {
        head: NO_NODE,
        tail: NO_NODE,
    };
}

/// A run of consecutive rows of one batch that all belong to one group, linked into
/// that group's [`GroupList`].
#[derive(Debug, Clone, Copy)]
struct RangeNode {
    batch_idx: u32,
    start: u32,
    len: u32,
    next: u32,
}

impl RangeNode {
    fn end(&self) -> u32 {
        self.start + self.len
    }
}

#[derive(Debug)]
struct RetainedBatch {
    array: ArrayRef,
    live_rows: usize,
}

/// Below this many rows per range, gathering with `interleave` beats slicing and concatenating.
/// Scattered single rows (a high-cardinality `update_batch`) sit at 1 range per row; merging
/// partial states back together sits at one range per group per batch, which is far longer.
const CONCAT_MIN_RANGE_LEN: usize = 4;

/// Minimum dead node / entry count before amortized compaction triggers on `EmitTo::First`.
const COMPACT_MIN_NODES: usize = 64;

/// Minimum dead arena bytes before amortized compaction triggers in `collect_set`.
const COMPACT_MIN_ARENA_BYTES: usize = 1024;

/// `GroupsAccumulator` for Spark's `collect_list`.
///
/// Input arrays are retained rather than copied per group, with per-group intrusive linked lists
/// of `(batch, row range)` nodes in insertion order. `evaluate(EmitTo::First(n))` walks only the
/// emitted groups' nodes in O(emitted) time, dropping batches whose live row count hits zero and
/// running amortized compaction once dead rows or nodes reach half the retained state.
#[derive(Debug)]
struct CollectListGroupsAccumulator {
    /// The element type as declared by the plan.
    datatype: DataType,
    /// Source arrays: input arrays from `update_batch`, list values arrays from `merge_batch`.
    /// Entries become `None` as soon as all their rows have been emitted.
    batches: Vec<Option<RetainedBatch>>,
    /// Per-group range nodes, linked in insertion order via `RangeNode::next`.
    nodes: Vec<RangeNode>,
    /// Per-group heads/tails, indexed by current group id `0..groups.len()`.
    groups: VecDeque<GroupList>,
    /// Running total of `get_array_memory_size()` for all live (`Some`) batches.
    retained_bytes: usize,
    /// Total rows across all live (`Some`) batches (including emitted rows still pinned).
    pinned_rows: usize,
    /// Total unemitted rows across all remaining groups.
    live_rows: usize,
    /// Total unemitted range nodes across all remaining groups.
    live_nodes: usize,
}

impl CollectListGroupsAccumulator {
    fn new(datatype: DataType) -> Self {
        Self {
            datatype,
            batches: Vec::new(),
            nodes: Vec::new(),
            groups: VecDeque::new(),
            retained_bytes: 0,
            pinned_rows: 0,
            live_rows: 0,
            live_nodes: 0,
        }
    }

    fn ensure_groups(&mut self, total_num_groups: usize) {
        if total_num_groups > self.groups.len() {
            self.groups.resize(total_num_groups, GroupList::EMPTY);
        }
    }

    /// Appends a range `(start..start+len)` of `batch_idx` to `group_idx`, coalescing with the
    /// group's tail range when it continues the same batch contiguously.
    fn push_range(&mut self, group_idx: usize, batch_idx: u32, start: u32, len: u32) {
        let group = &mut self.groups[group_idx];
        if group.tail != NO_NODE {
            let last = &mut self.nodes[group.tail as usize];
            if last.batch_idx == batch_idx && last.end() == start {
                last.len += len;
                return;
            }
        }
        let node_idx = self.nodes.len() as u32;
        self.nodes.push(RangeNode {
            batch_idx,
            start,
            len,
            next: NO_NODE,
        });
        if group.tail == NO_NODE {
            group.head = node_idx;
        } else {
            self.nodes[group.tail as usize].next = node_idx;
        }
        group.tail = node_idx;
        self.live_nodes += 1;
    }

    fn clear(&mut self) {
        // `size()` reports capacity rather than length, so release the buffers outright.
        self.batches = Vec::new();
        self.nodes = Vec::new();
        self.groups = VecDeque::new();
        self.retained_bytes = 0;
        self.pinned_rows = 0;
        self.live_rows = 0;
        self.live_nodes = 0;
    }

    fn needs_compact(&self) -> bool {
        self.pinned_rows >= self.live_rows.saturating_mul(2).max(COMPACT_MIN_NODES)
            || self.nodes.len() >= self.live_nodes.saturating_mul(2).max(COMPACT_MIN_NODES)
    }

    /// Reclaims dead nodes and compacts partially emitted batches so pinned memory stays bounded
    /// while keeping repeated `EmitTo::First` calls O(N) amortized.
    fn compact(&mut self) -> DFResult<()> {
        enum BatchAction {
            Drop,
            Keep { new_idx: u32 },
            Compact { new_idx: u32, rows: Vec<u32> },
        }

        let old_batches = take_field(&mut self.batches);
        let old_nodes = take_field(&mut self.nodes);
        let mut new_batches: Vec<Option<RetainedBatch>> = Vec::new();
        let mut actions: Vec<BatchAction> = Vec::with_capacity(old_batches.len());
        let mut retained_bytes = 0usize;
        let mut pinned_rows = 0usize;

        for batch in &old_batches {
            match batch {
                Some(rb) if rb.live_rows == rb.array.len() && rb.live_rows > 0 => {
                    let new_idx = new_batches.len() as u32;
                    retained_bytes += rb.array.get_array_memory_size();
                    pinned_rows += rb.array.len();
                    new_batches.push(Some(RetainedBatch {
                        array: Arc::clone(&rb.array),
                        live_rows: rb.live_rows,
                    }));
                    actions.push(BatchAction::Keep { new_idx });
                }
                Some(rb) if rb.live_rows > 0 => {
                    let new_idx = new_batches.len() as u32;
                    new_batches.push(None);
                    actions.push(BatchAction::Compact {
                        new_idx,
                        rows: Vec::with_capacity(rb.live_rows),
                    });
                }
                _ => actions.push(BatchAction::Drop),
            }
        }

        let mut new_nodes: Vec<RangeNode> = Vec::with_capacity(self.live_nodes);
        for group in &mut self.groups {
            let mut cur = group.head;
            let mut new_head = NO_NODE;
            let mut new_tail = NO_NODE;
            while cur != NO_NODE {
                let node = old_nodes[cur as usize];
                cur = node.next;
                let (new_batch_idx, new_start) = match &mut actions[node.batch_idx as usize] {
                    BatchAction::Keep { new_idx } => (*new_idx, node.start),
                    BatchAction::Compact { new_idx, rows } => {
                        let start = rows.len() as u32;
                        rows.extend(node.start..node.end());
                        (*new_idx, start)
                    }
                    BatchAction::Drop => unreachable!("live group references dropped batch"),
                };
                let new_node_idx = new_nodes.len() as u32;
                new_nodes.push(RangeNode {
                    batch_idx: new_batch_idx,
                    start: new_start,
                    len: node.len,
                    next: NO_NODE,
                });
                if new_tail == NO_NODE {
                    new_head = new_node_idx;
                } else {
                    new_nodes[new_tail as usize].next = new_node_idx;
                }
                new_tail = new_node_idx;
            }
            group.head = new_head;
            group.tail = new_tail;
        }

        for (old_batch, action) in old_batches.into_iter().zip(actions) {
            if let (Some(rb), BatchAction::Compact { new_idx, rows }) = (old_batch, action) {
                let compacted = take(rb.array.as_ref(), &UInt32Array::from(rows), None)?;
                retained_bytes += compacted.get_array_memory_size();
                pinned_rows += compacted.len();
                new_batches[new_idx as usize] = Some(RetainedBatch {
                    live_rows: compacted.len(),
                    array: compacted,
                });
            }
        }

        self.batches = new_batches;
        self.nodes = new_nodes;
        self.retained_bytes = retained_bytes;
        self.pinned_rows = pinned_rows;
        self.live_nodes = self.nodes.len();
        Ok(())
    }
}

impl GroupsAccumulator for CollectListGroupsAccumulator {
    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        opt_filter: Option<&BooleanArray>,
        total_num_groups: usize,
    ) -> DFResult<()> {
        self.ensure_groups(total_num_groups);
        let input = coerce(&values[0], &self.datatype)?;
        // Spark's collect_list drops null inputs.
        let nulls = input.logical_nulls();
        let batch_idx = self.batches.len() as u32;
        let mut added_rows = 0usize;
        for (row_idx, &group_idx) in group_indices.iter().enumerate() {
            if let Some(filter) = opt_filter {
                if filter.is_null(row_idx) || !filter.value(row_idx) {
                    continue;
                }
            }
            if nulls.as_ref().is_some_and(|n| n.is_null(row_idx)) {
                continue;
            }
            self.push_range(group_idx, batch_idx, row_idx as u32, 1);
            added_rows += 1;
        }
        if added_rows > 0 {
            self.retained_bytes += input.get_array_memory_size();
            self.pinned_rows += input.len();
            self.live_rows += added_rows;
            self.batches.push(Some(RetainedBatch {
                array: input,
                live_rows: added_rows,
            }));
        }
        Ok(())
    }

    fn merge_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        total_num_groups: usize,
    ) -> DFResult<()> {
        self.ensure_groups(total_num_groups);
        let Some(lists) = values[0].as_list_opt::<i32>() else {
            return internal_err!(
                "collect_list expected a List state, got {:?}",
                values[0].data_type()
            );
        };
        let elements = coerce(lists.values(), &self.datatype)?;
        let offsets = lists.offsets();
        let batch_idx = self.batches.len() as u32;
        let mut added_rows = 0usize;
        for (row_idx, &group_idx) in group_indices.iter().enumerate() {
            let (start, end) = (offsets[row_idx], offsets[row_idx + 1]);
            if lists.is_null(row_idx) || end == start {
                continue;
            }
            let len = (end - start) as u32;
            self.push_range(group_idx, batch_idx, start as u32, len);
            added_rows += len as usize;
        }
        if added_rows > 0 {
            self.retained_bytes += elements.get_array_memory_size();
            self.pinned_rows += elements.len();
            self.live_rows += added_rows;
            self.batches.push(Some(RetainedBatch {
                array: elements,
                live_rows: added_rows,
            }));
        }
        Ok(())
    }

    fn evaluate(&mut self, emit_to: EmitTo) -> DFResult<ArrayRef> {
        let emit_groups = match emit_to {
            EmitTo::All => self.groups.len(),
            EmitTo::First(n) => n,
        };

        // Walk only the emitted groups' linked lists, which are already in group order.
        let mut row_counts = Vec::with_capacity(emit_groups);
        let mut num_ranges = 0usize;
        let mut num_rows = 0usize;
        for group in self.groups.iter().take(emit_groups) {
            let mut group_rows = 0usize;
            let mut cur = group.head;
            while cur != NO_NODE {
                let node = self.nodes[cur as usize];
                group_rows += node.len as usize;
                num_ranges += 1;
                cur = node.next;
            }
            num_rows += group_rows;
            row_counts.push(group_rows);
        }
        if num_rows > i32::MAX as usize {
            return Err(arrow::error::ArrowError::OffsetOverflowError(num_rows).into());
        }
        let offsets = OffsetBuffer::<i32>::from_lengths(row_counts);

        let values = if num_rows == 0 {
            new_empty_array(&self.datatype)
        } else if num_rows >= num_ranges * CONCAT_MIN_RANGE_LEN {
            // Long runs: slice each range directly in group order and concatenate.
            let mut slices: Vec<ArrayRef> = Vec::with_capacity(num_ranges);
            for group in self.groups.iter().take(emit_groups) {
                let mut cur = group.head;
                while cur != NO_NODE {
                    let node = self.nodes[cur as usize];
                    let batch = self.batches[node.batch_idx as usize]
                        .as_ref()
                        .expect("live batch must exist for unemitted range");
                    slices.push(batch.array.slice(node.start as usize, node.len as usize));
                    cur = node.next;
                }
            }
            let slice_refs: Vec<&dyn Array> = slices.iter().map(|s| s.as_ref()).collect();
            concat(&slice_refs)?
        } else {
            // Scattered rows: gather all indices in one `interleave` call.
            let mut indices = Vec::with_capacity(num_rows);
            for group in self.groups.iter().take(emit_groups) {
                let mut cur = group.head;
                while cur != NO_NODE {
                    let node = self.nodes[cur as usize];
                    let b = node.batch_idx as usize;
                    for row in node.start..node.end() {
                        indices.push((b, row as usize));
                    }
                    cur = node.next;
                }
            }
            let empty = new_empty_array(&self.datatype);
            let sources: Vec<&dyn Array> = self
                .batches
                .iter()
                .map(|b| b.as_ref().map_or(empty.as_ref(), |rb| rb.array.as_ref()))
                .collect();
            interleave(&sources, &indices)?
        };

        if matches!(emit_to, EmitTo::All) || emit_groups == self.groups.len() {
            self.clear();
        } else {
            for group in self.groups.drain(..emit_groups) {
                let mut cur = group.head;
                while cur != NO_NODE {
                    let node = self.nodes[cur as usize];
                    let slot = &mut self.batches[node.batch_idx as usize];
                    if let Some(rb) = slot {
                        rb.live_rows -= node.len as usize;
                        if rb.live_rows == 0 {
                            self.retained_bytes -= rb.array.get_array_memory_size();
                            self.pinned_rows -= rb.array.len();
                            *slot = None;
                        }
                    }
                    cur = node.next;
                }
            }
            self.live_rows -= num_rows;
            self.live_nodes -= num_ranges;
            if self.needs_compact() {
                self.compact()?;
            }
        }

        // A group that collected nothing gets an empty list, not a null one, matching Spark.
        Ok(Arc::new(ListArray::new(
            list_field(&self.datatype),
            offsets,
            values,
            None,
        )))
    }

    fn state(&mut self, emit_to: EmitTo) -> DFResult<Vec<ArrayRef>> {
        Ok(vec![self.evaluate(emit_to)?])
    }

    fn convert_to_state(
        &self,
        values: &[ArrayRef],
        opt_filter: Option<&BooleanArray>,
    ) -> DFResult<Vec<ArrayRef>> {
        single_row_lists(&values[0], opt_filter, &self.datatype)
    }

    fn size(&self) -> usize {
        self.retained_bytes
            + self.batches.capacity() * size_of::<Option<RetainedBatch>>()
            + self.nodes.capacity() * size_of::<RangeNode>()
            + self.groups.capacity() * size_of::<GroupList>()
            + self.datatype.size()
    }
}

/// A `NullBuffer` that is null wherever `filter` does not select the row, so that a filtered row
/// can be represented as a null list entry. Mirrors DataFusion's `filter_to_nulls`, which lives
/// in `datafusion-functions-aggregate-common` and is not re-exported by the `datafusion` facade.
fn filter_to_nulls(filter: &BooleanArray) -> NullBuffer {
    let selected = match filter.nulls() {
        Some(nulls) => filter.values() & nulls.inner(),
        None => filter.values().clone(),
    };
    NullBuffer::new(selected)
}

/// Turns every row of `input` into its own single-element list, which is what
/// `GroupsAccumulator::convert_to_state` has to produce for both collect functions. Null and
/// filtered-out rows become null list entries, which `merge_batch` skips, so the input array
/// itself can back the lists without being copied.
fn single_row_lists(
    input: &ArrayRef,
    opt_filter: Option<&BooleanArray>,
    datatype: &DataType,
) -> DFResult<Vec<ArrayRef>> {
    let filter_nulls = opt_filter.map(filter_to_nulls);
    let nulls = NullBuffer::union(filter_nulls.as_ref(), input.logical_nulls().as_ref());
    Ok(vec![Arc::new(ListArray::new(
        list_field(datatype),
        OffsetBuffer::from_repeated_length(1, input.len()),
        Arc::clone(input),
        nulls,
    ))])
}

/// One distinct `(group, value)` pair. `start` and `len` address the value's row-encoded bytes
/// in [`CollectSetGroupsAccumulator::arena`], and `hash` is of those bytes alone, so it survives
/// the group renumbering [`CollectSetGroupsAccumulator::compact`] does.
///
/// `start` is 64-bit because the arena holds every group's bytes: a large execution-memory
/// budget can push it past 4 GiB while every group's own result, and the combined `List<i32>`
/// element count (plus the child array's bytes for string/binary elements), stay within `i32::MAX`
/// when emitted in chunks. `len` stays 32-bit and is range-checked on insert, which keeps the
/// struct at three machine words. Field order is chosen so the wider `start` costs nothing:
/// `size_of::<SetEntry>()` is pinned by [`tests::set_entry_stays_three_words`].
#[derive(Debug, Clone, Copy)]
struct SetEntry {
    hash: u64,
    start: u64,
    group: u32,
    len: u32,
}

/// Largest row-encoded value a [`SetEntry`] can address. A single Spark value cannot approach
/// this, but the conversion is checked rather than truncating.
const MAX_ENTRY_LEN: usize = u32::MAX as usize;

/// Narrows an encoded value's length to the 32 bits a [`SetEntry`] stores, erroring rather than
/// truncating a length whose low bits would address a shorter, wrong slice.
fn checked_entry_len(len: usize) -> DFResult<u32> {
    u32::try_from(len).map_err(|_| {
        DataFusionError::Execution(format!(
            "collect_set value of {len} encoded bytes exceeds the {MAX_ENTRY_LEN} byte limit"
        ))
    })
}

/// Byte range of `entry` within the arena, computed in 64-bit and widened once.
///
/// Split out from [`CollectSetGroupsAccumulator::entry_bytes`] so the arithmetic can be tested at
/// the 4 GiB boundary without allocating an arena that large.
#[inline]
fn entry_range(start: u64, len: u32) -> Range<usize> {
    let start = usize::try_from(start).expect("arena offset exceeds the address space");
    let end = start
        .checked_add(len as usize)
        .expect("arena entry end exceeds the address space");
    start..end
}

/// `GroupsAccumulator` for Spark's `collect_set`.
///
/// Values are kept row-encoded (`arrow::row`) in one shared arena, deduplicated on insert against
/// an open-addressed index keyed by `(group, encoded value)`. Encoding is what the per-group
/// `Accumulator` did as well, so which values count as duplicates is unchanged; what changes is
/// that a batch is encoded once for all of its groups instead of once per group, and that the
/// state is flat rather than one hash table plus one `IndexSet` per group.
#[derive(Debug)]
struct CollectSetGroupsAccumulator {
    /// The element type as declared by the plan.
    datatype: DataType,
    converter: RowConverter,
    /// Row-encoded bytes of every distinct `(group, value)` pair, in insertion order.
    arena: Vec<u8>,
    entries: Vec<SetEntry>,
    /// Next entry index in the same group's linked list (parallel to `entries` so `SetEntry`
    /// stays three words).
    next: Vec<u32>,
    /// Per-group heads/tails, indexed by current group id `0..groups.len()`.
    groups: VecDeque<GroupList>,
    index: RowIndex,
    /// Logical offset added to `0..groups.len()` to form the stable `SetEntry::group` id, so
    /// `EmitTo::First(n)` advances `group_offset` in O(1) without renumbering remaining entries.
    group_offset: u32,
    live_entries: usize,
    live_arena_bytes: usize,
}

impl CollectSetGroupsAccumulator {
    fn try_new(datatype: DataType) -> DFResult<Self> {
        let converter = RowConverter::new(vec![SortField::new(datatype.clone())])?;
        Ok(Self {
            datatype,
            converter,
            arena: Vec::new(),
            entries: Vec::new(),
            next: Vec::new(),
            groups: VecDeque::new(),
            index: RowIndex::default(),
            group_offset: 0,
            live_entries: 0,
            live_arena_bytes: 0,
        })
    }

    fn ensure_groups(&mut self, total_num_groups: usize) -> DFResult<()> {
        if self.group_offset as usize + total_num_groups > u32::MAX as usize {
            self.compact()?;
        }
        if total_num_groups > self.groups.len() {
            self.groups.resize(total_num_groups, GroupList::EMPTY);
        }
        Ok(())
    }

    /// Records `(group, encoded)` unless the group already holds that value. `hash` is of
    /// `encoded` alone, so a caller that already has it (`compact`) need not recompute it.
    fn insert(&mut self, group: u32, hash: u64, encoded: &[u8]) -> DFResult<()> {
        let len = checked_entry_len(encoded.len())?;
        if (group as usize) >= self.groups.len() {
            self.ensure_groups(group as usize + 1)?;
        }
        let internal_group = self.group_offset + group;
        let Self {
            arena,
            entries,
            next,
            groups,
            index,
            live_entries,
            live_arena_bytes,
            ..
        } = self;
        let key = key_hash(internal_group, hash);
        let Some(slot) = index.vacant_slot(key, |entry_idx| {
            let entry = &entries[entry_idx as usize];
            entry.group == internal_group
                && entry.hash == hash
                && &arena[entry_range(entry.start, entry.len)] == encoded
        }) else {
            return Ok(());
        };
        let entry_idx = entries.len() as u32;
        entries.push(SetEntry {
            hash,
            start: arena.len() as u64,
            group: internal_group,
            len,
        });
        next.push(NO_NODE);
        let group_list = &mut groups[group as usize];
        if group_list.tail == NO_NODE {
            group_list.head = entry_idx;
        } else {
            next[group_list.tail as usize] = entry_idx;
        }
        group_list.tail = entry_idx;
        arena.extend_from_slice(encoded);
        *live_entries += 1;
        *live_arena_bytes += encoded.len();
        index.fill(slot, entry_idx);
        if index.is_full(entries.len()) {
            index.grow(entries.iter().map(|e| key_hash(e.group, e.hash)));
        }
        Ok(())
    }

    fn entry_bytes(&self, entry: &SetEntry) -> &[u8] {
        &self.arena[entry_range(entry.start, entry.len)]
    }

    fn needs_compact(&self) -> bool {
        self.entries.len() >= self.live_entries.saturating_mul(2).max(COMPACT_MIN_NODES)
            || self.arena.len()
                >= self
                    .live_arena_bytes
                    .saturating_mul(2)
                    .max(COMPACT_MIN_ARENA_BYTES)
            || self.group_offset > u32::MAX / 2
    }

    /// Rebuilds the arena, entries, and hash index from only the remaining live groups,
    /// resetting `group_offset` to 0.
    fn compact(&mut self) -> DFResult<()> {
        let old_entries = take_field(&mut self.entries);
        let old_next = take_field(&mut self.next);
        let old_arena = take_field(&mut self.arena);
        let old_groups = take_field(&mut self.groups);
        let num_groups = old_groups.len();

        self.arena = Vec::with_capacity(self.live_arena_bytes);
        self.entries = Vec::with_capacity(self.live_entries);
        self.next = Vec::with_capacity(self.live_entries);
        self.groups = VecDeque::from(vec![GroupList::EMPTY; num_groups]);
        self.index = RowIndex::default();
        self.group_offset = 0;
        self.live_entries = 0;
        self.live_arena_bytes = 0;

        for (new_group, group) in old_groups.into_iter().enumerate() {
            let mut cur = group.head;
            while cur != NO_NODE {
                let entry = old_entries[cur as usize];
                let bytes = &old_arena[entry_range(entry.start, entry.len)];
                self.insert(new_group as u32, entry.hash, bytes)?;
                cur = old_next[cur as usize];
            }
        }
        Ok(())
    }

    fn clear(&mut self) {
        // `size()` reports capacity rather than length, so release the buffers outright.
        self.arena = Vec::new();
        self.entries = Vec::new();
        self.next = Vec::new();
        self.groups = VecDeque::new();
        self.index = RowIndex::default();
        self.group_offset = 0;
        self.live_entries = 0;
        self.live_arena_bytes = 0;
    }
}

impl GroupsAccumulator for CollectSetGroupsAccumulator {
    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        opt_filter: Option<&BooleanArray>,
        total_num_groups: usize,
    ) -> DFResult<()> {
        self.ensure_groups(total_num_groups)?;
        let input = coerce(&values[0], &self.datatype)?;
        let rows = self.converter.convert_columns(&[Arc::clone(&input)])?;
        // Spark's collect_set drops null inputs.
        let nulls = input.logical_nulls();
        for (row_idx, &group_idx) in group_indices.iter().enumerate() {
            if let Some(filter) = opt_filter {
                if filter.is_null(row_idx) || !filter.value(row_idx) {
                    continue;
                }
            }
            if nulls.as_ref().is_some_and(|n| n.is_null(row_idx)) {
                continue;
            }
            let row = rows.row(row_idx);
            self.insert(group_idx as u32, value_hash(row.as_ref()), row.as_ref())?;
        }
        Ok(())
    }

    fn merge_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        total_num_groups: usize,
    ) -> DFResult<()> {
        self.ensure_groups(total_num_groups)?;
        let Some(lists) = values[0].as_list_opt::<i32>() else {
            return internal_err!(
                "collect_set expected a List state, got {:?}",
                values[0].data_type()
            );
        };
        let elements = coerce(lists.values(), &self.datatype)?;
        let rows = self.converter.convert_columns(&[elements])?;
        let offsets = lists.offsets();
        for (row_idx, &group_idx) in group_indices.iter().enumerate() {
            if lists.is_null(row_idx) {
                continue;
            }
            for pos in offsets[row_idx] as usize..offsets[row_idx + 1] as usize {
                let row = rows.row(pos);
                self.insert(group_idx as u32, value_hash(row.as_ref()), row.as_ref())?;
            }
        }
        Ok(())
    }

    fn evaluate(&mut self, emit_to: EmitTo) -> DFResult<ArrayRef> {
        let emit_groups = match emit_to {
            EmitTo::All => self.groups.len(),
            EmitTo::First(n) => n,
        };

        // Walk only the emitted groups' linked lists, which are already in group order.
        let mut counts = Vec::with_capacity(emit_groups);
        let mut ordered = Vec::new();
        let mut emitted_bytes = 0usize;
        for group in self.groups.iter().take(emit_groups) {
            let mut count = 0usize;
            let mut cur = group.head;
            while cur != NO_NODE {
                ordered.push(cur);
                emitted_bytes += self.entries[cur as usize].len as usize;
                count += 1;
                cur = self.next[cur as usize];
            }
            counts.push(count);
        }
        if ordered.len() > i32::MAX as usize {
            return Err(arrow::error::ArrowError::OffsetOverflowError(ordered.len()).into());
        }
        let offsets = OffsetBuffer::<i32>::from_lengths(counts);

        let values = if ordered.is_empty() {
            new_empty_array(&self.datatype)
        } else {
            let parser = self.converter.parser();
            let decoded = super::convert_rows_checked(
                &self.converter,
                ordered
                    .iter()
                    .map(|&i| parser.parse(self.entry_bytes(&self.entries[i as usize]))),
            )?;
            // `RowConverter` always decodes to the physical type, so a dictionary element type
            // has to be restored.
            coerce(&decoded, &self.datatype)?
        };

        if matches!(emit_to, EmitTo::All) || emit_groups == self.groups.len() {
            self.clear();
        } else {
            self.groups.drain(..emit_groups);
            self.live_entries -= ordered.len();
            self.live_arena_bytes -= emitted_bytes;
            self.group_offset = self.group_offset.saturating_add(emit_groups as u32);
            if self.needs_compact() {
                self.compact()?;
            }
        }

        Ok(Arc::new(ListArray::new(
            list_field(&self.datatype),
            offsets,
            values,
            None,
        )))
    }

    fn state(&mut self, emit_to: EmitTo) -> DFResult<Vec<ArrayRef>> {
        Ok(vec![self.evaluate(emit_to)?])
    }

    fn convert_to_state(
        &self,
        values: &[ArrayRef],
        opt_filter: Option<&BooleanArray>,
    ) -> DFResult<Vec<ArrayRef>> {
        // A single-element list is trivially deduplicated; `merge_batch` does the real work.
        single_row_lists(&values[0], opt_filter, &self.datatype)
    }

    fn size(&self) -> usize {
        self.arena.capacity()
            + self.entries.capacity() * size_of::<SetEntry>()
            + self.next.capacity() * size_of::<u32>()
            + self.groups.capacity() * size_of::<GroupList>()
            + self.index.size()
            + self.datatype.size()
    }
}

/// Hash of a row-encoded value, independent of the group that holds it.
fn value_hash(encoded: &[u8]) -> u64 {
    XxHash64::oneshot(0, encoded)
}

/// Mixes a group index into a value hash. Keeping the two separate lets an entry's value hash be
/// reused when [`CollectSetGroupsAccumulator::compact`] renumbers its group.
fn key_hash(group: u32, value_hash: u64) -> u64 {
    value_hash ^ (group as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15)
}

/// Open-addressed index from a hash to an entry position in
/// [`CollectSetGroupsAccumulator::entries`], with linear probing and a load factor of 0.5.
///
/// Slots hold `entry index + 1` so that `0` means empty.
#[derive(Debug, Default)]
struct RowIndex {
    slots: Vec<u32>,
}

impl RowIndex {
    const INITIAL_SLOTS: usize = 1024;

    /// The slot `hash` belongs in, or `None` when `eq` matched an entry already indexed there.
    fn vacant_slot(&mut self, hash: u64, eq: impl Fn(u32) -> bool) -> Option<usize> {
        if self.slots.is_empty() {
            self.slots = vec![0; Self::INITIAL_SLOTS];
        }
        let mask = self.slots.len() - 1;
        let mut slot = hash as usize & mask;
        loop {
            match self.slots[slot] {
                0 => return Some(slot),
                v if eq(v - 1) => return None,
                _ => slot = (slot + 1) & mask,
            }
        }
    }

    fn fill(&mut self, slot: usize, entry_idx: u32) {
        self.slots[slot] = entry_idx + 1;
    }

    fn is_full(&self, num_entries: usize) -> bool {
        num_entries * 2 >= self.slots.len()
    }

    fn grow(&mut self, hashes: impl Iterator<Item = u64>) {
        let mask = self.slots.len() * 2 - 1;
        let mut slots = vec![0u32; mask + 1];
        for (entry_idx, hash) in hashes.enumerate() {
            let mut slot = hash as usize & mask;
            while slots[slot] != 0 {
                slot = (slot + 1) & mask;
            }
            slots[slot] = entry_idx as u32 + 1;
        }
        self.slots = slots;
    }

    fn size(&self) -> usize {
        self.slots.capacity() * size_of::<u32>()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{
        Int32Array, Int32Builder, ListBuilder, StringArray, StringBuilder, StructArray,
    };
    use arrow::datatypes::{Fields, Int32Type};

    /// The collected values of every group, which are never null lists.
    fn int_groups(array: &ArrayRef) -> Vec<Vec<Option<i32>>> {
        let list = array.as_list::<i32>();
        assert_eq!(list.null_count(), 0, "collected lists are never null");
        (0..list.len())
            .map(|i| {
                let values = list.value(i);
                let values = values.as_primitive::<Int32Type>();
                (0..values.len())
                    .map(|j| (!values.is_null(j)).then(|| values.value(j)))
                    .collect()
            })
            .collect()
    }

    fn string_groups(array: &ArrayRef) -> Vec<Vec<String>> {
        let list = array.as_list::<i32>();
        (0..list.len())
            .map(|i| {
                let values = list.value(i);
                let values = values.as_string::<i32>();
                (0..values.len())
                    .map(|j| values.value(j).to_string())
                    .collect()
            })
            .collect()
    }

    fn ints(values: Vec<Option<i32>>) -> ArrayRef {
        Arc::new(Int32Array::from(values))
    }

    /// A `List<Int32>` state array, one list per row.
    fn int_lists(rows: Vec<Option<Vec<i32>>>) -> ArrayRef {
        let mut builder = ListBuilder::new(Int32Builder::new())
            .with_field(Field::new_list_field(DataType::Int32, true));
        for row in rows {
            match row {
                Some(values) => {
                    for value in values {
                        builder.values().append_value(value);
                    }
                    builder.append(true);
                }
                None => builder.append(false),
            }
        }
        Arc::new(builder.finish())
    }

    fn collect_list() -> CollectListGroupsAccumulator {
        CollectListGroupsAccumulator::new(DataType::Int32)
    }

    fn collect_set() -> CollectSetGroupsAccumulator {
        CollectSetGroupsAccumulator::try_new(DataType::Int32).unwrap()
    }

    #[test]
    fn collect_list_keeps_input_order_per_group_and_drops_nulls() {
        let mut acc = collect_list();
        acc.update_batch(
            &[ints(vec![Some(1), None, Some(2), Some(3), Some(4)])],
            &[0, 1, 0, 2, 1],
            None,
            3,
        )
        .unwrap();
        let emitted = acc.evaluate(EmitTo::All).unwrap();
        assert_eq!(
            int_groups(&emitted),
            vec![vec![Some(1), Some(2)], vec![Some(4)], vec![Some(3)],]
        );
    }

    #[test]
    fn collect_list_emits_empty_lists_for_groups_that_collected_nothing() {
        let mut acc = collect_list();
        // Group 0 only ever sees a null, group 2 is never seen at all.
        acc.update_batch(&[ints(vec![None, Some(7)])], &[0, 1], None, 3)
            .unwrap();
        let emitted = acc.evaluate(EmitTo::All).unwrap();
        assert_eq!(int_groups(&emitted), vec![vec![], vec![Some(7)], vec![]]);
    }

    #[test]
    fn collect_list_honours_the_filter() {
        let mut acc = collect_list();
        let filter = BooleanArray::from(vec![Some(true), Some(false), None, Some(true)]);
        acc.update_batch(
            &[ints(vec![Some(1), Some(2), Some(3), Some(4)])],
            &[0, 0, 0, 1],
            Some(&filter),
            2,
        )
        .unwrap();
        let emitted = acc.evaluate(EmitTo::All).unwrap();
        assert_eq!(int_groups(&emitted), vec![vec![Some(1)], vec![Some(4)]]);
    }

    #[test]
    fn collect_list_merges_partial_states() {
        let mut acc = collect_list();
        acc.merge_batch(
            &[int_lists(vec![Some(vec![1, 2]), Some(vec![3])])],
            &[0, 1],
            2,
        )
        .unwrap();
        acc.merge_batch(
            &[int_lists(vec![Some(vec![4]), None, Some(vec![])])],
            &[1, 0, 2],
            3,
        )
        .unwrap();
        let emitted = acc.evaluate(EmitTo::All).unwrap();
        assert_eq!(
            int_groups(&emitted),
            vec![vec![Some(1), Some(2)], vec![Some(3), Some(4)], vec![]]
        );
    }

    /// `evaluate` picks its gather by average run length: two runs of 32 take the `concat`
    /// path, 64 alternating rows the `interleave` one. Both have to collect the right values.
    #[test]
    fn collect_list_gathers_runs_and_scattered_rows_alike() {
        let values = || ints((0..64).map(Some).collect());

        let mut clustered = collect_list();
        let groups: Vec<usize> = (0..64).map(|i| i / 32).collect();
        clustered
            .update_batch(&[values()], &groups, None, 2)
            .unwrap();
        assert_eq!(
            int_groups(&clustered.evaluate(EmitTo::All).unwrap()),
            vec![
                (0..32).map(Some).collect::<Vec<_>>(),
                (32..64).map(Some).collect::<Vec<_>>(),
            ]
        );

        let mut scattered = collect_list();
        let groups: Vec<usize> = (0..64).map(|i| i % 2).collect();
        scattered
            .update_batch(&[values()], &groups, None, 2)
            .unwrap();
        assert_eq!(
            int_groups(&scattered.evaluate(EmitTo::All).unwrap()),
            vec![
                (0..64).step_by(2).map(Some).collect::<Vec<_>>(),
                (1..64).step_by(2).map(Some).collect::<Vec<_>>(),
            ]
        );
    }

    #[test]
    fn collect_list_emit_first_keeps_the_remaining_groups() {
        let mut acc = collect_list();
        acc.update_batch(
            &[ints(vec![Some(1), Some(2), Some(3), Some(4)])],
            &[0, 1, 2, 0],
            None,
            3,
        )
        .unwrap();
        let emitted = acc.evaluate(EmitTo::First(2)).unwrap();
        assert_eq!(
            int_groups(&emitted),
            vec![vec![Some(1), Some(4)], vec![Some(2)]]
        );

        // Group 2 is renumbered to 0, and a further batch lands on the renumbered groups.
        acc.update_batch(&[ints(vec![Some(5), Some(6)])], &[0, 1], None, 2)
            .unwrap();
        let emitted = acc.evaluate(EmitTo::All).unwrap();
        assert_eq!(
            int_groups(&emitted),
            vec![vec![Some(3), Some(5)], vec![Some(6)]]
        );
    }

    #[test]
    fn collect_list_converts_rows_to_single_element_states() {
        let acc = collect_list();
        let filter = BooleanArray::from(vec![true, true, false]);
        let states = acc
            .convert_to_state(&[ints(vec![Some(1), None, Some(3)])], Some(&filter))
            .unwrap();
        let mut merged = collect_list();
        merged.merge_batch(&states, &[0, 0, 0], 1).unwrap();
        assert_eq!(
            int_groups(&merged.evaluate(EmitTo::All).unwrap()),
            vec![vec![Some(1)]]
        );
    }

    #[test]
    fn collect_set_deduplicates_per_group_and_drops_nulls() {
        let mut acc = collect_set();
        acc.update_batch(
            &[ints(vec![Some(1), Some(1), None, Some(2), Some(1)])],
            &[0, 0, 0, 0, 1],
            None,
            2,
        )
        .unwrap();
        let emitted = acc.evaluate(EmitTo::All).unwrap();
        // The same value in a different group is a different entry.
        assert_eq!(
            int_groups(&emitted),
            vec![vec![Some(1), Some(2)], vec![Some(1)]]
        );
    }

    #[test]
    fn collect_set_emits_empty_lists_for_groups_that_collected_nothing() {
        let mut acc = collect_set();
        acc.update_batch(&[ints(vec![None, Some(7)])], &[0, 1], None, 3)
            .unwrap();
        let emitted = acc.evaluate(EmitTo::All).unwrap();
        assert_eq!(int_groups(&emitted), vec![vec![], vec![Some(7)], vec![]]);
    }

    #[test]
    fn collect_set_deduplicates_across_merged_states() {
        let mut acc = collect_set();
        acc.merge_batch(
            &[int_lists(vec![Some(vec![1, 2]), Some(vec![3])])],
            &[0, 1],
            2,
        )
        .unwrap();
        acc.merge_batch(&[int_lists(vec![Some(vec![2, 4]), None])], &[0, 1], 2)
            .unwrap();
        let emitted = acc.evaluate(EmitTo::All).unwrap();
        assert_eq!(
            int_groups(&emitted),
            vec![vec![Some(1), Some(2), Some(4)], vec![Some(3)]]
        );
    }

    #[test]
    fn collect_set_emit_first_keeps_the_remaining_groups() {
        let mut acc = collect_set();
        acc.update_batch(
            &[ints(vec![Some(1), Some(2), Some(3), Some(1)])],
            &[0, 1, 2, 0],
            None,
            3,
        )
        .unwrap();
        let emitted = acc.evaluate(EmitTo::First(2)).unwrap();
        assert_eq!(int_groups(&emitted), vec![vec![Some(1)], vec![Some(2)]]);

        acc.update_batch(&[ints(vec![Some(3), Some(5)])], &[0, 0], None, 1)
            .unwrap();
        let emitted = acc.evaluate(EmitTo::All).unwrap();
        // Group 2 became group 0 and already held 3, so the repeat is dropped.
        assert_eq!(int_groups(&emitted), vec![vec![Some(3), Some(5)]]);
    }

    #[test]
    fn collect_set_grows_its_index_past_the_initial_capacity() {
        let mut acc = collect_set();
        let values: Vec<Option<i32>> = (0..4096).map(Some).collect();
        let groups: Vec<usize> = (0..4096).map(|i| i % 4).collect();
        acc.update_batch(&[ints(values)], &groups, None, 4).unwrap();
        // Every value is distinct, so nothing is deduplicated away.
        let emitted = acc.evaluate(EmitTo::All).unwrap();
        let collected = int_groups(&emitted);
        assert_eq!(collected.iter().map(Vec::len).sum::<usize>(), 4096);
        assert_eq!(collected[0][..2], [Some(0), Some(4)]);
    }

    #[test]
    fn collect_set_deduplicates_strings() {
        let mut acc = CollectSetGroupsAccumulator::try_new(DataType::Utf8).unwrap();
        let values: ArrayRef = Arc::new(StringArray::from(vec![
            Some("a"),
            Some("b"),
            Some("a"),
            None,
            Some("b"),
        ]));
        acc.update_batch(&[values], &[0, 0, 0, 0, 1], None, 2)
            .unwrap();
        let emitted = acc.evaluate(EmitTo::All).unwrap();
        assert_eq!(
            string_groups(&emitted),
            vec![
                vec!["a".to_string(), "b".to_string()],
                vec!["b".to_string()]
            ]
        );
    }

    #[test]
    fn collect_set_deduplicates_structs() {
        let fields: Fields = vec![
            Arc::new(Field::new("a", DataType::Utf8, true)),
            Arc::new(Field::new("b", DataType::Int32, true)),
        ]
        .into();
        let mut names = StringBuilder::new();
        let mut numbers = Int32Builder::new();
        for (name, number) in [("x", 1), ("x", 1), ("x", 2)] {
            names.append_value(name);
            numbers.append_value(number);
        }
        let values: ArrayRef = Arc::new(StructArray::new(
            fields.clone(),
            vec![Arc::new(names.finish()), Arc::new(numbers.finish())],
            None,
        ));

        let mut acc =
            CollectSetGroupsAccumulator::try_new(DataType::Struct(fields.clone())).unwrap();
        acc.update_batch(&[values], &[0, 0, 0], None, 1).unwrap();
        let emitted = acc.evaluate(EmitTo::All).unwrap();
        let list = emitted.as_list::<i32>();
        assert_eq!(list.len(), 1);
        // `{x, 1}` collapses into one entry, `{x, 2}` stays separate.
        assert_eq!(list.value(0).len(), 2);
        assert_eq!(list.value(0).data_type(), &DataType::Struct(fields));
    }

    /// The two UDFs forward the rest of `AggregateUDFImpl` to `datafusion_spark`, and the
    /// planner and the `GroupsAccumulator` both depend on what those forwards report.
    /// The arena addresses every group's bytes at once, so its offsets have to stay valid past
    /// 4 GiB. The old 32-bit `start`/`len` pair wrapped there: `0xFFFF_FFFB + 8` came back as 3,
    /// and the resulting slice either panicked or read another entry's bytes. Nothing about a
    /// group's own result or the combined `List<i32>` element count bounds the arena, because that
    /// limit counts elements rather than encoded bytes.
    ///
    /// Checked here on the range arithmetic rather than through a real accumulator, so the
    /// boundary is covered without allocating a 4 GiB arena.
    #[test]
    fn entry_range_stays_valid_past_four_gibibytes() {
        const FOUR_GIB: u64 = u32::MAX as u64 + 1;

        // Straddling the boundary: the wrapping version produced 3..3 for this pair.
        assert_eq!(
            entry_range(u32::MAX as u64 - 4, 8),
            4_294_967_291..4_294_967_299
        );
        // Wholly above it.
        assert_eq!(entry_range(FOUR_GIB, 8), 4_294_967_296..4_294_967_304);
        // A later start is no longer truncated back into the first 4 GiB.
        assert_eq!(entry_range(FOUR_GIB + 16, 0).start, 4_294_967_312);
        // Ordinary offsets are unaffected.
        assert_eq!(entry_range(0, 0), 0..0);
        assert_eq!(entry_range(24, 8), 24..32);
    }

    /// Widening `start` to 64 bits is only free because of the field order. If someone reorders
    /// `SetEntry`, padding appears and every distinct value in the aggregate pays 8 more bytes,
    /// which `size()` reports to the memory pool.
    #[test]
    fn set_entry_stays_three_words() {
        assert_eq!(size_of::<SetEntry>(), 3 * size_of::<u64>());
    }

    /// `len` stays 32-bit, so it is the one narrowing conversion left. Reaching it through the
    /// accumulator would need a single row-encoded value over 4 GiB, so the conversion is checked
    /// on its own: it must error rather than truncate a length into a shorter slice that would
    /// silently return part of a value.
    #[test]
    fn oversized_entry_len_is_rejected_rather_than_truncated() {
        assert_eq!(checked_entry_len(0).unwrap(), 0);
        assert_eq!(checked_entry_len(24).unwrap(), 24);
        assert_eq!(checked_entry_len(MAX_ENTRY_LEN).unwrap(), u32::MAX);
        let err = checked_entry_len(MAX_ENTRY_LEN + 1).unwrap_err();
        assert!(err.to_string().contains("exceeds"), "{err}");
    }

    /// The ordinary path still round-trips through the widened representation.
    #[test]
    fn entry_bytes_round_trip_through_the_arena() {
        let mut acc = CollectSetGroupsAccumulator::try_new(DataType::Int32).unwrap();
        acc.insert(0, 1, &[1, 2, 3]).unwrap();
        acc.insert(1, 2, &[4, 5]).unwrap();
        acc.insert(0, 1, &[1, 2, 3]).unwrap(); // duplicate, not stored again
        assert_eq!(acc.entries.len(), 2);
        assert_eq!(acc.entry_bytes(&acc.entries[0]), &[1, 2, 3]);
        assert_eq!(acc.entry_bytes(&acc.entries[1]), &[4, 5]);
        assert_eq!(acc.entries[1].start, 3);
    }

    #[test]
    fn collect_functions_forward_their_shape_to_datafusion_spark() {
        for udf in [
            Box::new(CometCollectList::new()) as Box<dyn AggregateUDFImpl>,
            Box::new(CometCollectSet::new()),
        ] {
            let name = udf.name().to_string();
            assert!(name == "collect_list" || name == "collect_set", "{name}");
            assert_eq!(
                udf.return_type(&[DataType::Int32]).unwrap(),
                DataType::List(list_field(&DataType::Int32))
            );
        }
    }

    #[test]
    fn collect_list_repeated_emit_first_is_linear_and_reclaims_memory() -> DFResult<()> {
        let num_groups = 10_000usize;
        let chunk = 50usize;
        let mut acc = CollectListGroupsAccumulator::new(DataType::Int32);
        let empty_size = acc.size();

        let first_vals: ArrayRef = Arc::new(Int32Array::from_iter_values(0..num_groups as i32));
        let second_vals: ArrayRef = Arc::new(Int32Array::from_iter_values(
            100_000..100_000 + num_groups as i32,
        ));
        let group_ids: Vec<usize> = (0..num_groups).collect();
        acc.update_batch(&[first_vals], &group_ids, None, num_groups)?;
        acc.update_batch(&[second_vals], &group_ids, None, num_groups)?;
        let peak_size = acc.size();
        assert!(peak_size > empty_size);

        // Emit half the groups in small chunks, verifying every group's values.
        let mut emitted_groups = 0usize;
        while emitted_groups < num_groups / 2 {
            let out = acc.evaluate(EmitTo::First(chunk))?;
            let lists = int_groups(&out);
            assert_eq!(lists.len(), chunk);
            for (offset, list) in lists.iter().enumerate() {
                let g = (emitted_groups + offset) as i32;
                assert_eq!(list.as_slice(), &[Some(g), Some(g + 100_000)]);
            }
            emitted_groups += chunk;
        }
        // Amortized compaction must have reclaimed memory once half the rows were emitted.
        assert!(acc.size() < peak_size);

        // Interleave a new update targeting a remaining group (now renumbered to 0) and a new group.
        let remaining = num_groups - emitted_groups;
        let extra: ArrayRef = Arc::new(Int32Array::from(vec![-1, -2]));
        acc.update_batch(&[extra], &[0, remaining], None, remaining + 1)?;

        // Drain the rest in chunks.
        let mut next_orig = emitted_groups;
        while acc.groups.len() > chunk {
            let out = acc.evaluate(EmitTo::First(chunk))?;
            let lists = int_groups(&out);
            for list in lists {
                let g = next_orig as i32;
                if next_orig == emitted_groups {
                    assert_eq!(list.as_slice(), &[Some(g), Some(g + 100_000), Some(-1)]);
                } else {
                    assert_eq!(list.as_slice(), &[Some(g), Some(g + 100_000)]);
                }
                next_orig += 1;
            }
        }
        let tail = acc.evaluate(EmitTo::All)?;
        let tail_lists = int_groups(&tail);
        assert_eq!(tail_lists.last().unwrap().as_slice(), &[Some(-2)]);
        assert_eq!(acc.size(), empty_size);
        Ok(())
    }

    #[test]
    fn collect_set_repeated_emit_first_is_linear_and_deduplicates_after_emit() -> DFResult<()> {
        let num_groups = 10_000usize;
        let chunk = 50usize;
        let mut acc = CollectSetGroupsAccumulator::try_new(DataType::Utf8)?;
        let empty_size = acc.size();

        let vals_a: ArrayRef = Arc::new(StringArray::from_iter_values(
            (0..num_groups).map(|g| format!("a_{g}")),
        ));
        let vals_b: ArrayRef = Arc::new(StringArray::from_iter_values(
            (0..num_groups).map(|g| format!("b_{g}")),
        ));
        let group_ids: Vec<usize> = (0..num_groups).collect();
        acc.update_batch(&[Arc::clone(&vals_a)], &group_ids, None, num_groups)?;
        // Duplicate of vals_a must be ignored.
        acc.update_batch(&[vals_a], &group_ids, None, num_groups)?;
        acc.update_batch(&[vals_b], &group_ids, None, num_groups)?;
        let peak_size = acc.size();
        assert!(peak_size > empty_size);

        // Emit first chunk (below compaction threshold) and verify deduplication & no false
        // collision with emitted group 0's value `"a_0"` when inserted into remaining group 0.
        let first = acc.evaluate(EmitTo::First(chunk))?;
        let first_lists = string_groups(&first);
        assert_eq!(first_lists.len(), chunk);
        assert_eq!(first_lists[0], vec!["a_0", "b_0"]);

        let remaining = num_groups - chunk;
        // Remaining group 0 is original group `chunk`: `"a_{chunk}"` is a duplicate, `"a_0"` is new.
        let probe: ArrayRef = Arc::new(StringArray::from(vec![
            format!("a_{chunk}"),
            "a_0".to_string(),
        ]));
        acc.update_batch(&[probe], &[0, 0], None, remaining)?;

        // Drain the rest in small chunks; amortized compaction should shrink memory along the way.
        let mut emitted = chunk;
        let mut saw_shrink = false;
        while acc.groups.len() > chunk {
            let out = acc.evaluate(EmitTo::First(chunk))?;
            let lists = string_groups(&out);
            for list in lists {
                if emitted == chunk {
                    assert_eq!(
                        list,
                        vec![
                            format!("a_{emitted}"),
                            format!("b_{emitted}"),
                            "a_0".to_string()
                        ]
                    );
                } else {
                    assert_eq!(list, vec![format!("a_{emitted}"), format!("b_{emitted}")]);
                }
                emitted += 1;
            }
            if acc.size() < peak_size {
                saw_shrink = true;
            }
        }
        assert!(saw_shrink);
        let tail = acc.evaluate(EmitTo::All)?;
        assert_eq!(tail.len(), num_groups - emitted);
        assert_eq!(acc.size(), empty_size);
        Ok(())
    }
}
