/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.github.nexmark.flink.source.columnar;

import com.github.nexmark.flink.generator.GeneratorConfig;
import com.github.nexmark.flink.generator.NexmarkGenerator;
import com.github.nexmark.flink.generator.model.RawEvent;
import com.github.nexmark.flink.source.RowDataEventDeserializer;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.auron.flink.arrow.AuronColumnarBatchRecord;
import org.apache.auron.flink.arrow.FlinkArrowUtils;
import org.apache.auron.flink.runtime.operator.FlinkAuronFunction;
import org.apache.auron.metric.MetricNode;
import org.apache.auron.protobuf.PhysicalPlanNode;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.typeinfo.PrimitiveArrayTypeInfo;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.groups.OperatorIOMetricGroup;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.source.RichParallelSourceFunction;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.types.logical.RowType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * A parallel Nexmark source that generates events with the standard {@link NexmarkGenerator} (same
 * event-type schedule, id spaces, timestamps and watermark semantics as the row-based 'nexmark'
 * connector; random field contents are drawn the same way, i.e. with the same run-to-run variance
 * the row connector has) but emits them in a columnar-friendly way for benchmarking Auron's native
 * Flink operators.
 *
 * <p>Two emission modes, decided at runtime:
 *
 * <ul>
 *   <li><b>BATCH</b> (columnar): when the Auron global optimizer assigns {@code EmitMode.BATCH} (the
 *       sole downstream consumer is a chained one-input Auron operator at the same parallelism) AND
 *       object reuse is enabled, each batch of events is converted into an Arrow {@link
 *       VectorSchemaRoot} via {@link DirectEventArrowWriter} (events written straight into the
 *       Arrow vectors, no RowData intermediate) and emitted as a single by-reference {@link
 *       AuronColumnarBatchRecord} carrier — the downstream native operator pushes it over the C-Data
 *       FFI without any row&lt;-&gt;column round-trip.
 *   <li><b>PER_ROW</b> (the safe default): plain {@link RowData} rows, exactly what the row-based
 *       'nexmark' connector produces, so the same DDL works with vanilla Flink for A/B comparisons.
 * </ul>
 *
 * <p>Generation is the CPU-expensive part (string synthesis + row building + Arrow conversion), so
 * each subtask runs {@code genThreads} background workers. The event range of this subtask's split is
 * divided into consecutive chunks of {@code batchSize} events; chunk {@code k} is deterministically
 * owned by worker {@code k % genThreads}, each worker generates its chunks in ascending order with a
 * fresh {@link NexmarkGenerator} positioned at the chunk's absolute event offset (generation is
 * deterministic per event id, so concurrent output is identical to sequential output), and the source
 * thread emits chunks strictly in ascending {@code k} by round-robining the per-worker queues.
 * Per-worker double buffering bounds memory to {@code genThreads * 2} batches.
 *
 * <p>Checkpointing stores (emittedCount, wallclockBaseTime, eventTimeBaseTime) so the two-phase
 * runner (warmup + measured run restored from a checkpoint) resumes exactly after the warmup events,
 * on the warmup job's event-time timeline. Restoring with a different parallelism is not supported
 * (same practical limitation as the FLIP-27 nexmark source).
 *
 * <p>When {@code max-emit-speed} is false, pacing is per-chunk: the emitter sleeps until the
 * wallclock time of a chunk's first event and then emits the whole chunk at once, so the long-run
 * rate matches the configured TPS but sub-batch smoothness is not preserved.
 */
public class NexmarkColumnarSourceFunction extends RichParallelSourceFunction<RowData>
		implements FlinkAuronFunction, CheckpointedFunction {

	private static final long serialVersionUID = 1L;

	private static final Logger LOG = LoggerFactory.getLogger(NexmarkColumnarSourceFunction.class);

	/** Buffers (batches) in flight per worker: one being filled + one being emitted. */
	private static final int BUFFERS_PER_WORKER = 2;

	private static final long QUEUE_POLL_TIMEOUT_MS = 100;

	private final GeneratorConfig baseConfig;
	private final RowType rowType;
	private final int batchSize;
	private final int genThreads;
	/**
	 * True when the DDL declares a 5th physical {@code dateTime} column: the source fills it with
	 * the event timestamp (identical to the classic computed column {@code CASE WHEN event_type...}
	 * since person/auction/bid.dateTime all carry the same adjusted event timestamp). A physical
	 * column lets the watermark be defined without a computed-column Calc between the source and
	 * the first native operator — that Calc is all pass-throughs + one unconvertible CASE, so Auron
	 * declines it and its presence would keep the source on PER_ROW emission.
	 */
	private final boolean appendEventTime;

	private EmitMode emitMode = EmitMode.PER_ROW;
	private volatile boolean running = true;

	// ------------------------------------------------------------------------
	//  Checkpointed state: [0] events emitted so far, [1] wallclock base time,
	//  [2] event-time base time (kept across restore so the measured phase stays
	//  on the warmup phase's event-time timeline).
	// ------------------------------------------------------------------------
	private transient ListState<long[]> checkpointState;
	private long emittedSoFar;
	private long wallclockBaseTime = -1;
	private long activeBaseTime = -1;

	private transient BufferAllocator allocator;
	private transient List<VectorSchemaRoot> roots;
	private transient List<Thread> workers;
	private transient Counter numRecordsIn;
	private transient Counter numRecordsOut;

	public NexmarkColumnarSourceFunction(
			GeneratorConfig baseConfig, RowType rowType, int batchSize, int genThreads) {
		this.baseConfig = baseConfig;
		this.rowType = rowType;
		this.batchSize = batchSize;
		this.genThreads = genThreads;
		this.appendEventTime = rowType.getFieldCount() == 5;
	}

	// ------------------------------------------------------------------------
	//  Chunk pipeline
	// ------------------------------------------------------------------------

	/** One generated chunk, either columnar (root non-null) or row-based (rows non-null). */
	private static final class Chunk {
		/** Poison pill signalling a worker finished its range. */
		static final Chunk END = new Chunk(null, null, null, 0, 0);

		final VectorSchemaRoot root;
		final DirectEventArrowWriter writer;
		final RowData[] rows;
		int count;
		long firstWallclockTimestamp;

		Chunk(VectorSchemaRoot root, DirectEventArrowWriter writer, RowData[] rows, int count, long firstWallclock) {
			this.root = root;
			this.writer = writer;
			this.rows = rows;
			this.count = count;
			this.firstWallclockTimestamp = firstWallclock;
		}
	}

	@Override
	public void run(SourceContext<RowData> ctx) throws Exception {
		final int subtasks = getRuntimeContext().getNumberOfParallelSubtasks();
		final int subtaskIndex = getRuntimeContext().getIndexOfThisSubtask();

		// Same split scheme as the FLIP-27 NexmarkSource: disjoint event-id ranges per subtask.
		// The reconfigure step mirrors NexmarkSourceReader.addSplits: split() divides stopAtEvent
		// per split, which for the unbounded marker -1 yields 0 for all but the last split (Java
		// -1/n == 0) — reconfigure resets those back to -1 whenever the base config has stop-at < 0.
		// On checkpoint restore it also pins the split to the original job's event-time base so the
		// measured phase continues the warmup phase's timestamp/watermark timeline.
		if (activeBaseTime < 0) {
			activeBaseTime = baseConfig.baseTime;
		}
		final GeneratorConfig splitConfig = baseConfig.split(subtasks).get(subtaskIndex)
				.reconfigure(baseConfig, baseConfig.isSourceIgnoreStop())
				.withBaseTime(activeBaseTime);
		// Mirrors NexmarkGenerator's cap: stop-at bounds the warmup phase, events.num the total.
		final long splitMaxEvents = splitConfig.stopAtEvent < 0
				? splitConfig.maxEvents
				: Math.min(splitConfig.stopAtEvent, splitConfig.maxEvents);

		final boolean batchMode = emitMode == EmitMode.BATCH
				&& getRuntimeContext().getExecutionConfig().isObjectReuseEnabled();
		if (emitMode == EmitMode.BATCH && !batchMode) {
			LOG.warn("NexmarkColumnarSourceFunction[{}/{}]: EmitMode.BATCH requires object reuse "
					+ "(pipeline.object-reuse: true); falling back to PER_ROW emission.", subtaskIndex, subtasks);
		}

		if (wallclockBaseTime < 0) {
			wallclockBaseTime = System.currentTimeMillis();
		}
		// A legacy SourceFunction never bumps the task's read-records on its own (unlike a FLIP-27
		// source, whose emitted records surface as the vertex's read-records). The benchmark driver
		// polls that metric (FlinkRestClient.isJobRunning) and the source TPS meter, so keep both
		// row-accurate: read-records += rows per chunk, and in BATCH mode top numRecordsOut up from
		// 1-per-carrier to 1-per-row.
		try {
			OperatorIOMetricGroup io = getRuntimeContext().getMetricGroup().getIOMetricGroup();
			numRecordsIn = io.getNumRecordsInCounter();
			numRecordsOut = io.getNumRecordsOutCounter();
		} catch (Exception e) {
			LOG.warn("Operator IO metrics unavailable; benchmark record counters will not reflect rows.", e);
		}
		final long startCount = emittedSoFar;
		final long totalToEmit = Math.max(0, splitMaxEvents - startCount);
		final long numChunks = (totalToEmit + batchSize - 1) / batchSize;

		LOG.info("NexmarkColumnarSourceFunction[{}/{}] starting: mode={}, batchSize={}, genThreads={}, "
						+ "startCount={}, splitMaxEvents={}, chunks={}, keepAlive={}",
				subtaskIndex, subtasks, batchMode ? "BATCH" : "PER_ROW", batchSize, genThreads,
				startCount, splitMaxEvents, numChunks, splitConfig.isSourceKeepAlive());

		if (batchMode) {
			allocator = FlinkArrowUtils.createChildAllocator("nexmark-columnar-" + subtaskIndex);
			roots = new ArrayList<>(genThreads * BUFFERS_PER_WORKER);
		}

		final List<BlockingQueue<Chunk>> readyQueues = new ArrayList<>(genThreads);
		final List<BlockingQueue<Chunk>> freeQueues = new ArrayList<>(genThreads);
		final AtomicReference<Throwable> workerError = new AtomicReference<>();
		final Schema arrowSchema = batchMode ? FlinkArrowUtils.toArrowSchema(rowType) : null;

		workers = new ArrayList<>(genThreads);
		for (int w = 0; w < genThreads; w++) {
			BlockingQueue<Chunk> ready = new ArrayBlockingQueue<>(BUFFERS_PER_WORKER + 1);
			BlockingQueue<Chunk> free = new ArrayBlockingQueue<>(BUFFERS_PER_WORKER);
			for (int b = 0; b < BUFFERS_PER_WORKER; b++) {
				if (batchMode) {
					VectorSchemaRoot root = VectorSchemaRoot.create(arrowSchema, allocator);
					roots.add(root);
					free.add(new Chunk(root, new DirectEventArrowWriter(root, appendEventTime), null, 0, 0));
				} else {
					free.add(new Chunk(null, null, new RowData[batchSize], 0, 0));
				}
			}
			readyQueues.add(ready);
			freeQueues.add(free);

			final int workerIndex = w;
			Thread worker = new Thread(
					() -> generateChunks(
							workerIndex, splitConfig, splitMaxEvents, startCount, ready, free, workerError),
					"nexmark-columnar-gen-" + subtaskIndex + "-" + workerIndex);
			worker.setDaemon(true);
			workers.add(worker);
		}
		workers.forEach(Thread::start);

		try {
			emitChunks(ctx, numChunks, readyQueues, freeQueues, workerError);
		} finally {
			// 'running' stays true on normal completion — it is only cleared by cancel()/close(),
			// so the keep-alive gate below can distinguish completion from cancellation. Interrupts
			// unblock workers stuck offering their (now undrained) END pill or polling free buffers.
			for (Thread worker : workers) {
				worker.interrupt();
			}
			for (Thread worker : workers) {
				worker.join(10_000);
			}
		}

		// Keep-alive: idle (without emitting) so the warmup phase can take a checkpoint and cancel.
		if (running && splitConfig.isSourceKeepAlive()) {
			LOG.info("NexmarkColumnarSourceFunction[{}/{}] generated all events, keep source alive.",
					subtaskIndex, subtasks);
			while (running) {
				try {
					Thread.sleep(QUEUE_POLL_TIMEOUT_MS);
				} catch (InterruptedException e) {
					// cancel-time interrupt: exit the idle loop
					break;
				}
			}
		}
	}

	/** Worker loop: generates chunks {@code k} with {@code k % genThreads == workerIndex} in order. */
	private void generateChunks(
			int workerIndex,
			GeneratorConfig splitConfig,
			long splitMaxEvents,
			long startCount,
			BlockingQueue<Chunk> ready,
			BlockingQueue<Chunk> free,
			AtomicReference<Throwable> workerError) {
		final RowDataEventDeserializer deserializer = new RowDataEventDeserializer();
		final RawEvent rawEvent = new RawEvent();
		try {
			long chunkStart = startCount + (long) workerIndex * batchSize;
			while (running && chunkStart < splitMaxEvents) {
				Chunk chunk = free.poll(QUEUE_POLL_TIMEOUT_MS, TimeUnit.MILLISECONDS);
				if (chunk == null) {
					continue;
				}
				int count = (int) Math.min(batchSize, splitMaxEvents - chunkStart);
				// A fresh generator positioned at the chunk's absolute offset produces the same event
				// types, ids and timestamps a sequential generator would produce there (they are pure
				// functions of the event id; the shared wallclock base keeps pacing aligned). Random
				// field contents come from an unseeded SplittableRandom, exactly like the row source.
				NexmarkGenerator generator =
						new NexmarkGenerator(splitConfig, chunkStart, wallclockBaseTime);
				if (chunk.writer != null) {
					chunk.writer.reset();
					// Columnar: events are generated in byte form straight into the Arrow
					// vectors — no Event, String or RowData objects.
					for (int i = 0; i < count; i++) {
						generator.nextRawEvent(rawEvent);
						if (i == 0) {
							chunk.firstWallclockTimestamp = rawEvent.wallclockTimestamp;
						}
						chunk.writer.write(rawEvent);
					}
				}
				for (int i = 0; chunk.writer == null && i < count; i++) { // row path
					NexmarkGenerator.NextEvent next = generator.nextEvent();
					if (i == 0) {
						chunk.firstWallclockTimestamp = next.wallclockTimestamp;
					}
					RowData row = deserializer.deserialize(next.event);
					if (appendEventTime) {
						// Physical dateTime column: same value the classic computed column derives
						// (all three nested dateTime fields carry the adjusted event timestamp).
						GenericRowData base = (GenericRowData) row;
						GenericRowData withTime = new GenericRowData(5);
						for (int f = 0; f < 4; f++) {
							withTime.setField(f, base.getField(f));
						}
						withTime.setField(4, TimestampData.fromEpochMillis(next.eventTimestamp));
						row = withTime;
					}
					chunk.rows[i] = row;
				}
				if (chunk.writer != null) {
					chunk.writer.finish();
				}
				chunk.count = count;
				while (running && !ready.offer(chunk, QUEUE_POLL_TIMEOUT_MS, TimeUnit.MILLISECONDS)) {
					// retry until the emitter drains or the source is cancelled
				}
				chunkStart += (long) genThreads * batchSize;
			}
			while (running && !ready.offer(Chunk.END, QUEUE_POLL_TIMEOUT_MS, TimeUnit.MILLISECONDS)) {
				// retry until the emitter drains or the source is cancelled
			}
		} catch (InterruptedException e) {
			// cancelled: exit quietly
		} catch (Throwable t) {
			workerError.compareAndSet(null, t);
		}
	}

	/** Source-thread loop: emits chunks strictly in order, round-robining the worker queues. */
	private void emitChunks(
			SourceContext<RowData> ctx,
			long numChunks,
			List<BlockingQueue<Chunk>> readyQueues,
			List<BlockingQueue<Chunk>> freeQueues,
			AtomicReference<Throwable> workerError) throws Exception {
		final boolean paced = !baseConfig.maxEmitSpeed;
		for (long k = 0; k < numChunks && running; k++) {
			int w = (int) (k % genThreads);
			Chunk chunk = null;
			while (running && chunk == null) {
				Throwable error = workerError.get();
				if (error != null) {
					throw new RuntimeException("Nexmark columnar generation worker failed", error);
				}
				chunk = readyQueues.get(w).poll(QUEUE_POLL_TIMEOUT_MS, TimeUnit.MILLISECONDS);
			}
			if (chunk == null || chunk == Chunk.END) {
				return;
			}
			if (paced) {
				long sleepMs = chunk.firstWallclockTimestamp - System.currentTimeMillis();
				if (sleepMs > 0) {
					Thread.sleep(sleepMs);
				}
			}
			synchronized (ctx.getCheckpointLock()) {
				if (chunk.root != null) {
					// The chained Auron consumer processes the carrier synchronously inside collect(),
					// so the root can be reused for the next chunk as soon as collect returns.
					ctx.collect(new AuronColumnarBatchRecord(chunk.root, rowType));
					if (numRecordsOut != null && chunk.count > 1) {
						// collect() counted the carrier as 1 record; make the meter count rows.
						numRecordsOut.inc(chunk.count - 1);
					}
				} else {
					for (int i = 0; i < chunk.count; i++) {
						ctx.collect(chunk.rows[i]);
						chunk.rows[i] = null;
					}
				}
				if (numRecordsIn != null) {
					// Surfaces as the vertex's read-records, like a FLIP-27 source's emitted count.
					numRecordsIn.inc(chunk.count);
				}
				emittedSoFar += chunk.count;
			}
			freeQueues.get(w).put(chunk);
		}
	}

	@Override
	public void cancel() {
		running = false;
	}

	@Override
	public void close() throws Exception {
		running = false;
		boolean workersTerminated = true;
		if (workers != null) {
			for (Thread worker : workers) {
				worker.interrupt();
			}
			for (Thread worker : workers) {
				worker.join(10_000);
				workersTerminated &= !worker.isAlive();
			}
			workers = null;
		}
		if (!workersTerminated) {
			// A worker may still be writing into a root; freeing the (unsafe) Arrow buffers under it
			// risks a use-after-free. Leak the buffers instead — the daemon worker dies with the task.
			LOG.warn("Generation worker did not terminate within 10s; skipping Arrow buffer cleanup.");
			roots = null;
			allocator = null;
		}
		if (roots != null) {
			for (VectorSchemaRoot root : roots) {
				root.close();
			}
			roots = null;
		}
		if (allocator != null) {
			try {
				allocator.close();
			} catch (IllegalStateException e) {
				// Outstanding buffers (e.g. failure mid-batch) — don't mask the original error.
				LOG.warn("Arrow allocator closed with outstanding buffers.", e);
			}
			allocator = null;
		}
		super.close();
	}

	// ------------------------------------------------------------------------
	//  CheckpointedFunction
	// ------------------------------------------------------------------------

	@Override
	public void initializeState(FunctionInitializationContext context) throws Exception {
		checkpointState = context.getOperatorStateStore().getListState(
				new ListStateDescriptor<>(
						"nexmark-columnar-source-state",
						PrimitiveArrayTypeInfo.LONG_PRIMITIVE_ARRAY_TYPE_INFO));
		if (context.isRestored()) {
			List<long[]> entries = new ArrayList<>();
			for (long[] entry : checkpointState.get()) {
				entries.add(entry);
			}
			// Operator list state is redistributed round-robin: >1 entries means the parallelism
			// was decreased, 0 entries on a restored subtask means it was increased. Either way the
			// per-subtask event ranges no longer line up with the checkpointed counts — fail loud.
			if (entries.size() != 1) {
				throw new IllegalStateException(
						"NexmarkColumnarSourceFunction does not support restoring with a different "
								+ "parallelism (got " + entries.size() + " state entries for this subtask).");
			}
			long[] entry = entries.get(0);
			emittedSoFar = entry[0];
			wallclockBaseTime = entry[1];
			activeBaseTime = entry.length > 2 ? entry[2] : baseConfig.baseTime;
		}
	}

	@Override
	public void snapshotState(FunctionSnapshotContext context) throws Exception {
		checkpointState.update(Collections.singletonList(new long[] {
				emittedSoFar,
				wallclockBaseTime,
				activeBaseTime < 0 ? baseConfig.baseTime : activeBaseTime}));
	}

	// ------------------------------------------------------------------------
	//  SupportsAuronNative (via FlinkAuronFunction)
	// ------------------------------------------------------------------------

	@Override
	public RowType getOutputType() {
		return rowType;
	}

	@Override
	public List<PhysicalPlanNode> getPhysicalPlanNodes() {
		return Collections.emptyList();
	}

	@Override
	public String getAuronOperatorId() {
		return "nexmark-columnar-source";
	}

	@Override
	public MetricNode getMetricNode() {
		return new MetricNode(Collections.emptyList()) {
			@Override
			public void add(String name, long value) {}
		};
	}

	@Override
	public EmitMode getEmitMode() {
		return emitMode;
	}

	@Override
	public void setEmitMode(EmitMode emitMode) {
		this.emitMode = emitMode;
	}
}
