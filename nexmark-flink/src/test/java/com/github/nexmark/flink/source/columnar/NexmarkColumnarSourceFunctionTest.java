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

import com.github.nexmark.flink.NexmarkConfiguration;
import com.github.nexmark.flink.generator.GeneratorConfig;
import com.github.nexmark.flink.generator.NexmarkGenerator;
import com.github.nexmark.flink.source.NexmarkTableSource;
import com.github.nexmark.flink.source.RowDataEventDeserializer;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.auron.flink.arrow.AuronColumnarBatchRecord;
import org.apache.auron.flink.arrow.FlinkArrowReader;
import org.apache.auron.flink.arrow.FlinkArrowUtils;
import org.apache.auron.flink.arrow.FlinkArrowWriter;
import org.apache.auron.flink.runtime.operator.SupportsAuronNative;
import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.functions.RuntimeContext;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.OperatorStateStore;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;

import org.junit.Test;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Tests for {@link NexmarkColumnarSourceFunction}: lossless columnar conversion, structural
 * determinism of concurrent generation, batch/row emission modes, and checkpoint resume.
 */
public class NexmarkColumnarSourceFunctionTest {

	private static final long BASE_TIME = 1_600_000_000_000L;

	private static final RowType ROW_TYPE = (RowType)
			NexmarkTableSource.RESOLVED_SCHEMA.toPhysicalRowDataType().getLogicalType();

	// ------------------------------------------------------------------------
	//  Columnar conversion round trip: rows -> Arrow -> rows must be lossless.
	// ------------------------------------------------------------------------

	@Test
	public void testColumnarConversionRoundTrip() {
		GeneratorConfig config = newGeneratorConfig(500, -1);
		NexmarkGenerator generator = new NexmarkGenerator(config);
		RowDataEventDeserializer deserializer = new RowDataEventDeserializer();
		List<RowData> expected = new ArrayList<>();
		while (generator.hasNext()) {
			expected.add(deserializer.deserialize(generator.nextEvent().event));
		}

		try (BufferAllocator allocator = new RootAllocator();
				VectorSchemaRoot root =
						VectorSchemaRoot.create(FlinkArrowUtils.toArrowSchema(ROW_TYPE), allocator)) {
			FlinkArrowWriter writer = FlinkArrowWriter.create(root, ROW_TYPE);
			for (RowData row : expected) {
				writer.write(row);
			}
			writer.finish();

			FlinkArrowReader reader = FlinkArrowReader.create(root, ROW_TYPE);
			assertEquals(expected.size(), reader.getRowCount());
			for (int i = 0; i < expected.size(); i++) {
				assertRowEquals("row " + i, expected.get(i), reader.read(i));
			}
		}
	}

	// ------------------------------------------------------------------------
	//  Row mode: emitted stream must match the sequential reference structurally
	//  (event types, deterministic ids and timestamps are pure functions of the
	//  event id; random contents are drawn from an unseeded RNG by design).
	// ------------------------------------------------------------------------

	@Test
	public void testRowModeMatchesSequentialReference() throws Exception {
		int numEvents = 1000;
		List<String> reference = referenceSignatures(numEvents, 0);

		List<RowData> emitted = runSource(newFunction(numEvents, -1, 64, 3), false, false);
		assertEquals(numEvents, emitted.size());
		for (int i = 0; i < numEvents; i++) {
			assertEquals("row " + i, reference.get(i), signatureOf(emitted.get(i)));
		}
	}

	@Test
	public void testGenThreadsDoNotChangeStructure() throws Exception {
		int numEvents = 2000;
		List<RowData> oneThread = runSource(newFunction(numEvents, -1, 128, 1), false, false);
		List<RowData> fourThreads = runSource(newFunction(numEvents, -1, 128, 4), false, false);
		assertEquals(oneThread.size(), fourThreads.size());
		for (int i = 0; i < oneThread.size(); i++) {
			assertEquals("row " + i, signatureOf(oneThread.get(i)), signatureOf(fourThreads.get(i)));
		}
	}

	// ------------------------------------------------------------------------
	//  Batch mode: whole Arrow batches, consumed synchronously inside collect().
	// ------------------------------------------------------------------------

	@Test
	public void testBatchModeEmitsCarriers() throws Exception {
		int numEvents = 1000;
		int batchSize = 128;
		List<String> reference = referenceSignatures(numEvents, 0);

		NexmarkColumnarSourceFunction function = newFunction(numEvents, -1, batchSize, 2);
		function.setEmitMode(SupportsAuronNative.EmitMode.BATCH);
		BatchCollectingContext ctx = new BatchCollectingContext();
		function.setRuntimeContext(mockRuntimeContext(true));
		try {
			function.run(ctx);
		} finally {
			function.close();
		}

		assertTrue("expected multiple carriers", ctx.carriers >= numEvents / batchSize);
		assertEquals(numEvents, ctx.signatures.size());
		for (int i = 0; i < numEvents; i++) {
			assertEquals("row " + i, reference.get(i), ctx.signatures.get(i));
		}
	}

	@Test
	public void testBatchModeWithoutObjectReuseFallsBackToRows() throws Exception {
		NexmarkColumnarSourceFunction function = newFunction(300, -1, 64, 2);
		function.setEmitMode(SupportsAuronNative.EmitMode.BATCH);
		List<RowData> emitted = runSource(function, false /* object reuse off */, true);
		assertEquals(300, emitted.size());
		for (RowData row : emitted) {
			assertTrue("expected plain rows, got " + row.getClass(),
					!(row instanceof AuronColumnarBatchRecord));
		}
	}

	// ------------------------------------------------------------------------
	//  Checkpoint resume: restored (count, wallclockBase) continues the stream.
	// ------------------------------------------------------------------------

	@Test
	public void testCheckpointResume() throws Exception {
		int numEvents = 1000;
		int resumeAt = 537;
		List<String> reference = referenceSignatures(numEvents, 0);

		NexmarkColumnarSourceFunction function = newFunction(numEvents, -1, 64, 2);
		InMemoryListState state = new InMemoryListState();
		state.entries.add(new long[] {resumeAt, System.currentTimeMillis()});
		function.initializeState(mockInitializationContext(state, true));
		List<RowData> emitted = runSource(function, false, true);

		assertEquals(numEvents - resumeAt, emitted.size());
		for (int i = 0; i < emitted.size(); i++) {
			assertEquals("row " + i, reference.get(resumeAt + i), signatureOf(emitted.get(i)));
		}

		// The next snapshot must record the full count.
		function.snapshotState(null);
		assertEquals(1, state.entries.size());
		assertEquals(numEvents, state.entries.get(0)[0]);
	}

	@Test
	public void testRestorePreservesEventTimeBase() throws Exception {
		// The measured (restored) job is submitted later, so its factory-built config carries a
		// newer baseTime; the restored state must pin generation to the original event-time base
		// so timestamps/watermarks continue the warmup job's timeline.
		int numEvents = 600;
		int resumeAt = 250;
		List<String> reference = referenceSignatures(numEvents, 0);

		NexmarkColumnarSourceFunction function = new NexmarkColumnarSourceFunction(
				newGeneratorConfig(numEvents, -1, BASE_TIME + 987_654_321L, false),
				ROW_TYPE, 64, 2);
		InMemoryListState state = new InMemoryListState();
		state.entries.add(new long[] {resumeAt, System.currentTimeMillis(), BASE_TIME});
		function.initializeState(mockInitializationContext(state, true));
		List<RowData> emitted = runSource(function, false, true);

		assertEquals(numEvents - resumeAt, emitted.size());
		for (int i = 0; i < emitted.size(); i++) {
			assertEquals("row " + i, reference.get(resumeAt + i), signatureOf(emitted.get(i)));
		}

		function.snapshotState(null);
		assertEquals(BASE_TIME, state.entries.get(0)[2]);
	}

	@Test
	public void testRestoreWithIncreasedParallelismRejected() throws Exception {
		// On scale-up, round-robin state redistribution leaves some subtasks with no entry; that
		// must fail loud instead of silently regenerating from zero.
		NexmarkColumnarSourceFunction function = newFunction(1000, -1, 64, 2);
		try {
			function.initializeState(mockInitializationContext(new InMemoryListState(), true));
			fail("expected IllegalStateException for a restored subtask without state");
		} catch (IllegalStateException expected) {
			assertTrue(expected.getMessage().contains("parallelism"));
		}
	}

	@Test
	public void testPhysicalDateTimeColumnMatchesNestedEventTime() throws Exception {
		// 5-column layout: trailing physical dateTime must equal the nested dateTime of the active
		// event branch (what the classic computed CASE column would produce).
		List<RowType.RowField> fields = new ArrayList<>(ROW_TYPE.getFields());
		fields.add(new RowType.RowField("dateTime", new TimestampType(3)));
		RowType rowType5 = new RowType(false, fields);

		NexmarkColumnarSourceFunction function = new NexmarkColumnarSourceFunction(
				newGeneratorConfig(500, -1), rowType5, 64, 2);
		List<RowData> emitted = runSource(function, false, true);
		assertEquals(500, emitted.size());
		int[] nestedDateTimeIndex = {6, 5, 5};
		for (RowData row : emitted) {
			assertEquals(5, row.getArity());
			int type = row.getInt(0);
			RowData nested = row.getRow(1 + type, new int[] {8, 10, 7}[type]);
			assertEquals(
					nested.getTimestamp(nestedDateTimeIndex[type], 3).getMillisecond(),
					row.getTimestamp(4, 3).getMillisecond());
		}
	}

	@Test
	public void testStopAtCapsGeneration() throws Exception {
		// stop-at below events.num (the V2 warmup pattern, without keep-alive here).
		List<RowData> emitted = runSource(newFunction(1000, 400, 64, 2), false, true);
		assertEquals(400, emitted.size());
	}

	@Test
	public void testStopAtMinusOneAcrossParallelSubtasks() throws Exception {
		// GeneratorConfig.split(n) turns the unbounded marker stop-at=-1 into 0 for all but the
		// last split (-1/n == 0 in Java); the source must reconfigure it back like the FLIP-27
		// reader does, or subtasks 0..n-2 emit nothing.
		int numEvents = 1000;
		int subtasks = 4;
		int total = 0;
		for (int idx = 0; idx < subtasks; idx++) {
			NexmarkColumnarSourceFunction function = newFunction(numEvents, -1, 64, 2);
			function.setRuntimeContext(mockRuntimeContext(false, subtasks, idx));
			RowCollectingContext ctx = new RowCollectingContext();
			try {
				function.run(ctx);
			} finally {
				function.close();
			}
			assertEquals("subtask " + idx, numEvents / subtasks, ctx.rows.size());
			total += ctx.rows.size();
		}
		assertEquals(numEvents, total);
	}

	@Test
	public void testKeepAliveIdlesUntilCancel() throws Exception {
		// The V2 warmup pattern: stop-at < events.num with keep-alive=true. The source must idle
		// after the stop-at events (so the driver can take a checkpoint) until cancelled.
		int stopAt = 300;
		NexmarkColumnarSourceFunction function = new NexmarkColumnarSourceFunction(
				newGeneratorConfig(1000, stopAt, BASE_TIME, true), ROW_TYPE, 64, 2);
		function.setRuntimeContext(mockRuntimeContext(false));
		RowCollectingContext ctx = new RowCollectingContext();
		AtomicReference<Exception> error = new AtomicReference<>();
		Thread runner = new Thread(() -> {
			try {
				function.run(ctx);
			} catch (Exception e) {
				error.set(e);
			}
		});
		runner.start();

		long deadline = System.currentTimeMillis() + 30_000;
		while (sizeOf(ctx) < stopAt && System.currentTimeMillis() < deadline) {
			Thread.sleep(10);
		}
		assertEquals(stopAt, sizeOf(ctx));
		// Give the source time to (incorrectly) finish; it must still be idling.
		Thread.sleep(500);
		assertTrue("source finished instead of idling in keep-alive", runner.isAlive());
		assertEquals(stopAt, sizeOf(ctx));

		function.cancel();
		runner.join(10_000);
		assertTrue("source did not terminate after cancel", !runner.isAlive());
		if (error.get() != null) {
			throw error.get();
		}
		function.close();
	}

	private static int sizeOf(RowCollectingContext ctx) {
		synchronized (ctx.getCheckpointLock()) {
			return ctx.rows.size();
		}
	}

	@Test
	public void testCancelTerminatesPromptly() throws Exception {
		NexmarkColumnarSourceFunction function = newFunction(1_000_000_000L, -1, 256, 2);
		function.setRuntimeContext(mockRuntimeContext(false));
		RowCollectingContext ctx = new RowCollectingContext();
		Thread runner = new Thread(() -> {
			try {
				function.run(ctx);
			} catch (Exception e) {
				// ignored: cancellation path
			}
		});
		runner.start();
		while (ctx.rows.isEmpty()) {
			Thread.sleep(10);
		}
		function.cancel();
		runner.join(10_000);
		assertTrue("source did not terminate after cancel", !runner.isAlive());
		function.close();
	}

	// ------------------------------------------------------------------------
	//  Helpers
	// ------------------------------------------------------------------------

	private static GeneratorConfig newGeneratorConfig(long numEvents, long stopAt) {
		return newGeneratorConfig(numEvents, stopAt, BASE_TIME, false);
	}

	private static GeneratorConfig newGeneratorConfig(
			long numEvents, long stopAt, long baseTime, boolean keepAlive) {
		NexmarkConfiguration conf = new NexmarkConfiguration();
		conf.numEventGenerators = 1;
		conf.numEvents = numEvents;
		conf.stopAtEvent = stopAt;
		conf.isSourceKeepAlive = keepAlive;
		return new GeneratorConfig(conf, baseTime, 1, numEvents, stopAt, 1);
	}

	private static NexmarkColumnarSourceFunction newFunction(
			long numEvents, long stopAt, int batchSize, int genThreads) {
		return new NexmarkColumnarSourceFunction(
				newGeneratorConfig(numEvents, stopAt), ROW_TYPE, batchSize, genThreads);
	}

	/** Structural signatures (type, event timestamp, deterministic id) of a sequential run. */
	private static List<String> referenceSignatures(long numEvents, long startCount) {
		NexmarkGenerator generator =
				new NexmarkGenerator(newGeneratorConfig(numEvents, -1), startCount, System.currentTimeMillis());
		RowDataEventDeserializer deserializer = new RowDataEventDeserializer();
		List<String> signatures = new ArrayList<>();
		while (generator.hasNext()) {
			signatures.add(signatureOf(deserializer.deserialize(generator.nextEvent().event)));
		}
		return signatures;
	}

	/**
	 * Extracts the parts of a row that are pure functions of the event id: the event type, the
	 * event timestamp, and person/auction ids. Random contents (names, extras, bid targets...)
	 * intentionally come from an unseeded RNG, matching the row-based connector.
	 */
	private static String signatureOf(RowData row) {
		int type = row.getInt(0);
		switch (type) {
			case 0: {
				RowData person = row.getRow(1, 8);
				return "P|" + person.getLong(0) + "|" + person.getTimestamp(6, 3).getMillisecond();
			}
			case 1: {
				RowData auction = row.getRow(2, 10);
				return "A|" + auction.getLong(0) + "|" + auction.getTimestamp(5, 3).getMillisecond();
			}
			case 2: {
				RowData bid = row.getRow(3, 7);
				return "B|" + bid.getTimestamp(5, 3).getMillisecond();
			}
			default:
				throw new IllegalStateException("unknown event type " + type);
		}
	}

	private static void assertRowEquals(String context, RowData expected, RowData actual) {
		assertEquals(context + " event_type", expected.getInt(0), actual.getInt(0));
		int[] arities = {0, 8, 10, 7};
		for (int field = 1; field <= 3; field++) {
			if (expected.isNullAt(field)) {
				assertTrue(context + " field " + field + " should be null", actual.isNullAt(field));
				continue;
			}
			RowData expectedNested = expected.getRow(field, arities[field]);
			RowData actualNested = actual.getRow(field, arities[field]);
			RowType nestedType = (RowType) ROW_TYPE.getTypeAt(field);
			for (int i = 0; i < arities[field]; i++) {
				String fieldContext = context + " field " + field + "." + nestedType.getFieldNames().get(i);
				switch (nestedType.getTypeAt(i).getTypeRoot()) {
					case BIGINT:
						assertEquals(fieldContext, expectedNested.getLong(i), actualNested.getLong(i));
						break;
					case VARCHAR:
						assertEquals(fieldContext,
								Objects.toString(expectedNested.getString(i)),
								Objects.toString(actualNested.getString(i)));
						break;
					case TIMESTAMP_WITHOUT_TIME_ZONE:
						assertEquals(fieldContext,
								expectedNested.getTimestamp(i, 3).getMillisecond(),
								actualNested.getTimestamp(i, 3).getMillisecond());
						break;
					default:
						fail("unexpected type in schema: " + nestedType.getTypeAt(i));
				}
			}
		}
	}

	private static List<RowData> runSource(
			NexmarkColumnarSourceFunction function, boolean objectReuse, boolean closeAfter)
			throws Exception {
		function.setRuntimeContext(mockRuntimeContext(objectReuse));
		RowCollectingContext ctx = new RowCollectingContext();
		try {
			function.run(ctx);
		} finally {
			function.close();
		}
		return ctx.rows;
	}

	private static RuntimeContext mockRuntimeContext(boolean objectReuse) {
		return mockRuntimeContext(objectReuse, 1, 0);
	}

	private static RuntimeContext mockRuntimeContext(boolean objectReuse, int subtasks, int index) {
		ExecutionConfig executionConfig = new ExecutionConfig();
		if (objectReuse) {
			executionConfig.enableObjectReuse();
		}
		RuntimeContext context = mock(RuntimeContext.class);
		when(context.getNumberOfParallelSubtasks()).thenReturn(subtasks);
		when(context.getIndexOfThisSubtask()).thenReturn(index);
		when(context.getExecutionConfig()).thenReturn(executionConfig);
		return context;
	}

	@SuppressWarnings("unchecked")
	private static FunctionInitializationContext mockInitializationContext(
			InMemoryListState state, boolean restored) throws Exception {
		OperatorStateStore store = mock(OperatorStateStore.class);
		when(store.getListState(any(ListStateDescriptor.class))).thenReturn(state);
		FunctionInitializationContext context = mock(FunctionInitializationContext.class);
		when(context.getOperatorStateStore()).thenReturn(store);
		when(context.isRestored()).thenReturn(restored);
		return context;
	}

	/** Minimal in-memory {@link ListState} for state restore tests. */
	private static final class InMemoryListState implements ListState<long[]> {
		final List<long[]> entries = new ArrayList<>();

		@Override
		public Iterable<long[]> get() {
			return entries;
		}

		@Override
		public void add(long[] value) {
			entries.add(value);
		}

		@Override
		public void update(List<long[]> values) {
			entries.clear();
			entries.addAll(values);
		}

		@Override
		public void addAll(List<long[]> values) {
			entries.addAll(values);
		}

		@Override
		public void clear() {
			entries.clear();
		}
	}

	/** Collects emitted rows (PER_ROW mode). */
	private static class RowCollectingContext implements SourceFunction.SourceContext<RowData> {
		final List<RowData> rows = new ArrayList<>();
		private final Object lock = new Object();

		@Override
		public void collect(RowData element) {
			rows.add(element);
		}

		@Override
		public void collectWithTimestamp(RowData element, long timestamp) {
			throw new UnsupportedOperationException();
		}

		@Override
		public void emitWatermark(Watermark mark) {}

		@Override
		public void markAsTemporarilyIdle() {}

		@Override
		public Object getCheckpointLock() {
			return lock;
		}

		@Override
		public void close() {}
	}

	/**
	 * Consumes {@link AuronColumnarBatchRecord} carriers synchronously inside {@code collect()}
	 * (mirroring the chained Auron consumer contract: the root may be reused right after collect
	 * returns, so everything needed must be copied out here).
	 */
	private static final class BatchCollectingContext extends RowCollectingContext {
		final List<String> signatures = new ArrayList<>();
		int carriers;

		@Override
		public void collect(RowData element) {
			assertTrue("expected a columnar carrier, got " + element.getClass(),
					element instanceof AuronColumnarBatchRecord);
			AuronColumnarBatchRecord carrier = (AuronColumnarBatchRecord) element;
			carriers++;
			FlinkArrowReader reader = FlinkArrowReader.create(carrier.getRoot(), ROW_TYPE);
			int rowCount = reader.getRowCount();
			assertEquals(carrier.getRowCount(), rowCount);
			for (int i = 0; i < rowCount; i++) {
				signatures.add(signatureOf(reader.read(i)));
			}
			carrier.release();
		}
	}

}
