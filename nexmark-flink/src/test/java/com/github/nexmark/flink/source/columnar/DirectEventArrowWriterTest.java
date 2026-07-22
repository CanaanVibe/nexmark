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
import org.apache.auron.flink.arrow.FlinkArrowReader;
import org.apache.auron.flink.arrow.FlinkArrowUtils;
import org.apache.auron.flink.arrow.FlinkArrowWriter;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;

import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Proves {@link DirectEventArrowWriter} produces batches field-identical to the reference path
 * ({@link RowDataEventDeserializer} + {@link FlinkArrowWriter}) for the same event objects, and
 * that root reuse across {@link DirectEventArrowWriter#reset()} does not bleed values between
 * batches (inactive structs rely on zeroed validity buffers).
 */
public class DirectEventArrowWriterTest {

	private static final long BASE_TIME = 1_600_000_000_000L;

	private static final RowType ROW_TYPE_4 = (RowType)
			NexmarkTableSource.RESOLVED_SCHEMA.toPhysicalRowDataType().getLogicalType();

	private static final RowType ROW_TYPE_5 = rowType5();

	private static RowType rowType5() {
		List<RowType.RowField> fields = new ArrayList<>(ROW_TYPE_4.getFields());
		fields.add(new RowType.RowField("dateTime", new TimestampType(3)));
		return new RowType(false, fields);
	}

	/** Generates {@code n} events (1:3:46 mix covers all three types well before n=100). */
	private static List<NexmarkGenerator.NextEvent> generateEvents(int n) {
		NexmarkConfiguration conf = new NexmarkConfiguration();
		conf.numEventGenerators = 1;
		conf.numEvents = n;
		GeneratorConfig config = new GeneratorConfig(conf, BASE_TIME, 1, n, -1, 1);
		NexmarkGenerator generator = new NexmarkGenerator(config);
		List<NexmarkGenerator.NextEvent> events = new ArrayList<>(n);
		while (generator.hasNext()) {
			events.add(generator.nextEvent());
		}
		return events;
	}

	@Test
	public void testFieldIdenticalToReferencePath() {
		compareAgainstReference(2000, false);
	}

	@Test
	public void testFieldIdenticalWithPhysicalDateTimeColumn() {
		compareAgainstReference(2000, true);
	}

	private static void compareAgainstReference(int numEvents, boolean withEventTime) {
		List<NexmarkGenerator.NextEvent> events = generateEvents(numEvents);
		RowType rowType = withEventTime ? ROW_TYPE_5 : ROW_TYPE_4;
		RowDataEventDeserializer deserializer = new RowDataEventDeserializer();

		try (BufferAllocator allocator = new RootAllocator();
				VectorSchemaRoot referenceRoot =
						VectorSchemaRoot.create(FlinkArrowUtils.toArrowSchema(rowType), allocator);
				VectorSchemaRoot directRoot =
						VectorSchemaRoot.create(FlinkArrowUtils.toArrowSchema(rowType), allocator)) {

			// Reference: Event -> GenericRowData -> FlinkArrowWriter (the classic path).
			FlinkArrowWriter referenceWriter = FlinkArrowWriter.create(referenceRoot, rowType);
			for (NexmarkGenerator.NextEvent next : events) {
				RowData row = deserializer.deserialize(next.event);
				if (withEventTime) {
					GenericRowData base = (GenericRowData) row;
					GenericRowData withTime = new GenericRowData(5);
					for (int f = 0; f < 4; f++) {
						withTime.setField(f, base.getField(f));
					}
					withTime.setField(4, TimestampData.fromEpochMillis(next.eventTimestamp));
					row = withTime;
				}
				referenceWriter.write(row);
			}
			referenceWriter.finish();

			// Direct: Event -> Arrow, no RowData.
			DirectEventArrowWriter directWriter = new DirectEventArrowWriter(directRoot, withEventTime);
			directWriter.reset();
			for (NexmarkGenerator.NextEvent next : events) {
				directWriter.write(next);
			}
			directWriter.finish();

			assertEquals(numEvents, directRoot.getRowCount());
			assertEquals(referenceRoot.getRowCount(), directRoot.getRowCount());

			FlinkArrowReader referenceReader = FlinkArrowReader.create(referenceRoot, rowType);
			FlinkArrowReader directReader = FlinkArrowReader.create(directRoot, rowType);
			for (int i = 0; i < numEvents; i++) {
				assertRowEquals("row " + i, rowType, referenceReader.read(i), directReader.read(i));
			}
		}
	}

	@Test
	public void testRootReuseDoesNotBleedAcrossBatches() {
		List<NexmarkGenerator.NextEvent> events = generateEvents(200);
		// Event ids: rem < 1 -> person, rem < 4 -> auction, else bid (1:3:46 proportions).
		NexmarkGenerator.NextEvent personEvent = firstOfType(events, 0);
		NexmarkGenerator.NextEvent auctionEvent = firstOfType(events, 1);
		NexmarkGenerator.NextEvent bidEvent = firstOfType(events, 2);

		try (BufferAllocator allocator = new RootAllocator();
				VectorSchemaRoot root =
						VectorSchemaRoot.create(FlinkArrowUtils.toArrowSchema(ROW_TYPE_4), allocator)) {
			DirectEventArrowWriter writer = new DirectEventArrowWriter(root, false);

			// Batch 1: person then auction at indexes 0/1 — populates both structs.
			writer.reset();
			writer.write(personEvent);
			writer.write(auctionEvent);
			writer.finish();
			assertEquals(2, root.getRowCount());

			// Batch 2: a single bid at index 0 — person/auction must read NULL again.
			writer.reset();
			writer.write(bidEvent);
			writer.finish();
			assertEquals(1, root.getRowCount());

			FlinkArrowReader reader = FlinkArrowReader.create(root, ROW_TYPE_4);
			RowData row = reader.read(0);
			assertEquals(2, row.getInt(0));
			assertTrue("person must be null after reuse", row.isNullAt(1));
			assertTrue("auction must be null after reuse", row.isNullAt(2));
			assertTrue("bid must be present", !row.isNullAt(3));
			assertEquals(bidEvent.event.bid.price, row.getRow(3, 7).getLong(2));
		}
	}

	private static NexmarkGenerator.NextEvent firstOfType(
			List<NexmarkGenerator.NextEvent> events, int type) {
		for (NexmarkGenerator.NextEvent next : events) {
			if (next.event.type.value == type) {
				return next;
			}
		}
		throw new IllegalStateException("no event of type " + type + " in the sample");
	}

	private static void assertRowEquals(String context, RowType rowType, RowData expected, RowData actual) {
		assertEquals(context + " event_type", expected.getInt(0), actual.getInt(0));
		int[] arities = {0, 8, 10, 7};
		for (int field = 1; field <= 3; field++) {
			if (expected.isNullAt(field)) {
				assertTrue(context + " field " + field + " should be null", actual.isNullAt(field));
				continue;
			}
			assertTrue(context + " field " + field + " should be non-null", !actual.isNullAt(field));
			RowData expectedNested = expected.getRow(field, arities[field]);
			RowData actualNested = actual.getRow(field, arities[field]);
			RowType nestedType = (RowType) rowType.getTypeAt(field);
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
		if (rowType.getFieldCount() == 5) {
			assertEquals(context + " dateTime",
					expected.getTimestamp(4, 3).getMillisecond(),
					actual.getTimestamp(4, 3).getMillisecond());
		}
	}
}
