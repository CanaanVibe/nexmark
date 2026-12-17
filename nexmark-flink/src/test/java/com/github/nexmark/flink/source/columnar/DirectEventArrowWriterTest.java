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
import com.github.nexmark.flink.generator.model.RawEvent;
import com.github.nexmark.flink.model.Auction;
import com.github.nexmark.flink.model.Bid;
import com.github.nexmark.flink.model.Person;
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

	/**
	 * One writer and one root reused across batches of very different sizes (including batches
	 * larger than the initial staging arrays, 8192 rows) and an empty batch, each compared against
	 * the reference path both cell by cell and on the whole-root text dump. Some strings are made
	 * non-ASCII or empty to cover the UTF-8 fallback and zero-length slots.
	 */
	@Test
	public void testReusedWriterAcrossBatchSizesMatchesReference() {
		int[] sizes = {8192, 3, 20000, 0, 1, 9000, 5000};
		for (boolean withEventTime : new boolean[] {false, true}) {
			RowType rowType = withEventTime ? ROW_TYPE_5 : ROW_TYPE_4;
			try (BufferAllocator allocator = new RootAllocator();
					VectorSchemaRoot directRoot =
							VectorSchemaRoot.create(FlinkArrowUtils.toArrowSchema(rowType), allocator)) {
				DirectEventArrowWriter directWriter = new DirectEventArrowWriter(directRoot, withEventTime);
				for (int size : sizes) {
					List<NexmarkGenerator.NextEvent> events = generateEvents(Math.max(size, 1)).subList(0, size);
					for (int i = 0; i < events.size(); i++) {
						NexmarkGenerator.NextEvent next = events.get(i);
						if (i % 7 == 0 && next.event.bid != null) {
							next.event.bid.extra = "bid-\u00e9\u4e2d\ud83d\ude00-" + i;
						}
						if (i % 11 == 0 && next.event.bid != null) {
							next.event.bid.channel = "";
						}
						if (next.event.newPerson != null && i % 2 == 0) {
							next.event.newPerson.name = "\u00fc" + next.event.newPerson.name;
						}
					}
					compareBatch(allocator, events, rowType, withEventTime, directWriter, directRoot);
				}
			}
		}
	}

	private static void compareBatch(
			BufferAllocator allocator,
			List<NexmarkGenerator.NextEvent> events,
			RowType rowType,
			boolean withEventTime,
			DirectEventArrowWriter directWriter,
			VectorSchemaRoot directRoot) {
		RowDataEventDeserializer deserializer = new RowDataEventDeserializer();
		try (VectorSchemaRoot referenceRoot =
				VectorSchemaRoot.create(FlinkArrowUtils.toArrowSchema(rowType), allocator)) {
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

			directWriter.reset();
			for (NexmarkGenerator.NextEvent next : events) {
				directWriter.write(next);
			}
			directWriter.finish();

			String ctx = "batch of " + events.size();
			assertEquals(ctx, referenceRoot.getRowCount(), directRoot.getRowCount());
			FlinkArrowReader referenceReader = FlinkArrowReader.create(referenceRoot, rowType);
			FlinkArrowReader directReader = FlinkArrowReader.create(directRoot, rowType);
			for (int i = 0; i < events.size(); i++) {
				assertRowEquals(ctx + " row " + i, rowType, referenceReader.read(i), directReader.read(i));
			}
			assertEquals(ctx, referenceRoot.contentToTSVString(), directRoot.contentToTSVString());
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

	// ---------------------------------------------------------------------------------------------
	// Byte-form generation (NexmarkGenerator.nextRawEvent) must produce the same events as the
	// Event path: same random draws in the same order, so equal seeds give equal values.
	// ---------------------------------------------------------------------------------------------

	private static GeneratorConfig config(int numEvents, int personBytes, int auctionBytes, int bidBytes) {
		NexmarkConfiguration conf = new NexmarkConfiguration();
		conf.numEventGenerators = 1;
		conf.numEvents = numEvents;
		conf.avgPersonByteSize = personBytes;
		conf.avgAuctionByteSize = auctionBytes;
		conf.avgBidByteSize = bidBytes;
		return new GeneratorConfig(conf, BASE_TIME, 1, numEvents, -1, 1);
	}

	/**
	 * Field by field against the Event path, for several seeds, start offsets and extra sizes:
	 * the defaults, zero (extra is always empty), and sizes above half the shared extra text, which
	 * makes the generator build the extra bytes itself instead of slicing the shared text.
	 */
	@Test
	public void testRawEventsEqualEventPath() {
		int[][] sizes = {{200, 500, 100}, {0, 0, 0}, {1, 3, 2}, {700_000, 600_000, 550_000}};
		int checked = 0;
		int[] perType = new int[3];
		for (int[] size : sizes) {
			boolean huge = size[0] > 1000;
			int n = huge ? 120 : 20_000;
			GeneratorConfig config = config(n, size[0], size[1], size[2]);
			for (long seed : new long[] {1L, 42L, -7L}) {
				for (long start : new long[] {0L, 37L}) {
					NexmarkGenerator events = new NexmarkGenerator(config, start, BASE_TIME, seed);
					NexmarkGenerator raws = new NexmarkGenerator(config, start, BASE_TIME, seed);
					RawEvent raw = new RawEvent();
					while (events.hasNext()) {
						NexmarkGenerator.NextEvent next = events.nextEvent();
						raws.nextRawEvent(raw);
						String ctx = "seed " + seed + " start " + start + " sizes "
								+ java.util.Arrays.toString(size) + " event " + checked;
						assertRawEquals(ctx, next, raw);
						perType[raw.type]++;
						checked++;
					}
					assertEquals(events.getEventsCountSoFar(), raws.getEventsCountSoFar());
				}
			}
		}
		// Not vacuous: every event type was compared, many times.
		for (int t = 0; t < 3; t++) {
			assertTrue("type " + t + " compared " + perType[t] + " times", perType[t] > 100);
		}
	}

	/** The Arrow batch built from raw events is cell-identical to the one built from Events. */
	@Test
	public void testRawWriteMatchesEventWriteAcrossBatches() {
		GeneratorConfig config = config(60_000, 200, 500, 100);
		for (boolean withEventTime : new boolean[] {false, true}) {
			RowType rowType = withEventTime ? ROW_TYPE_5 : ROW_TYPE_4;
			NexmarkGenerator events = new NexmarkGenerator(config, 0, BASE_TIME, 99L);
			NexmarkGenerator raws = new NexmarkGenerator(config, 0, BASE_TIME, 99L);
			RawEvent raw = new RawEvent();
			try (BufferAllocator allocator = new RootAllocator();
					VectorSchemaRoot eventRoot =
							VectorSchemaRoot.create(FlinkArrowUtils.toArrowSchema(rowType), allocator);
					VectorSchemaRoot rawRoot =
							VectorSchemaRoot.create(FlinkArrowUtils.toArrowSchema(rowType), allocator)) {
				DirectEventArrowWriter eventWriter = new DirectEventArrowWriter(eventRoot, withEventTime);
				DirectEventArrowWriter rawWriter = new DirectEventArrowWriter(rawRoot, withEventTime);
				for (int batch : new int[] {8192, 3, 20000, 0, 1, 9000}) {
					eventWriter.reset();
					rawWriter.reset();
					for (int i = 0; i < batch; i++) {
						eventWriter.write(events.nextEvent());
						raws.nextRawEvent(raw);
						rawWriter.write(raw);
					}
					eventWriter.finish();
					rawWriter.finish();
					assertEquals(batch, rawRoot.getRowCount());
					assertEquals("batch of " + batch, eventRoot.contentToTSVString(), rawRoot.contentToTSVString());
				}
			}
		}
	}

	private static void assertRawEquals(String ctx, NexmarkGenerator.NextEvent next, RawEvent raw) {
		assertEquals(ctx + " type", next.event.type.value, raw.type);
		assertEquals(ctx + " wallclock", next.wallclockTimestamp, raw.wallclockTimestamp);
		assertEquals(ctx + " eventTimestamp", next.eventTimestamp, raw.eventTimestamp);
		assertEquals(ctx + " watermark", next.watermark, raw.watermark);
		switch (raw.type) {
			case RawEvent.PERSON: {
				Person p = next.event.newPerson;
				assertEquals(ctx, p.id, raw.personId);
				assertEquals(ctx, p.name, raw.personName.toString());
				assertEquals(ctx, p.emailAddress, raw.personEmail.toString());
				assertEquals(ctx, p.creditCard, raw.personCreditCard.toString());
				assertEquals(ctx, p.city, raw.personCity.toString());
				assertEquals(ctx, p.state, raw.personState.toString());
				assertEquals(ctx, p.dateTime.toEpochMilli(), raw.eventTimestamp);
				assertEquals(ctx, p.extra, raw.personExtra.toString());
				break;
			}
			case RawEvent.AUCTION: {
				Auction a = next.event.newAuction;
				assertEquals(ctx, a.id, raw.auctionId);
				assertEquals(ctx, a.itemName, raw.auctionItemName.toString());
				assertEquals(ctx, a.description, raw.auctionDescription.toString());
				assertEquals(ctx, a.initialBid, raw.auctionInitialBid);
				assertEquals(ctx, a.reserve, raw.auctionReserve);
				assertEquals(ctx, a.dateTime.toEpochMilli(), raw.eventTimestamp);
				assertEquals(ctx, a.expires.toEpochMilli(), raw.auctionExpires);
				assertEquals(ctx, a.seller, raw.auctionSeller);
				assertEquals(ctx, a.category, raw.auctionCategory);
				assertEquals(ctx, a.extra, raw.auctionExtra.toString());
				break;
			}
			case RawEvent.BID: {
				Bid b = next.event.bid;
				assertEquals(ctx, b.auction, raw.bidAuction);
				assertEquals(ctx, b.bidder, raw.bidBidder);
				assertEquals(ctx, b.price, raw.bidPrice);
				assertEquals(ctx, b.channel, raw.bidChannel.toString());
				assertEquals(ctx, b.url, raw.bidUrl.toString());
				assertEquals(ctx, b.dateTime.toEpochMilli(), raw.eventTimestamp);
				assertEquals(ctx, b.extra, raw.bidExtra.toString());
				break;
			}
			default:
				fail(ctx + " unknown type " + raw.type);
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
