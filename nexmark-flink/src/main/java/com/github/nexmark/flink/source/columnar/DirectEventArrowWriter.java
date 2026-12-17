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

import com.github.nexmark.flink.generator.NexmarkGenerator;
import com.github.nexmark.flink.generator.model.RawEvent;
import com.github.nexmark.flink.model.Auction;
import com.github.nexmark.flink.model.Bid;
import com.github.nexmark.flink.model.Event;
import com.github.nexmark.flink.model.Person;

import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.vector.BaseFixedWidthVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.StructVector;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;

/**
 * Writes Nexmark {@link Event}s straight into the Arrow vectors of a {@link VectorSchemaRoot},
 * bypassing the {@code Event -> GenericRowData -> FlinkArrowWriter} intermediate layer entirely.
 *
 * <p>The schema is a sparse union of three event types: every row fills {@code event_type}, the
 * top-level {@code dateTime} and the children of exactly ONE of the three nested structs. Writing
 * the children cell by cell through Arrow's {@code setSafe} is therefore expensive in two ways:
 *
 * <ul>
 *   <li>a variable-width vector needs an offset entry for every row, so each write into a string
 *       column first back-fills the offsets of all rows of the other two event types since the
 *       previous write ({@code BaseVariableWidthVector.fillHoles}, one bounds-checked {@code
 *       setBytes} per hole). With 13 string columns this was ~24% of the source's CPU;</li>
 *   <li>every {@code setSafe} pays a capacity check plus ArrowBuf bounds checks.</li>
 * </ul>
 *
 * <p>So the 13 string columns and the 13 eight-byte columns (BIGINT and TIMESTAMP(µs)) of the
 * nested structs are staged in plain Java arrays — values, offsets, validity bits — and copied
 * into the Arrow buffers once per batch in {@link #finish()}. Holes cost one {@code int} store each
 * in a tight loop; there are no per-cell Arrow calls left for these columns. Each string column's
 * {@code lastSet} is published before {@code setRowCount}, so Arrow's own {@code fillHoles} has
 * nothing left to do.
 *
 * <p>Output is field-identical to the classic path: same Arrow schema (via {@code
 * FlinkArrowUtils.toArrowSchema} — timestamps in microseconds), same values (timestamps are {@code
 * Instant.toEpochMilli() * 1000}). Verified by DirectEventArrowWriterTest against the reference
 * path on the same event objects.
 *
 * <p>Not thread-safe; one instance per worker/root pair. {@link #reset()} before each batch,
 * {@link #write} per event, {@link #finish()} to publish the row count.
 */
final class DirectEventArrowWriter {

	private final VectorSchemaRoot root;
	private final IntVector eventType;

	private final StructVector person;
	private final LongColumn personId;
	private final StringColumn personName;
	private final StringColumn personEmail;
	private final StringColumn personCreditCard;
	private final StringColumn personCity;
	private final StringColumn personState;
	private final LongColumn personDateTime;
	private final StringColumn personExtra;

	private final StructVector auction;
	private final LongColumn auctionId;
	private final StringColumn auctionItemName;
	private final StringColumn auctionDescription;
	private final LongColumn auctionInitialBid;
	private final LongColumn auctionReserve;
	private final LongColumn auctionDateTime;
	private final LongColumn auctionExpires;
	private final LongColumn auctionSeller;
	private final LongColumn auctionCategory;
	private final StringColumn auctionExtra;

	private final StructVector bid;
	private final LongColumn bidAuction;
	private final LongColumn bidBidder;
	private final LongColumn bidPrice;
	private final StringColumn bidChannel;
	private final StringColumn bidUrl;
	private final LongColumn bidDateTime;
	private final StringColumn bidExtra;

	private final StringColumn[] stringColumns;
	private final LongColumn[] longColumns;

	/** Non-null only for the 5-column layout with the physical top-level dateTime column. */
	private final LongColumn eventTime;

	private int rowCount;

	DirectEventArrowWriter(VectorSchemaRoot root, boolean hasEventTimeColumn) {
		this.root = root;
		this.eventType = (IntVector) root.getVector(0);

		this.person = (StructVector) root.getVector(1);
		List<FieldVector> p = person.getChildrenFromFields();
		this.personId = new LongColumn(p.get(0));
		this.personName = new StringColumn(p.get(1));
		this.personEmail = new StringColumn(p.get(2));
		this.personCreditCard = new StringColumn(p.get(3));
		this.personCity = new StringColumn(p.get(4));
		this.personState = new StringColumn(p.get(5));
		this.personDateTime = new LongColumn(p.get(6));
		this.personExtra = new StringColumn(p.get(7));

		this.auction = (StructVector) root.getVector(2);
		List<FieldVector> a = auction.getChildrenFromFields();
		this.auctionId = new LongColumn(a.get(0));
		this.auctionItemName = new StringColumn(a.get(1));
		this.auctionDescription = new StringColumn(a.get(2));
		this.auctionInitialBid = new LongColumn(a.get(3));
		this.auctionReserve = new LongColumn(a.get(4));
		this.auctionDateTime = new LongColumn(a.get(5));
		this.auctionExpires = new LongColumn(a.get(6));
		this.auctionSeller = new LongColumn(a.get(7));
		this.auctionCategory = new LongColumn(a.get(8));
		this.auctionExtra = new StringColumn(a.get(9));

		this.bid = (StructVector) root.getVector(3);
		List<FieldVector> b = bid.getChildrenFromFields();
		this.bidAuction = new LongColumn(b.get(0));
		this.bidBidder = new LongColumn(b.get(1));
		this.bidPrice = new LongColumn(b.get(2));
		this.bidChannel = new StringColumn(b.get(3));
		this.bidUrl = new StringColumn(b.get(4));
		this.bidDateTime = new LongColumn(b.get(5));
		this.bidExtra = new StringColumn(b.get(6));

		this.eventTime = hasEventTimeColumn ? new LongColumn(root.getVector(4)) : null;

		this.stringColumns = new StringColumn[] {
			personName, personEmail, personCreditCard, personCity, personState, personExtra,
			auctionItemName, auctionDescription, auctionExtra,
			bidChannel, bidUrl, bidExtra
		};
		LongColumn[] longs = new LongColumn[] {
			personId, personDateTime,
			auctionId, auctionInitialBid, auctionReserve, auctionDateTime, auctionExpires,
			auctionSeller, auctionCategory,
			bidAuction, bidBidder, bidPrice, bidDateTime,
			eventTime
		};
		this.longColumns = eventTime != null ? longs : Arrays.copyOf(longs, longs.length - 1);

		for (FieldVector vector : root.getFieldVectors()) {
			vector.allocateNew();
		}
	}

	/** Clears all vectors (zeroing validity buffers, so untouched slots read as NULL). */
	void reset() {
		root.setRowCount(0);
		for (FieldVector vector : root.getFieldVectors()) {
			vector.reset();
		}
		for (StringColumn c : stringColumns) {
			c.reset();
		}
		for (LongColumn c : longColumns) {
			c.reset();
		}
		rowCount = 0;
	}

	/** Writes one event; the two inactive nested structs stay NULL without touching a child. */
	void write(NexmarkGenerator.NextEvent next) {
		final int idx = rowCount;
		final Event event = next.event;
		eventType.setSafe(idx, event.type.value);
		switch (event.type) {
			case PERSON:
				writePerson(idx, event.newPerson);
				break;
			case AUCTION:
				writeAuction(idx, event.newAuction);
				break;
			case BID:
				writeBid(idx, event.bid);
				break;
			default:
				throw new IllegalStateException("Unknown event type " + event.type);
		}
		if (eventTime != null) {
			// Same value the classic computed CASE column derives (all nested dateTime fields
			// carry the adjusted event timestamp, millisecond precision).
			eventTime.set(idx, next.eventTimestamp * 1000L);
		}
		rowCount++;
	}

	/**
	 * Writes one event generated in byte form ({@link NexmarkGenerator#nextRawEvent}): string
	 * fields are copied with one {@code arraycopy} each instead of character by character, and no
	 * {@code Event} / {@code String} objects exist. Produces the same cells as {@link
	 * #write(NexmarkGenerator.NextEvent)} for the same values.
	 */
	void write(RawEvent e) {
		final int idx = rowCount;
		eventType.setSafe(idx, e.type);
		final long dateTime = e.eventTimestamp * 1000L;
		switch (e.type) {
			case RawEvent.PERSON:
				person.setIndexDefined(idx);
				personId.set(idx, e.personId);
				personName.set(idx, e.personName);
				personEmail.set(idx, e.personEmail);
				personCreditCard.set(idx, e.personCreditCard);
				personCity.set(idx, e.personCity);
				personState.set(idx, e.personState);
				personDateTime.set(idx, dateTime);
				personExtra.set(idx, e.personExtra);
				break;
			case RawEvent.AUCTION:
				auction.setIndexDefined(idx);
				auctionId.set(idx, e.auctionId);
				auctionItemName.set(idx, e.auctionItemName);
				auctionDescription.set(idx, e.auctionDescription);
				auctionInitialBid.set(idx, e.auctionInitialBid);
				auctionReserve.set(idx, e.auctionReserve);
				auctionDateTime.set(idx, dateTime);
				auctionExpires.set(idx, e.auctionExpires * 1000L);
				auctionSeller.set(idx, e.auctionSeller);
				auctionCategory.set(idx, e.auctionCategory);
				auctionExtra.set(idx, e.auctionExtra);
				break;
			case RawEvent.BID:
				bid.setIndexDefined(idx);
				bidAuction.set(idx, e.bidAuction);
				bidBidder.set(idx, e.bidBidder);
				bidPrice.set(idx, e.bidPrice);
				bidChannel.set(idx, e.bidChannel);
				bidUrl.set(idx, e.bidUrl);
				bidDateTime.set(idx, dateTime);
				bidExtra.set(idx, e.bidExtra);
				break;
			default:
				throw new IllegalStateException("Unknown event type " + e.type);
		}
		if (eventTime != null) {
			eventTime.set(idx, dateTime);
		}
		rowCount++;
	}

	/**
	 * Copies the staged columns into the Arrow buffers and publishes the batch row count
	 * (propagates value counts to all vectors and children).
	 */
	void finish() {
		for (StringColumn c : stringColumns) {
			c.flush(rowCount);
		}
		for (LongColumn c : longColumns) {
			c.flush(rowCount);
		}
		root.setRowCount(rowCount);
	}

	int getRowCount() {
		return rowCount;
	}

	private void writePerson(int idx, Person p) {
		person.setIndexDefined(idx);
		personId.set(idx, p.id);
		personName.set(idx, p.name);
		personEmail.set(idx, p.emailAddress);
		personCreditCard.set(idx, p.creditCard);
		personCity.set(idx, p.city);
		personState.set(idx, p.state);
		personDateTime.set(idx, micros(p.dateTime));
		personExtra.set(idx, p.extra);
	}

	private void writeAuction(int idx, Auction a) {
		auction.setIndexDefined(idx);
		auctionId.set(idx, a.id);
		auctionItemName.set(idx, a.itemName);
		auctionDescription.set(idx, a.description);
		auctionInitialBid.set(idx, a.initialBid);
		auctionReserve.set(idx, a.reserve);
		auctionDateTime.set(idx, micros(a.dateTime));
		auctionExpires.set(idx, micros(a.expires));
		auctionSeller.set(idx, a.seller);
		auctionCategory.set(idx, a.category);
		auctionExtra.set(idx, a.extra);
	}

	private void writeBid(int idx, Bid b) {
		bid.setIndexDefined(idx);
		bidAuction.set(idx, b.auction);
		bidBidder.set(idx, b.bidder);
		bidPrice.set(idx, b.price);
		bidChannel.set(idx, b.channel);
		bidUrl.set(idx, b.url);
		bidDateTime.set(idx, micros(b.dateTime));
		bidExtra.set(idx, b.extra);
	}

	/** Generator instants are created with {@code Instant.ofEpochMilli}, so this is exact. */
	private static long micros(Instant instant) {
		return instant.toEpochMilli() * 1000L;
	}

	private static byte[] growBits(byte[] bits, int idx) {
		int need = (idx >> 3) + 1;
		return need <= bits.length ? bits : Arrays.copyOf(bits, Math.max(need, bits.length * 2));
	}

	private static void copyBits(ArrowBuf validity, byte[] bits, int rowCount) {
		// The vector was reset (validity zeroed), but write every byte that covers [0, rowCount)
		// so the result never depends on that.
		validity.setBytes(0, bits, 0, (rowCount + 7) >> 3);
	}

	/**
	 * A VarChar child staged in Java arrays: {@code ends[i + 1]} is the end offset of row {@code i}
	 * ({@code ends[0] == 0}), {@code data} the concatenated UTF-8 bytes. Rows that were never set
	 * get an empty slot and a cleared validity bit.
	 */
	private static final class StringColumn {
		private final VarCharVector vector;
		private byte[] data = new byte[64 * 1024];
		private int dataLen;
		private int[] ends = new int[8193];
		private byte[] bits = new byte[1024];
		/** Last row whose end offset is filled in {@link #ends}. */
		private int filled = -1;
		private ByteBuffer offsetBytes = ByteBuffer.allocate(0).order(ByteOrder.LITTLE_ENDIAN);

		StringColumn(FieldVector vector) {
			this.vector = (VarCharVector) vector;
		}

		void reset() {
			Arrays.fill(bits, 0, ((filled + 1) + 7) >> 3, (byte) 0);
			dataLen = 0;
			filled = -1;
		}

		void set(int idx, String value) {
			fillTo(idx - 1);
			final int len = value.length();
			if (dataLen + len > data.length) {
				data = Arrays.copyOf(data, Math.max(dataLen + len, data.length * 2));
			}
			final byte[] buf = data;
			final int base = dataLen;
			for (int i = 0; i < len; i++) {
				char c = value.charAt(i);
				if (c > 127) {
					appendUtf8(value);
					markSet(idx);
					return;
				}
				buf[base + i] = (byte) c;
			}
			dataLen = base + len;
			markSet(idx);
		}

		/** Copies the slice's bytes (already UTF-8) as the value of row {@code idx}. */
		void set(int idx, RawEvent.Slice value) {
			fillTo(idx - 1);
			final int len = value.len;
			if (dataLen + len > data.length) {
				data = Arrays.copyOf(data, Math.max(dataLen + len, data.length * 2));
			}
			System.arraycopy(value.buf, value.off, data, dataLen, len);
			dataLen += len;
			markSet(idx);
		}

		private void appendUtf8(String value) {
			byte[] utf8 = value.getBytes(StandardCharsets.UTF_8);
			if (dataLen + utf8.length > data.length) {
				data = Arrays.copyOf(data, Math.max(dataLen + utf8.length, data.length * 2));
			}
			System.arraycopy(utf8, 0, data, dataLen, utf8.length);
			dataLen += utf8.length;
		}

		private void markSet(int idx) {
			bits = growBits(bits, idx);
			bits[idx >> 3] |= (byte) (1 << (idx & 7));
			ensureEnds(idx);
			ends[idx + 1] = dataLen;
			filled = idx;
		}

		/** Gives rows {@code (filled, row]} an empty slot (end offset = current data length). */
		private void fillTo(int row) {
			if (row <= filled) {
				return;
			}
			ensureEnds(row);
			Arrays.fill(ends, filled + 2, row + 2, dataLen);
			filled = row;
		}

		private void ensureEnds(int row) {
			if (row + 2 > ends.length) {
				ends = Arrays.copyOf(ends, Math.max(row + 2, ends.length * 2));
			}
		}

		void flush(int rowCount) {
			fillTo(rowCount - 1);
			while (vector.getValueCapacity() < rowCount) {
				vector.reallocValidityAndOffsetBuffers();
			}
			while (vector.getByteCapacity() < dataLen) {
				vector.reallocDataBuffer();
			}
			bits = growBits(bits, Math.max(rowCount - 1, 0));
			copyBits(vector.getValidityBuffer(), bits, rowCount);

			final int offsetLen = (rowCount + 1) * Integer.BYTES;
			if (offsetBytes.capacity() < offsetLen) {
				offsetBytes = ByteBuffer.allocate(Math.max(offsetLen, offsetBytes.capacity() * 2))
						.order(ByteOrder.LITTLE_ENDIAN);
			}
			offsetBytes.clear();
			offsetBytes.asIntBuffer().put(ends, 0, rowCount + 1);
			vector.getOffsetBuffer().setBytes(0, offsetBytes, 0, offsetLen);
			vector.getDataBuffer().setBytes(0, data, 0, dataLen);
			// Every row up to rowCount - 1 now has its offset, so setValueCount's fillHoles is a
			// no-op.
			vector.setLastSet(rowCount - 1);
		}
	}

	/**
	 * An eight-byte fixed-width child (BIGINT, or TIMESTAMP(µs) stored as its epoch-micros long)
	 * staged in Java arrays. Unset rows keep value 0 and a cleared validity bit, exactly what a
	 * reset vector holds.
	 */
	private static final class LongColumn {
		private final BaseFixedWidthVector vector;
		private long[] values = new long[8192];
		private byte[] bits = new byte[1024];
		/** Highest row set in this batch, -1 if none. */
		private int maxRow = -1;
		private ByteBuffer valueBytes = ByteBuffer.allocate(0).order(ByteOrder.LITTLE_ENDIAN);

		LongColumn(FieldVector vector) {
			this.vector = (BaseFixedWidthVector) vector;
			if (this.vector.getTypeWidth() != Long.BYTES) {
				throw new IllegalArgumentException(
						"expected an 8-byte vector, got " + vector.getField());
			}
		}

		void reset() {
			if (maxRow >= 0) {
				Arrays.fill(values, 0, maxRow + 1, 0L);
				Arrays.fill(bits, 0, (maxRow + 8) >> 3, (byte) 0);
			}
			maxRow = -1;
		}

		void set(int idx, long value) {
			if (idx >= values.length) {
				values = Arrays.copyOf(values, Math.max(idx + 1, values.length * 2));
			}
			values[idx] = value;
			bits = growBits(bits, idx);
			bits[idx >> 3] |= (byte) (1 << (idx & 7));
			if (idx > maxRow) {
				maxRow = idx;
			}
		}

		void flush(int rowCount) {
			while (vector.getValueCapacity() < rowCount) {
				vector.reAlloc();
			}
			if (maxRow < 0) {
				return; // nothing set: the reset vector already reads as all NULL / zero
			}
			if (values.length < rowCount) {
				values = Arrays.copyOf(values, rowCount);
			}
			bits = growBits(bits, rowCount - 1);
			copyBits(vector.getValidityBuffer(), bits, rowCount);
			final int len = rowCount * Long.BYTES;
			if (valueBytes.capacity() < len) {
				valueBytes = ByteBuffer.allocate(Math.max(len, valueBytes.capacity() * 2))
						.order(ByteOrder.LITTLE_ENDIAN);
			}
			valueBytes.clear();
			valueBytes.asLongBuffer().put(values, 0, rowCount);
			vector.getDataBuffer().setBytes(0, valueBytes, 0, len);
		}
	}
}
