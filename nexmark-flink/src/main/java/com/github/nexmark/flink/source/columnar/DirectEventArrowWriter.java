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
import com.github.nexmark.flink.model.Auction;
import com.github.nexmark.flink.model.Bid;
import com.github.nexmark.flink.model.Event;
import com.github.nexmark.flink.model.Person;

import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.TimeStampMicroVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.StructVector;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;

/**
 * Writes Nexmark {@link Event}s straight into the Arrow vectors of a {@link VectorSchemaRoot},
 * bypassing the {@code Event -> GenericRowData -> FlinkArrowWriter} intermediate layer entirely.
 *
 * <p>Compared to the generic per-field writer dispatch this saves, per event: two {@code
 * GenericRowData} allocations, a {@code StringData}/{@code TimestampData} wrapper per field, the
 * UTF-8 {@code byte[]} materialization per string ({@link #writeString} copies ASCII chars through
 * a reusable scratch buffer instead), and — the biggest win for the 92%-bid workload — all writes
 * into the two <em>inactive</em> nested structs: after {@link #reset()} every validity buffer is
 * zeroed, so untouched slots already read as NULL and only the active branch's fields are written
 * (the generic path pushes an explicit null row through every child writer of both inactive
 * structs).
 *
 * <p>Output is field-identical to the classic path: same Arrow schema (via {@code
 * FlinkArrowUtils.toArrowSchema} — timestamps in microseconds), same values (timestamps are {@code
 * Instant.toEpochMilli() * 1000}, matching {@code TimestampWriter}'s {@code millis * 1000 +
 * nanoOfMilli / 1000} for the generator's millisecond-precision instants). Verified by
 * DirectEventArrowWriterTest against the reference path on the same event objects.
 *
 * <p>Not thread-safe; one instance per worker/root pair. {@link #reset()} before each batch,
 * {@link #write} per event, {@link #finish()} to publish the row count.
 */
final class DirectEventArrowWriter {

	private final VectorSchemaRoot root;
	private final IntVector eventType;

	private final StructVector person;
	private final BigIntVector personId;
	private final VarCharVector personName;
	private final VarCharVector personEmail;
	private final VarCharVector personCreditCard;
	private final VarCharVector personCity;
	private final VarCharVector personState;
	private final TimeStampMicroVector personDateTime;
	private final VarCharVector personExtra;

	private final StructVector auction;
	private final BigIntVector auctionId;
	private final VarCharVector auctionItemName;
	private final VarCharVector auctionDescription;
	private final BigIntVector auctionInitialBid;
	private final BigIntVector auctionReserve;
	private final TimeStampMicroVector auctionDateTime;
	private final TimeStampMicroVector auctionExpires;
	private final BigIntVector auctionSeller;
	private final BigIntVector auctionCategory;
	private final VarCharVector auctionExtra;

	private final StructVector bid;
	private final BigIntVector bidAuction;
	private final BigIntVector bidBidder;
	private final BigIntVector bidPrice;
	private final VarCharVector bidChannel;
	private final VarCharVector bidUrl;
	private final TimeStampMicroVector bidDateTime;
	private final VarCharVector bidExtra;

	/** Non-null only for the 5-column layout with the physical top-level dateTime column. */
	private final TimeStampMicroVector eventTimeVector;

	/** Reusable ASCII encode buffer (all generator strings are ASCII; non-ASCII falls back). */
	private byte[] scratch = new byte[256];

	private int rowCount;

	DirectEventArrowWriter(VectorSchemaRoot root, boolean hasEventTimeColumn) {
		this.root = root;
		this.eventType = (IntVector) root.getVector(0);

		this.person = (StructVector) root.getVector(1);
		List<FieldVector> p = person.getChildrenFromFields();
		this.personId = (BigIntVector) p.get(0);
		this.personName = (VarCharVector) p.get(1);
		this.personEmail = (VarCharVector) p.get(2);
		this.personCreditCard = (VarCharVector) p.get(3);
		this.personCity = (VarCharVector) p.get(4);
		this.personState = (VarCharVector) p.get(5);
		this.personDateTime = (TimeStampMicroVector) p.get(6);
		this.personExtra = (VarCharVector) p.get(7);

		this.auction = (StructVector) root.getVector(2);
		List<FieldVector> a = auction.getChildrenFromFields();
		this.auctionId = (BigIntVector) a.get(0);
		this.auctionItemName = (VarCharVector) a.get(1);
		this.auctionDescription = (VarCharVector) a.get(2);
		this.auctionInitialBid = (BigIntVector) a.get(3);
		this.auctionReserve = (BigIntVector) a.get(4);
		this.auctionDateTime = (TimeStampMicroVector) a.get(5);
		this.auctionExpires = (TimeStampMicroVector) a.get(6);
		this.auctionSeller = (BigIntVector) a.get(7);
		this.auctionCategory = (BigIntVector) a.get(8);
		this.auctionExtra = (VarCharVector) a.get(9);

		this.bid = (StructVector) root.getVector(3);
		List<FieldVector> b = bid.getChildrenFromFields();
		this.bidAuction = (BigIntVector) b.get(0);
		this.bidBidder = (BigIntVector) b.get(1);
		this.bidPrice = (BigIntVector) b.get(2);
		this.bidChannel = (VarCharVector) b.get(3);
		this.bidUrl = (VarCharVector) b.get(4);
		this.bidDateTime = (TimeStampMicroVector) b.get(5);
		this.bidExtra = (VarCharVector) b.get(6);

		this.eventTimeVector = hasEventTimeColumn ? (TimeStampMicroVector) root.getVector(4) : null;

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
		if (eventTimeVector != null) {
			// Same value the classic computed CASE column derives (all nested dateTime fields
			// carry the adjusted event timestamp, millisecond precision).
			eventTimeVector.setSafe(idx, next.eventTimestamp * 1000L);
		}
		rowCount++;
	}

	/** Publishes the batch row count (propagates value counts to all vectors and children). */
	void finish() {
		root.setRowCount(rowCount);
	}

	int getRowCount() {
		return rowCount;
	}

	private void writePerson(int idx, Person p) {
		person.setIndexDefined(idx);
		personId.setSafe(idx, p.id);
		writeString(personName, idx, p.name);
		writeString(personEmail, idx, p.emailAddress);
		writeString(personCreditCard, idx, p.creditCard);
		writeString(personCity, idx, p.city);
		writeString(personState, idx, p.state);
		personDateTime.setSafe(idx, micros(p.dateTime));
		writeString(personExtra, idx, p.extra);
	}

	private void writeAuction(int idx, Auction a) {
		auction.setIndexDefined(idx);
		auctionId.setSafe(idx, a.id);
		writeString(auctionItemName, idx, a.itemName);
		writeString(auctionDescription, idx, a.description);
		auctionInitialBid.setSafe(idx, a.initialBid);
		auctionReserve.setSafe(idx, a.reserve);
		auctionDateTime.setSafe(idx, micros(a.dateTime));
		auctionExpires.setSafe(idx, micros(a.expires));
		auctionSeller.setSafe(idx, a.seller);
		auctionCategory.setSafe(idx, a.category);
		writeString(auctionExtra, idx, a.extra);
	}

	private void writeBid(int idx, Bid b) {
		bid.setIndexDefined(idx);
		bidAuction.setSafe(idx, b.auction);
		bidBidder.setSafe(idx, b.bidder);
		bidPrice.setSafe(idx, b.price);
		writeString(bidChannel, idx, b.channel);
		writeString(bidUrl, idx, b.url);
		bidDateTime.setSafe(idx, micros(b.dateTime));
		writeString(bidExtra, idx, b.extra);
	}

	/** Generator instants are created with {@code Instant.ofEpochMilli}, so this is exact. */
	private static long micros(Instant instant) {
		return instant.toEpochMilli() * 1000L;
	}

	/**
	 * Writes a string through the reusable ASCII scratch buffer (no per-string byte[] allocation).
	 * All generator-produced strings are ASCII; anything else falls back to a UTF-8 copy.
	 */
	private void writeString(VarCharVector vector, int idx, String value) {
		final int len = value.length();
		if (scratch.length < len) {
			scratch = new byte[Math.max(len, scratch.length * 2)];
		}
		final byte[] buf = scratch;
		for (int i = 0; i < len; i++) {
			char c = value.charAt(i);
			if (c > 127) {
				vector.setSafe(idx, value.getBytes(StandardCharsets.UTF_8));
				return;
			}
			buf[i] = (byte) c;
		}
		vector.setSafe(idx, buf, 0, len);
	}
}
