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

package com.github.nexmark.flink.generator.model;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;

/**
 * A reusable, allocation-free form of one generated event, for writers that copy bytes into
 * columnar buffers.
 *
 * <p>Every string field is a {@link Slice}: a range of a byte array holding its UTF-8 (in practice
 * ASCII) bytes. Strings taken from the generators' fixed tables and the shared extra text point
 * straight into static arrays; strings built from random draws are written into this event's
 * {@link #scratch} buffer. A slice is valid until the next event is generated into this object.
 *
 * <p>The generators fill it with the same random draws, in the same order, as the {@code Person} /
 * {@code Auction} / {@code Bid} path, so a generator with the same seed produces the same values
 * either way. Only the fields of the current {@link #type} are meaningful.
 */
public final class RawEvent {

	public static final int PERSON = 0;
	public static final int AUCTION = 1;
	public static final int BID = 2;

	/** {@link #PERSON}, {@link #AUCTION} or {@link #BID} (the values of {@code Event.Type}). */
	public int type;

	public long wallclockTimestamp;
	/** Adjusted event timestamp in milliseconds; also the nested {@code dateTime} of every type. */
	public long eventTimestamp;
	public long watermark;

	// Person
	public long personId;
	public final Slice personName = new Slice();
	public final Slice personEmail = new Slice();
	public final Slice personCreditCard = new Slice();
	public final Slice personCity = new Slice();
	public final Slice personState = new Slice();
	public final Slice personExtra = new Slice();

	// Auction
	public long auctionId;
	public final Slice auctionItemName = new Slice();
	public final Slice auctionDescription = new Slice();
	public long auctionInitialBid;
	public long auctionReserve;
	/** Expiry in milliseconds. */
	public long auctionExpires;
	public long auctionSeller;
	public long auctionCategory;
	public final Slice auctionExtra = new Slice();

	// Bid
	public long bidAuction;
	public long bidBidder;
	public long bidPrice;
	public final Slice bidChannel = new Slice();
	public final Slice bidUrl = new Slice();
	public final Slice bidExtra = new Slice();

	/** Bytes of the strings built for the current event; {@code scratch[0, scratchLen)} is used. */
	byte[] scratch = new byte[512];

	int scratchLen;

	/** Starts a new event: the previous event's scratch-backed slices become invalid. */
	public void clearScratch() {
		scratchLen = 0;
	}

	void ensureScratch(int extra) {
		if (scratchLen + extra > scratch.length) {
			scratch = Arrays.copyOf(scratch, Math.max(scratchLen + extra, scratch.length * 2));
		}
	}

	/** Appends {@code src} to the scratch buffer. */
	void appendScratch(byte[] src) {
		ensureScratch(src.length);
		System.arraycopy(src, 0, scratch, scratchLen, src.length);
		scratchLen += src.length;
	}

	void appendScratch(byte b) {
		ensureScratch(1);
		scratch[scratchLen++] = b;
	}

	/** Points {@code slice} at {@code scratch[start, scratchLen)}. */
	void sliceScratch(Slice slice, int start) {
		slice.set(scratch, start, scratchLen - start);
	}

	/** A range {@code [off, off + len)} of {@link #buf}. */
	public static final class Slice {
		public byte[] buf;
		public int off;
		public int len;

		void set(byte[] buf, int off, int len) {
			this.buf = buf;
			this.off = off;
			this.len = len;
		}

		void set(byte[] whole) {
			set(whole, 0, whole.length);
		}

		@Override
		public String toString() {
			return new String(buf, off, len, StandardCharsets.UTF_8);
		}
	}
}
