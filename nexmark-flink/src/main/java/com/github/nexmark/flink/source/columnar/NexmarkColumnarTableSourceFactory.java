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
import com.github.nexmark.flink.source.NexmarkSourceOptions;
import com.github.nexmark.flink.source.NexmarkTableSourceFactory;

import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.configuration.CoreOptions;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.factories.DynamicTableSourceFactory;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.flink.table.types.logical.RowType;

import java.util.Collections;
import java.util.HashSet;
import java.util.Set;

/**
 * Factory for the 'nexmark-columnar' connector: same options and generated data as the row-based
 * 'nexmark' connector (see {@link NexmarkTableSourceFactory}), plus:
 *
 * <ul>
 *   <li>{@code batch-size} — events per emitted Arrow batch (default 8192, matching Auron's native
 *       operators' internal batch row limit).
 *   <li>{@code gen-threads} — concurrent generation/conversion worker threads per subtask (default
 *       2); generation output is deterministic and independent of this value.
 * </ul>
 */
public class NexmarkColumnarTableSourceFactory implements DynamicTableSourceFactory {

	public static final ConfigOption<Integer> BATCH_SIZE = ConfigOptions
			.key("batch-size")
			.intType()
			.defaultValue(8192)
			.withDescription("Number of events per emitted Arrow batch.");

	public static final ConfigOption<Integer> GEN_THREADS = ConfigOptions
			.key("gen-threads")
			.intType()
			.defaultValue(2)
			.withDescription("Concurrent generation worker threads per source subtask.");

	@Override
	public DynamicTableSource createDynamicTableSource(Context context) {
		final FactoryUtil.TableFactoryHelper helper = FactoryUtil.createTableFactoryHelper(this, context);
		final ReadableConfig config = helper.getOptions();
		helper.validate();

		int batchSize = config.get(BATCH_SIZE);
		if (batchSize <= 0) {
			throw new ValidationException("Option 'batch-size' must be positive, but was: " + batchSize);
		}
		int genThreads = config.get(GEN_THREADS);
		if (genThreads <= 0) {
			throw new ValidationException("Option 'gen-threads' must be positive, but was: " + genThreads);
		}

		// 4 physical columns (event_type, person, auction, bid) like the row-based connector, or 5
		// with a trailing physical dateTime the source fills with the event timestamp. The physical
		// variant avoids a computed-column Calc between source and watermark assigner, which would
		// otherwise stay a vanilla Flink operator and block whole-batch (BATCH) emission to Auron.
		RowType rowType = (RowType) context.getPhysicalRowDataType().getLogicalType();
		if (rowType.getFieldCount() != 4 && rowType.getFieldCount() != 5) {
			throw new ValidationException(
					"The 'nexmark-columnar' table must declare the 4 nexmark columns "
							+ "(event_type, person, auction, bid), optionally followed by a physical "
							+ "dateTime TIMESTAMP(3) column, but got " + rowType.getFieldCount()
							+ " physical columns.");
		}
		if (rowType.getFieldCount() == 5
				&& !rowType.getTypeAt(4).getTypeRoot().name().startsWith("TIMESTAMP")) {
			throw new ValidationException(
					"The 5th physical column of a 'nexmark-columnar' table must be the event-time "
							+ "TIMESTAMP column, but got " + rowType.getTypeAt(4) + ".");
		}

		// Mirrors NexmarkTableSourceFactory so both connectors generate identical event streams.
		int parallelism = context.getConfiguration().get(CoreOptions.DEFAULT_PARALLELISM);
		NexmarkConfiguration nexmarkConf = NexmarkSourceOptions.convertToNexmarkConfiguration(config);
		nexmarkConf.numEventGenerators = parallelism;
		GeneratorConfig generatorConfig = new GeneratorConfig(
			nexmarkConf,
			System.currentTimeMillis(),
			1,
			nexmarkConf.numEvents,
			nexmarkConf.stopAtEvent,
			1);

		return new NexmarkColumnarTableSource(generatorConfig, rowType, batchSize, genThreads);
	}

	@Override
	public String factoryIdentifier() {
		return "nexmark-columnar";
	}

	@Override
	public Set<ConfigOption<?>> requiredOptions() {
		return Collections.emptySet();
	}

	@Override
	public Set<ConfigOption<?>> optionalOptions() {
		Set<ConfigOption<?>> sets = new HashSet<>();
		sets.add(NexmarkSourceOptions.RATE_SHAPE);
		sets.add(NexmarkSourceOptions.RATE_PERIOD);
		sets.add(NexmarkSourceOptions.RATE_LIMITED);
		sets.add(NexmarkSourceOptions.FIRST_EVENT_RATE);
		sets.add(NexmarkSourceOptions.NEXT_EVENT_RATE);
		sets.add(NexmarkSourceOptions.PERSON_AVG_SIZE);
		sets.add(NexmarkSourceOptions.AUCTION_AVG_SIZE);
		sets.add(NexmarkSourceOptions.BID_AVG_SIZE);
		sets.add(NexmarkSourceOptions.PERSON_PROPORTION);
		sets.add(NexmarkSourceOptions.AUCTION_PROPORTION);
		sets.add(NexmarkSourceOptions.BID_PROPORTION);
		sets.add(NexmarkSourceOptions.BID_HOT_RATIO_AUCTIONS);
		sets.add(NexmarkSourceOptions.BID_HOT_RATIO_BIDDERS);
		sets.add(NexmarkSourceOptions.AUCTION_HOT_RATIO_SELLERS);
		sets.add(NexmarkSourceOptions.EVENTS_NUM);
		sets.add(NexmarkSourceOptions.KEEP_ALIVE);
		sets.add(NexmarkSourceOptions.STOP_AT);
		sets.add(NexmarkSourceOptions.MAX_EMIT_SPEED);
		sets.add(BATCH_SIZE);
		sets.add(GEN_THREADS);
		return sets;
	}
}
