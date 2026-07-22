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
import com.github.nexmark.flink.source.NexmarkTableSource;

import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.connector.source.ScanTableSource;
import org.apache.flink.table.connector.source.SourceFunctionProvider;
import org.apache.flink.table.types.logical.RowType;

import java.util.Objects;

/**
 * Table source for the 'nexmark-columnar' connector.
 *
 * <p>Unlike {@link NexmarkTableSource} (FLIP-27 based), this source is backed by a legacy {@link
 * org.apache.flink.streaming.api.functions.source.RichParallelSourceFunction}: the Auron global
 * optimizer only recognizes legacy source transformations as candidates for the whole-batch
 * columnar (BATCH) emission mode, which is the whole point of this connector.
 */
public class NexmarkColumnarTableSource implements ScanTableSource {

	private final GeneratorConfig config;
	private final RowType rowType;
	private final int batchSize;
	private final int genThreads;

	public NexmarkColumnarTableSource(
			GeneratorConfig config, RowType rowType, int batchSize, int genThreads) {
		this.config = config;
		this.rowType = rowType;
		this.batchSize = batchSize;
		this.genThreads = genThreads;
	}

	@Override
	public ChangelogMode getChangelogMode() {
		return ChangelogMode.insertOnly();
	}

	@Override
	public ScanRuntimeProvider getScanRuntimeProvider(ScanContext scanContext) {
		return SourceFunctionProvider.of(
				new NexmarkColumnarSourceFunction(config, rowType, batchSize, genThreads),
				false);
	}

	@Override
	public DynamicTableSource copy() {
		return new NexmarkColumnarTableSource(config, rowType, batchSize, genThreads);
	}

	@Override
	public String asSummaryString() {
		return "Nexmark Columnar Source";
	}

	@Override
	public boolean equals(Object o) {
		if (this == o) {
			return true;
		}
		if (o == null || getClass() != o.getClass()) {
			return false;
		}
		NexmarkColumnarTableSource that = (NexmarkColumnarTableSource) o;
		return batchSize == that.batchSize
				&& genThreads == that.genThreads
				&& Objects.equals(config, that.config)
				&& Objects.equals(rowType, that.rowType);
	}

	@Override
	public int hashCode() {
		return Objects.hash(config, rowType, batchSize, genThreads);
	}

	@Override
	public String toString() {
		return "NexmarkColumnarTableSource{"
				+ "config=" + config
				+ ", batchSize=" + batchSize
				+ ", genThreads=" + genThreads
				+ '}';
	}
}
