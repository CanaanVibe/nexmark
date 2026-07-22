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

package com.github.nexmark.flink;

import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.configuration.Configuration;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Options to control the nexmark-flink benchmark behaviors.
 */
public class FlinkNexmarkOptions {


	public static final ConfigOption<String> RUNNER_VERSION = ConfigOptions
			.key("nexmark.runner.version")
			.stringType()
			.defaultValue("v1")
			.withDescription("The version of the runner, v1 or v2.");

	public static final ConfigOption<Duration> METRIC_MONITOR_DELAY = ConfigOptions
		.key("nexmark.metric.monitor.delay")
		.durationType()
		.defaultValue(Duration.ofSeconds(10))
		.withDescription("When to monitor the metrics, default 10secs after job is started");

	public static final ConfigOption<Duration> METRIC_MONITOR_DURATION = ConfigOptions
		.key("nexmark.metric.monitor.duration")
		.durationType()
		.defaultValue(Duration.ofNanos(Long.MAX_VALUE))
		.withDescription("How long to monitor the metrics, default never end, " +
			"monitor until job is finished.");

	public static final ConfigOption<Duration> METRIC_MONITOR_INTERVAL = ConfigOptions
		.key("nexmark.metric.monitor.interval")
		.durationType()
		.defaultValue(Duration.ofSeconds(5))
		.withDescription("The interval to request the metrics.");


	public static final ConfigOption<String> METRIC_REPORTER_HOST = ConfigOptions
		.key("nexmark.metric.reporter.host")
		.stringType()
		.defaultValue("localhost")
		.withDescription("The metric reporter server host.");

	public static final ConfigOption<Integer> METRIC_REPORTER_PORT = ConfigOptions
		.key("nexmark.metric.reporter.port")
		.intType()
		.defaultValue(9098)
		.withDescription("The metric reporter server port.");

	public static final ConfigOption<String> FLINK_REST_ADDRESS = ConfigOptions
		.key("flink.rest.address")
		.stringType()
		.defaultValue("localhost")
		.withDescription("Flink REST address.");

	public static final ConfigOption<Integer> FLINK_REST_PORT = ConfigOptions
		.key("flink.rest.port")
		.intType()
		.defaultValue(8081)
		.withDescription("Flink REST port.");

	public static final ConfigOption<String> SINK_CONNECTOR = ConfigOptions
		.key("nexmark.sink.connector")
		.stringType()
		.defaultValue("blackhole")
		.withDescription("Connector identifier substituted into the ${SINK_CONNECTOR} placeholder "
			+ "of the query sink tables. Use 'auron-blackhole' to benchmark Auron native operators "
			+ "with a columnar-batch discarding sink.");

	public static final ConfigOption<String> SOURCE_TYPE = ConfigOptions
		.key("nexmark.source.type")
		.stringType()
		.defaultValue("rowdata")
		.withDescription("Which datagen source table the person/auction/bid views read from: "
			+ "'rowdata' (the FLIP-27 'nexmark' connector) or 'columnar' (the 'nexmark-columnar' "
			+ "connector emitting Arrow batches for Auron native operators). Ignored when "
			+ "kafka.bootstrap.servers is configured.");

	public static final String SOURCE_TYPE_COLUMNAR = "columnar";

	public static final ConfigOption<Integer> COLUMNAR_BATCH_SIZE = ConfigOptions
		.key("nexmark.source.columnar.batch-size")
		.intType()
		.defaultValue(8192)
		.withDescription("Events per Arrow batch emitted by the 'nexmark-columnar' source.");

	public static final ConfigOption<Integer> COLUMNAR_GEN_THREADS = ConfigOptions
		.key("nexmark.source.columnar.gen-threads")
		.intType()
		.defaultValue(2)
		.withDescription("Concurrent generation worker threads per 'nexmark-columnar' source subtask.");

	/**
	 * Prefix for passing arbitrary Flink SQL session options: every
	 * {@code nexmark.sql.set.<key>: <value>} entry in nexmark.yaml is prepended to the submitted
	 * SQL as {@code SET '<key>' = '<value>';}. E.g. to benchmark Auron native operators:
	 *
	 * <pre>
	 * nexmark.sql.set.table.exec.external-planner.enabled: true
	 * nexmark.sql.set.pipeline.object-reuse: true
	 * </pre>
	 */
	public static final String SQL_SET_PREFIX = "nexmark.sql.set.";

	/** Returns {@code SET '<key>' = '<value>';} statements from all {@link #SQL_SET_PREFIX} entries. */
	public static List<String> getSqlSetStatements(Configuration conf) {
		// TreeMap for a stable statement order.
		Map<String, String> ordered = new TreeMap<>(conf.toMap());
		List<String> statements = new ArrayList<>();
		for (Map.Entry<String, String> entry : ordered.entrySet()) {
			if (entry.getKey().startsWith(SQL_SET_PREFIX)) {
				String key = entry.getKey().substring(SQL_SET_PREFIX.length());
				statements.add("SET '" + key + "' = '" + entry.getValue() + "';");
			}
		}
		return statements;
	}
}
