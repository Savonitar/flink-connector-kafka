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

package org.apache.flink.connector.kafka.source;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.JobManagerOptions;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.configuration.StateRecoveryOptions;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.connector.kafka.testutils.KafkaSourceTestEnv;
import org.apache.flink.core.execution.SavepointFormatType;
import org.apache.flink.core.testutils.CommonTestUtils;
import org.apache.flink.runtime.client.JobStatusMessage;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;
import org.apache.flink.test.junit5.InjectMiniCluster;
import org.apache.flink.test.junit5.MiniClusterExtension;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.IntegerDeserializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A {@link KafkaSource} that starts from the committed offsets must give a partition one starting
 * offset, also when the partition has not emitted a record yet. Otherwise the split of that
 * partition holds no offset in a checkpoint or savepoint, and a restore or a re-assignment reads
 * the committed offset of the group again, which may have moved in the meantime.
 */
@ResourceLock("KafkaTestBase")
public class KafkaSourceCommittedOffsetsRestoreITCase {

    private static final Duration TIMEOUT = Duration.ofMinutes(2);
    private static final Duration FREQUENT_CHECKPOINTS = Duration.ofMillis(100);

    private static final List<Integer> RECORDS_AFTER_START = Arrays.asList(100, 101, 102, 103, 104);
    private static final int PROBE = 50;
    private static final int POISON = -1;
    private static final int SENTINEL = 999;

    /** Values seen by the pipeline, in the order they were seen. */
    private static final List<Integer> COLLECTED = new CopyOnWriteArrayList<>();

    private static final AtomicBoolean FAILED_ONCE = new AtomicBoolean();

    @TempDir private Path savepointBasePath;

    @RegisterExtension
    public static final MiniClusterExtension MINI_CLUSTER =
            new MiniClusterExtension(
                    new MiniClusterResourceConfiguration.Builder()
                            .setNumberTaskManagers(1)
                            .setNumberSlotsPerTaskManager(2)
                            // A failed task must restart on its own and leave the enumerator
                            // running, which hands the splits of the task back to it.
                            .setConfiguration(defaultSchedulerConfiguration())
                            .build());

    private String topic;
    private String groupId;

    @BeforeAll
    public static void setupKafka() throws Throwable {
        KafkaSourceTestEnv.setup();
    }

    @AfterAll
    public static void tearDownKafka() throws Exception {
        KafkaSourceTestEnv.tearDown();
    }

    @BeforeEach
    public void setup() {
        COLLECTED.clear();
        FAILED_ONCE.set(false);
        topic = "committed-offsets-restore-" + UUID.randomUUID();
        groupId = "committed-offsets-restore-" + UUID.randomUUID();
    }

    @AfterEach
    public void cancelJobs(@InjectMiniCluster MiniCluster miniCluster) throws Exception {
        for (JobStatusMessage job :
                miniCluster.listJobs().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)) {
            if (!job.getJobState().isGloballyTerminalState()) {
                cancelAndWait(miniCluster, job.getJobId());
            }
        }
    }

    /**
     * Takes a savepoint while one partition is still empty, lets the job read records of that
     * partition and commit their offsets with a later checkpoint, and restores the savepoint. The
     * restored job must read those records again, like it does for every other partition, because
     * the state of the savepoint does not contain them.
     */
    @ParameterizedTest(name = "group has committed offsets: {0}")
    @ValueSource(booleans = {false, true})
    public void testRestoredSavepointDoesNotStartFromLaterCommittedOffset(
            boolean groupHasCommittedOffsets, @InjectMiniCluster MiniCluster miniCluster)
            throws Throwable {
        final TopicPartition busyPartition = new TopicPartition(topic, 0);
        final TopicPartition quietPartition = new TopicPartition(topic, 1);
        KafkaSourceTestEnv.createTestTopic(topic, 2, 1);
        final List<Integer> recordsBeforeStart = Arrays.asList(0, 1, 2, 3, 4);
        produce(busyPartition, recordsBeforeStart);

        final OffsetResetStrategy offsetResetStrategy;
        if (groupHasCommittedOffsets) {
            Map<TopicPartition, OffsetAndMetadata> committedOffsets = new HashMap<>();
            committedOffsets.put(busyPartition, new OffsetAndMetadata(0L));
            committedOffsets.put(quietPartition, new OffsetAndMetadata(0L));
            try (AdminClient adminClient = KafkaSourceTestEnv.getAdminClient()) {
                adminClient.alterConsumerGroupOffsets(groupId, committedOffsets).all().get();
            }
            offsetResetStrategy = OffsetResetStrategy.NONE;
        } else {
            offsetResetStrategy = OffsetResetStrategy.EARLIEST;
        }

        JobGraph firstJobGraph =
                getJobGraph(offsetResetStrategy, FREQUENT_CHECKPOINTS, new Configuration());
        JobID firstJobId = firstJobGraph.getJobID();
        miniCluster.submitJob(firstJobGraph).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        CommonTestUtils.waitUtil(
                () -> COLLECTED.containsAll(recordsBeforeStart),
                TIMEOUT,
                Duration.ofMillis(50),
                "The first run did not read the records produced before its start");

        // The quiet partition has not emitted a record when this savepoint is taken.
        String savepointPath =
                miniCluster
                        .triggerSavepoint(
                                firstJobId,
                                savepointBasePath.toFile().toString(),
                                false,
                                SavepointFormatType.CANONICAL)
                        .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        produce(quietPartition, RECORDS_AFTER_START);
        CommonTestUtils.waitUtil(
                () -> COLLECTED.containsAll(RECORDS_AFTER_START),
                TIMEOUT,
                Duration.ofMillis(50),
                "The first run did not read the records produced after the savepoint");
        CommonTestUtils.waitUtil(
                () -> committedOffset(quietPartition) == RECORDS_AFTER_START.size(),
                TIMEOUT,
                Duration.ofMillis(50),
                "The first run did not commit the offsets of a checkpoint after the savepoint");
        cancelAndWait(miniCluster, firstJobId);
        COLLECTED.clear();

        Configuration restoreConf = new Configuration();
        restoreConf.set(StateRecoveryOptions.SAVEPOINT_PATH, savepointPath);
        JobGraph secondJobGraph =
                getJobGraph(offsetResetStrategy, FREQUENT_CHECKPOINTS, restoreConf);
        miniCluster.submitJob(secondJobGraph).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        produce(quietPartition, List.of(SENTINEL));
        CommonTestUtils.waitUtil(
                () -> COLLECTED.contains(SENTINEL),
                TIMEOUT,
                Duration.ofMillis(50),
                "The restored run did not read the record produced after the restore");

        assertThat(COLLECTED)
                .as("The restored run must read every record produced after the savepoint")
                .containsExactly(100, 101, 102, 103, 104, SENTINEL);
    }

    /**
     * Fails the source task after it emitted records and before any checkpoint contains its split.
     * The enumerator keeps running and assigns the split again, and the task must start from the
     * same offset as before the failure.
     */
    @Test
    public void testTaskFailureBeforeSplitIsCheckpointedKeepsStartingOffset(
            @InjectMiniCluster MiniCluster miniCluster) throws Throwable {
        final TopicPartition partition = new TopicPartition(topic, 0);
        KafkaSourceTestEnv.createTestTopic(topic, 1, 1);
        produce(partition, Arrays.asList(0, 1, 2, 3, 4));

        Configuration configuration = new Configuration();
        configuration.set(RestartStrategyOptions.RESTART_STRATEGY, "fixed-delay");
        configuration.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_ATTEMPTS, 1);
        configuration.set(
                RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_DELAY, Duration.ofMillis(100));
        JobGraph jobGraph = getJobGraph(OffsetResetStrategy.LATEST, null, configuration);
        miniCluster.submitJob(jobGraph).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        // The group has no committed offset, so the partition starts from its end. Records can
        // only be told apart from the ones before the start once the source reads from there.
        CommonTestUtils.waitUtil(
                () -> {
                    produceUnchecked(partition, List.of(PROBE));
                    return COLLECTED.contains(PROBE);
                },
                TIMEOUT,
                Duration.ofMillis(200),
                "The source did not start to read");
        produce(partition, RECORDS_AFTER_START);
        CommonTestUtils.waitUtil(
                () -> COLLECTED.containsAll(RECORDS_AFTER_START),
                TIMEOUT,
                Duration.ofMillis(50),
                "The source did not read the records produced after its start");

        produce(partition, List.of(POISON));
        CommonTestUtils.waitUtil(
                FAILED_ONCE::get, TIMEOUT, Duration.ofMillis(50), "The task did not fail");
        CommonTestUtils.waitUtil(
                () -> {
                    produceUnchecked(partition, List.of(SENTINEL));
                    return COLLECTED.contains(SENTINEL);
                },
                TIMEOUT,
                Duration.ofMillis(200),
                "The restarted task did not read");

        assertThat(COLLECTED)
                .as("The restarted task must read the records that it emitted before it failed")
                .containsSubsequence(RECORDS_AFTER_START);
    }

    // ------------------------------------------------------------------------------------------

    /**
     * The job graph is built by one helper for every run so that a restored job has the identical
     * topology, and therefore the identical operator IDs, as the job the savepoint was taken from.
     *
     * @param checkpointInterval the checkpoint interval, or null for a job without checkpoints
     */
    private JobGraph getJobGraph(
            OffsetResetStrategy offsetResetStrategy,
            @Nullable Duration checkpointInterval,
            Configuration extraConf) {
        KafkaSource<Integer> source =
                KafkaSource.<Integer>builder()
                        .setBootstrapServers(KafkaSourceTestEnv.brokerConnectionStrings)
                        .setTopics(topic)
                        .setGroupId(groupId)
                        .setStartingOffsets(
                                OffsetsInitializer.committedOffsets(offsetResetStrategy))
                        .setDeserializer(
                                KafkaRecordDeserializationSchema.valueOnly(
                                        IntegerDeserializer.class))
                        .build();

        Configuration configuration = new Configuration();
        configuration.set(RestartStrategyOptions.RESTART_STRATEGY, "disable");
        configuration.addAll(extraConf);

        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment(configuration);
        env.setParallelism(1);
        if (checkpointInterval != null) {
            env.enableCheckpointing(checkpointInterval.toMillis());
        }
        env.fromSource(source, WatermarkStrategy.noWatermarks(), "kafka-source")
                .uid("kafka-source")
                .map(
                        (MapFunction<Integer, Integer>)
                                value -> {
                                    if (value == POISON && FAILED_ONCE.compareAndSet(false, true)) {
                                        COLLECTED.clear();
                                        throw new RuntimeException("Artificial task failure");
                                    }
                                    COLLECTED.add(value);
                                    return value;
                                })
                .uid("collector")
                .sinkTo(new DiscardingSink<>())
                .uid("sink");
        return env.getStreamGraph().getJobGraph();
    }

    private static Configuration defaultSchedulerConfiguration() {
        Configuration configuration = new Configuration();
        configuration.set(JobManagerOptions.SCHEDULER, JobManagerOptions.SchedulerType.Default);
        return configuration;
    }

    private long committedOffset(TopicPartition partition) {
        try (AdminClient adminClient = KafkaSourceTestEnv.getAdminClient()) {
            OffsetAndMetadata committed =
                    adminClient
                            .listConsumerGroupOffsets(groupId)
                            .partitionsToOffsetAndMetadata()
                            .get()
                            .get(partition);
            return committed == null ? -1L : committed.offset();
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    private static void cancelAndWait(MiniCluster miniCluster, JobID jobId) throws Exception {
        miniCluster.cancelJob(jobId).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        miniCluster.requestJobResult(jobId).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
    }

    private static void produce(TopicPartition partition, List<Integer> values) throws Throwable {
        List<ProducerRecord<String, Integer>> records = new ArrayList<>();
        for (Integer value : values) {
            records.add(
                    new ProducerRecord<>(
                            partition.topic(), partition.partition(), "key-" + value, value));
        }
        KafkaSourceTestEnv.produceToKafka(records);
    }

    private static void produceUnchecked(TopicPartition partition, List<Integer> values) {
        try {
            produce(partition, values);
        } catch (Throwable t) {
            throw new RuntimeException(t);
        }
    }
}
