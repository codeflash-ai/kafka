/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.kafka.jmh.metadata;

import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.message.DescribeTopicPartitionsResponseData;
import org.apache.kafka.common.message.MetadataResponseData.MetadataResponseTopic;
import org.apache.kafka.common.metadata.PartitionRecord;
import org.apache.kafka.common.metadata.RegisterBrokerRecord;
import org.apache.kafka.common.metadata.TopicRecord;
import org.apache.kafka.common.network.ListenerName;
import org.apache.kafka.common.security.auth.SecurityProtocol;
import org.apache.kafka.image.MetadataDelta;
import org.apache.kafka.image.MetadataImage;
import org.apache.kafka.image.MetadataProvenance;
import org.apache.kafka.metadata.KRaftMetadataCache;
import org.apache.kafka.metadata.LeaderRecoveryState;
import org.apache.kafka.server.common.KRaftVersion;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

@State(Scope.Benchmark)
@Fork(value = 1)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
public class KRaftMetadataCacheBenchmark {
    private static final int BROKER_COUNT = 5;
    private static final String TOPIC_NAME = "benchmark-topic";
    private static final ListenerName LISTENER_NAME =
        ListenerName.forSecurityProtocol(SecurityProtocol.PLAINTEXT);

    @Param({"128", "1024"})
    private int partitionCount;

    private final KRaftMetadataCache metadataCache =
        new KRaftMetadataCache(0, () -> KRaftVersion.KRAFT_VERSION_1);
    private final List<String> describeTopics = List.of(TOPIC_NAME);
    private final Set<String> metadataTopics = Set.of(TOPIC_NAME);

    @Setup(Level.Trial)
    public void setup() {
        MetadataDelta delta = new MetadataDelta.Builder()
            .setImage(MetadataImage.EMPTY)
            .build();

        IntStream.range(0, BROKER_COUNT).forEach(brokerId -> delta.replay(new RegisterBrokerRecord()
            .setBrokerId(brokerId)
            .setBrokerEpoch(100L)
            .setFenced(false)
            .setRack(null)
            .setEndPoints(endpoints(brokerId))
            .setIncarnationId(Uuid.randomUuid())));

        Uuid topicId = Uuid.randomUuid();
        delta.replay(new TopicRecord().setName(TOPIC_NAME).setTopicId(topicId));
        IntStream.range(0, partitionCount).forEach(partitionId -> delta.replay(new PartitionRecord()
            .setPartitionId(partitionId)
            .setTopicId(topicId)
            .setReplicas(List.of(0, 1, 3))
            .setIsr(List.of(0, 1, 3))
            .setRemovingReplicas(List.of())
            .setAddingReplicas(List.of())
            .setLeader(partitionId % BROKER_COUNT)
            .setLeaderEpoch(partitionId)
            .setPartitionEpoch(partitionId)
            .setLeaderRecoveryState(LeaderRecoveryState.RECOVERED.value())
            .setEligibleLeaderReplicas(List.of(1))
            .setLastKnownElr(List.of(3))));
        metadataCache.setImage(delta.apply(MetadataProvenance.EMPTY));
    }

    @Benchmark
    public List<MetadataResponseTopic> getTopicMetadata() {
        return metadataCache.getTopicMetadata(metadataTopics, LISTENER_NAME, false, true);
    }

    @Benchmark
    public DescribeTopicPartitionsResponseData describeTopicResponse() {
        return metadataCache.describeTopicResponse(
            describeTopics.iterator(),
            LISTENER_NAME,
            ignored -> 0,
            partitionCount,
            false
        );
    }

    private RegisterBrokerRecord.BrokerEndpointCollection endpoints(int brokerId) {
        RegisterBrokerRecord.BrokerEndpointCollection endpoints =
            new RegisterBrokerRecord.BrokerEndpointCollection();
        endpoints.add(new RegisterBrokerRecord.BrokerEndpoint()
            .setHost("host_" + brokerId)
            .setPort(9092)
            .setName(LISTENER_NAME.value())
            .setSecurityProtocol(SecurityProtocol.PLAINTEXT.id));
        return endpoints;
    }
}
