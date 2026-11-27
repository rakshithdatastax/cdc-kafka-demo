package com.example.cdcdemo.service;

import com.example.cdcdemo.config.DemoProperties;
import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/**
 * Works out which CDC pipeline is live by watching where the agent's events land. The DSE agent
 * sends to exactly one platform per JVM (see k8s/pulsar-bench/40-dse-agent-switch.sh), so the
 * events topic that is still growing tells you which one: Kafka's end offsets vs. Pulsar's
 * msgInCounter, each sampled a few seconds apart. Both growing means a switch is mid-rollout.
 */
@Service
@RequiredArgsConstructor
public class ActivePipelineService {

    private static final long MIN_SAMPLE_GAP_MS = 3_000;
    private static final double ACTIVE_RATE = 0.5; // events/s; anything below is noise or idle

    private final DemoProperties props;
    private final PulsarService pulsarService;

    private KafkaConsumer<byte[], byte[]> offsetsConsumer;
    private Sample previous;
    private Map<String, Object> lastResult;

    private record Sample(long atMs, Long kafkaEvents, Long pulsarEvents) {}

    public synchronized Map<String, Object> active() {
        long now = System.currentTimeMillis();
        if (previous != null && lastResult != null && now - previous.atMs() < MIN_SAMPLE_GAP_MS) {
            return lastResult;
        }
        Sample current = new Sample(now, kafkaEventsEndOffset(), pulsarEventsIn());

        Double kafkaRate = previous == null ? null : rate(previous.kafkaEvents(), current.kafkaEvents(), now - previous.atMs());
        Double pulsarRate = previous == null ? null : rate(previous.pulsarEvents(), current.pulsarEvents(), now - previous.atMs());
        boolean kafkaLive = kafkaRate != null && kafkaRate >= ACTIVE_RATE;
        boolean pulsarLive = pulsarRate != null && pulsarRate >= ACTIVE_RATE;

        String active;
        if (previous == null) {
            active = "MEASURING";
        } else if (kafkaLive && pulsarLive) {
            active = "SWITCHING";
        } else if (kafkaLive) {
            active = "KAFKA";
        } else if (pulsarLive) {
            active = "PULSAR";
        } else if (kafkaRate == null || (pulsarService.enabled() && pulsarRate == null)) {
            // A side we couldn't measure might be the live one, so don't claim nothing is flowing.
            active = "UNKNOWN";
        } else {
            active = "IDLE";
        }

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("active", active);
        result.put("kafkaEventsPerSec", kafkaRate);
        result.put("pulsarEventsPerSec", pulsarRate);
        result.put("kafkaReachable", current.kafkaEvents() != null);
        result.put("pulsarEnabled", pulsarService.enabled());
        result.put("pulsarReachable", current.pulsarEvents() != null);
        result.put("sampledAt", Instant.ofEpochMilli(now).toString());

        previous = current;
        lastResult = result;
        return result;
    }

    // A null on either side, or a counter that went backwards (Pulsar resets msgInCounter when a
    // topic moves to another broker), means no rate for this sample rather than a wrong one.
    private static Double rate(Long before, Long after, long elapsedMs) {
        if (before == null || after == null || after < before || elapsedMs <= 0) {
            return null;
        }
        return (after - before) * 1000.0 / elapsedMs;
    }

    private Long pulsarEventsIn() {
        if (!pulsarService.enabled()) {
            return null;
        }
        Map<String, Object> stats = pulsarService.topicStats(props.getPulsar().getEventsTopic());
        return Boolean.TRUE.equals(stats.get("found")) ? (Long) stats.get("msgInCounter") : null;
    }

    private Long kafkaEventsEndOffset() {
        String topic = props.getLoadgen().getEventsTopic();
        try {
            if (offsetsConsumer == null) {
                Properties consumerProps = new Properties();
                consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, props.getKafka().getBootstrapServers());
                consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
                consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
                offsetsConsumer = new KafkaConsumer<>(consumerProps);
            }
            List<TopicPartition> partitions = offsetsConsumer.partitionsFor(topic, Duration.ofSeconds(3)).stream()
                    .map(p -> new TopicPartition(topic, p.partition()))
                    .toList();
            return offsetsConsumer.endOffsets(partitions, Duration.ofSeconds(3)).values().stream()
                    .mapToLong(Long::longValue).sum();
        } catch (Exception e) {
            // Drop the consumer so the next sample reconnects, e.g. after a port-forward restart.
            closeConsumer();
            return null;
        }
    }

    @PreDestroy
    synchronized void closeConsumer() {
        if (offsetsConsumer != null) {
            try {
                offsetsConsumer.close(Duration.ofSeconds(1));
            } catch (Exception ignored) {
                // closing a consumer whose broker is gone can throw; nothing to recover
            }
            offsetsConsumer = null;
        }
    }
}
