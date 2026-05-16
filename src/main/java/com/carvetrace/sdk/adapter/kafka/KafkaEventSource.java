/*
 * Copyright (c) 2026 Aryamind SARL
 * Licensed under the Apache License, Version 2.0
 */
package com.carvetrace.sdk.adapter.kafka;

import com.carvetrace.sdk.adapter.EventSource;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.Properties;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;

/**
 * Kafka {@link EventSource} for CarveTrace : reads from a Kafka topic and yields {@link RawRecord}
 * for each consumed message. Live-mode adapter (the dominant Kafka use case).
 *
 * <p>REPACKAGING.FULL Step 9 reference impl. Apache 2.0.
 */
public final class KafkaEventSource implements EventSource {

    private final KafkaConsumer<byte[], byte[]> consumer;
    private final String topic;
    private final String sourceId;

    public KafkaEventSource(String bootstrapServers, String groupId, String topic) {
        Objects.requireNonNull(bootstrapServers, "bootstrapServers");
        Objects.requireNonNull(groupId, "groupId");
        this.topic = Objects.requireNonNull(topic, "topic");
        Properties props = new Properties();
        props.put("bootstrap.servers", bootstrapServers);
        props.put("group.id", groupId);
        props.put("key.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer");
        props.put("value.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer");
        props.put("enable.auto.commit", "false");
        this.consumer = new KafkaConsumer<>(props);
        this.consumer.subscribe(Collections.singletonList(topic));
        this.sourceId = "kafka://" + bootstrapServers + "/" + topic;
    }

    @Override public String sourceId() { return sourceId; }
    @Override public boolean supportsLive() { return true; }
    @Override public boolean supportsBatch() { return false; }

    @Override
    public Iterator<RawRecord> poll(Duration timeout) {
        ConsumerRecords<byte[], byte[]> records = consumer.poll(timeout);
        List<RawRecord> out = new ArrayList<>(records.count());
        for (ConsumerRecord<byte[], byte[]> r : records) {
            String offset = r.partition() + ":" + r.offset();
            out.add(new RawRecord(r.value(), offset, topic, r.timestamp()));
        }
        return out.iterator();
    }

    @Override
    public Iterator<RawRecord> iterator() {
        throw new UnsupportedOperationException("KafkaEventSource is live-mode only");
    }

    @Override public void close() { consumer.close(); }
}
