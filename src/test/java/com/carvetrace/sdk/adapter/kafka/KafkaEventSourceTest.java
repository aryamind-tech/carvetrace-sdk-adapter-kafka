/*
 * Copyright (c) 2026 Aryamind SARL
 * Licensed under the Apache License, Version 2.0
 */
package com.carvetrace.sdk.adapter.kafka;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.carvetrace.sdk.adapter.EventSource;
import org.junit.jupiter.api.Test;

class KafkaEventSourceTest {

    // Use a deliberately invalid broker so KafkaConsumer doesn't actually connect.
    private static final String FAKE_BROKER = "localhost:1";

    @Test
    void source_id_format() {
        try (EventSource src = new KafkaEventSource(FAKE_BROKER, "g1", "topic-a")) {
            assertEquals("kafka://" + FAKE_BROKER + "/topic-a", src.sourceId());
        }
    }

    @Test
    void capabilities_are_live_mode_only() {
        try (EventSource src = new KafkaEventSource(FAKE_BROKER, "g2", "topic-b")) {
            assertTrue(src.supportsLive());
            assertFalse(src.supportsBatch());
        }
    }

    @Test
    void batch_mode_throws() {
        try (EventSource src = new KafkaEventSource(FAKE_BROKER, "g3", "topic-c")) {
            assertThrows(UnsupportedOperationException.class, src::iterator);
        }
    }

    @Test
    void null_bootstrap_rejected() {
        assertThrows(NullPointerException.class, () -> new KafkaEventSource(null, "g", "t"));
    }
}
