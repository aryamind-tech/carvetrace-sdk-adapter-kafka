/*
 * Copyright (c) 2026 Aryamind SARL. All rights reserved.
 *
 * This file is part of Carvetrace commercial software.
 * Use is governed by the proprietary license at the repository root
 * (see LICENSE file). Commercial license terms apply.
 *
 * Unauthorized copying, distribution, modification, or use of this
 * file, via any medium, is strictly prohibited.
 */
package com.carvetrace.adapters.kafka;

import com.carvetrace.adapters.core.CarvetraceConnector;

/**
 * Adapter that bridges between a Kafka topic and an Carvetrace producer chain. Direction (Kafka -&gt;
 * Carvetrace or Carvetrace -&gt; Kafka) and consumer group / checkpoint semantics will be configured at
 * construction time.
 *
 * <p>Placeholder shell: the kafka-clients consumer/producer wiring will land in a follow-up prompt.
 * This class exists so the module has a compilable entry point.
 */
public final class KafkaBridgeConnector implements CarvetraceConnector {

    @Override
    public String name() {
        return "kafka-bridge";
    }

    @Override
    public void start() {
        throw new UnsupportedOperationException("KafkaBridgeConnector is a placeholder");
    }

    @Override
    public void stop() {}
}
