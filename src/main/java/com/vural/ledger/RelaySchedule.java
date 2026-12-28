package com.vural.ledger;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "relay.enabled", havingValue = "true")
class RelaySchedule {
    private final OutboxRelay relay;

    RelaySchedule(OutboxRelay relay) {
        this.relay = relay;
    }

    @Scheduled(fixedDelayString = "${relay.delay-ms:1000}")
    void tick() throws Exception {
        relay.publishNext();
    }
}
