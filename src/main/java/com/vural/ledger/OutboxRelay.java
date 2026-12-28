package com.vural.ledger;

import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class OutboxRelay {
    private record Event(UUID id, String payload) {}

    private final JdbcTemplate db;
    private final KafkaTemplate<String, String> kafka;

    OutboxRelay(JdbcTemplate db, KafkaTemplate<String, String> kafka) {
        this.db = db;
        this.kafka = kafka;
    }

    @Transactional(rollbackFor = Exception.class)
    public boolean publishNext() throws Exception {
        var pending = db.query("""
                select event_id, payload from outbox where published_at is null
                order by created_at, event_id limit 1 for update skip locked
                """, (rs, n) -> new Event(rs.getObject(1, UUID.class), rs.getString(2)));
        if (pending.isEmpty()) {
            return false;
        }
        var event = pending.getFirst();
        try {
            kafka.send("transfers.v1", event.id().toString(), event.payload()).get(12, TimeUnit.SECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw interrupted;
        }
        db.update("update outbox set published_at = clock_timestamp() where event_id = ?", event.id());
        return true;
    }
}
