package com.kharshavardhan.ticketdrop.outbox;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
public class ConsumedEventRepository {

    private final JdbcTemplate jdbcTemplate;

    public ConsumedEventRepository(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    public boolean tryRecordConsumed(String consumerGroup, ConsumedStreamEvent event) {
        int inserted = jdbcTemplate.update(
                "INSERT INTO consumed_stream_events ("
                        + "consumer_group, event_id, stream_record_id, tenant_id, "
                        + "event_type, aggregate_type, aggregate_id, payload"
                        + ") VALUES (?, ?, ?, ?, ?, ?, ?, ?::jsonb) "
                        + "ON CONFLICT (consumer_group, event_id) DO NOTHING",
                consumerGroup,
                event.eventId(),
                event.streamRecordId(),
                event.tenantId(),
                event.eventType(),
                event.aggregateType(),
                event.aggregateId(),
                event.payloadJson()
        );
        return inserted == 1;
    }
}
