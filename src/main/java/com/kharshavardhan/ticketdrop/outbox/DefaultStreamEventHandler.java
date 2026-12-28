package com.kharshavardhan.ticketdrop.outbox;

import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
public class DefaultStreamEventHandler implements StreamEventHandler {

    private static final Logger LOGGER = LoggerFactory.getLogger(DefaultStreamEventHandler.class);

    private final AtomicLong processedCount = new AtomicLong(0);

    @Override
    public void handle(ConsumedStreamEvent event) {
        long count = processedCount.incrementAndGet();
        LOGGER.debug("Consumed stream event #{} [type={}, eventId={}, aggregate={}:{}, recordId={}]",
                count,
                event.eventType(),
                event.eventId(),
                event.aggregateType(),
                event.aggregateId(),
                event.streamRecordId());
    }

    public long processedCount() {
        return processedCount.get();
    }
}
