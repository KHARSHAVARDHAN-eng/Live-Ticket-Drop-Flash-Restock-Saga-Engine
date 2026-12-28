package com.kharshavardhan.ticketdrop.outbox;

import java.util.Map;

public interface OutboxStreamPublisher {

    String publish(OutboxEventRow event);

    String publishToDlq(Map<String, String> fields);
}
