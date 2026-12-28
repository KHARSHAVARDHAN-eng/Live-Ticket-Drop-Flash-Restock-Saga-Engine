package com.kharshavardhan.ticketdrop.outbox;

public interface StreamEventHandler {

    void handle(ConsumedStreamEvent event);
}
