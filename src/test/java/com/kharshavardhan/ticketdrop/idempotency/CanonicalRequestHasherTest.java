package com.kharshavardhan.ticketdrop.idempotency;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class CanonicalRequestHasherTest {

    private final CanonicalRequestHasher hasher = new CanonicalRequestHasher();

    @Test
    void producesIdenticalSha256RegardlessOfKeyOrder() {
        Map<String, Object> first = new LinkedHashMap<>();
        first.put("tierId", "44444444-4444-4444-8444-444444444401");
        first.put("quantity", 2);
        first.put("customerId", "cust-42");
        first.put("seatIds", List.of("a", "b"));

        Map<String, Object> second = new LinkedHashMap<>();
        second.put("seatIds", List.of("a", "b"));
        second.put("customerId", "cust-42");
        second.put("quantity", 2);
        second.put("tierId", "44444444-4444-4444-8444-444444444401");

        String hash1 = hasher.sha256Hex(first);
        String hash2 = hasher.sha256Hex(second);

        assertThat(hash1).hasSize(64).matches("^[a-f0-9]{64}$");
        assertThat(hash1).isEqualTo(hash2);
        assertThat(hasher.canonicalJson(first)).isEqualTo(hasher.canonicalJson(second));
    }

    @Test
    void producesDifferentHashWhenPayloadDiffers() {
        Map<String, Object> first = Map.of("customerId", "cust-42", "quantity", 2);
        Map<String, Object> second = Map.of("customerId", "cust-42", "quantity", 3);

        assertThat(hasher.sha256Hex(first)).isNotEqualTo(hasher.sha256Hex(second));
    }
}
