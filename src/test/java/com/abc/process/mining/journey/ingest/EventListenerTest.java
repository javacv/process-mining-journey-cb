package com.abc.process.mining.journey.ingest;

import com.abc.process.mining.journey.core.StitchService;
import com.abc.process.mining.journey.model.EventPayload;
import com.couchbase.client.java.Collection;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.support.Acknowledgment;

import java.lang.reflect.Field;
import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/**
 * Unit tests for {@link EventListener}.
 *
 * Strategy:
 * - Construct EventListener with mocked Couchbase Collections and property values.
 * - Inject a mocked StitchService via reflection (since EventListener creates its own).
 * - Verify stitch.process(...) and ack.acknowledge() are called on a happy path.
 * - Verify malformed JSON results in a RuntimeException.
 */
public class EventListenerTest {

    @Test
    @DisplayName("onMessage(): forwards parsed EventPayload to StitchService and acknowledges offset")
    void onMessage_happyPath() throws Exception {
        // Mocks & SUT wiring
        Collection ckmaps = mock(Collection.class);
        Collection journeys = mock(Collection.class);
        long ttl = 1_000L, backoffMin = 5L, backoffMax = 10L; int retryMax = 1;

        EventListener listener = new EventListener(ckmaps, journeys, ttl, backoffMin, backoffMax, retryMax);

        // Inject a mocked StitchService into the private field
        StitchService stitch = mock(StitchService.class);
        Field f = EventListener.class.getDeclaredField("stitch");
        f.setAccessible(true);
        f.set(listener, stitch);

        // Build a valid JSON record
        String json = """
            {
              "eventId": "E100",
              "activity": "Credit Check",
              "correlationKeys": ["CK1","CK2"],
              "timestamp": "2025-08-17T12:34:56Z"
            }
            """;
        ConsumerRecord<String, String> rec = new ConsumerRecord<>("stitch-topic", 2, 0L, "key", json);
        Acknowledgment ack = mock(Acknowledgment.class);

        // Exercise
        assertDoesNotThrow(() -> listener.onMessage(rec, ack));

        // Verify: process called with expected EventPayload + owner derived from partition
        ArgumentCaptor<EventPayload> payloadCap = ArgumentCaptor.forClass(EventPayload.class);
        ArgumentCaptor<String> ownerCap = ArgumentCaptor.forClass(String.class);
        verify(stitch, times(1)).process(payloadCap.capture(), ownerCap.capture());

        EventPayload p = payloadCap.getValue();
        assertEquals("E100", p.eventId());
        assertEquals("Credit Check", p.activity());
        assertEquals(List.of("CK1", "CK2"), p.correlationKeys());
        // EventListener currently uses Instant.now() as a fallback; just assert not null
        assertNotNull(p.timestamp());
        assertTrue(p.timestamp() instanceof Instant);

        assertEquals("c2", ownerCap.getValue()); // partition 2 -> "c2"

        // Verify acknowledgment
        verify(ack, times(1)).acknowledge();
    }

    @Test
    @DisplayName("onMessage(): malformed JSON wraps and throws RuntimeException")
    void onMessage_badJson_throws() throws Exception {
        Collection ckmaps = mock(Collection.class);
        Collection journeys = mock(Collection.class);
        EventListener listener = new EventListener(ckmaps, journeys, 1000L, 5L, 10L, 1);

        // Inject mocked StitchService (won't be reached if parsing fails)
        StitchService stitch = mock(StitchService.class);
        Field f = EventListener.class.getDeclaredField("stitch");
        f.setAccessible(true);
        f.set(listener, stitch);

        String badJson = "{ not-valid-json ";
        ConsumerRecord<String, String> rec = new ConsumerRecord<>("stitch-topic", 0, 0L, "k", badJson);
        Acknowledgment ack = mock(Acknowledgment.class);

        RuntimeException ex = assertThrows(RuntimeException.class, () -> listener.onMessage(rec, ack));
        assertNotNull(ex.getCause()); // Jackson parse exception wrapped
        verify(ack, never()).acknowledge();
        verify(stitch, never()).process(any(), any());
    }
}

