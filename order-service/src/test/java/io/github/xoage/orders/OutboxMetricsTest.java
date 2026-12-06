package io.github.xoage.orders;

import io.github.xoage.orders.outbox.OutboxEvent;
import io.github.xoage.orders.outbox.OutboxMetrics;
import io.github.xoage.orders.outbox.OutboxRelay;
import io.github.xoage.orders.outbox.OutboxRepository;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import tools.jackson.databind.json.JsonMapper;

import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class OutboxMetricsTest {

    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final OutboxRepository repository = mock(OutboxRepository.class);

    @SuppressWarnings("unchecked")
    private final KafkaTemplate<String, Object> kafka = mock(KafkaTemplate.class);

    private final OutboxMetrics metrics = new OutboxMetrics(registry, repository);
    private final OutboxRelay relay = new OutboxRelay(repository, kafka, JsonMapper.builder().build(), metrics);

    @Test
    void pendingGauge_readsCurrentValueOnEveryScrape() {
        when(repository.countBySentAtIsNull()).thenReturn(3L, 0L);

        Gauge gauge = registry.get("outbox.events.pending").gauge();

        assertThat(gauge.value()).isEqualTo(3.0);
        assertThat(gauge.value()).isZero();
    }

    @Test
    void publishErrors_startAtZero() {
        assertThat(registry.get("outbox.publish.errors").counter().count()).isZero();
    }

    @Test
    void kafkaDown_countsError_andKeepsEventPending() {
        OutboxEvent event = new OutboxEvent("7", "orders.created", "{\"orderId\":7}");
        when(repository.lockNextBatch()).thenReturn(List.of(event));
        when(kafka.send(anyString(), anyString(), any()))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("kafka down")));

        relay.publishPending();

        assertThat(registry.get("outbox.publish.errors").counter().count()).isEqualTo(1);
        assertThat(event.getSentAt()).isNull(); // событие ждёт следующей попытки
    }

    @Test
    void kafkaUp_doesNotCountErrors_andMarksEventSent() {
        OutboxEvent event = new OutboxEvent("8", "orders.created", "{\"orderId\":8}");
        when(repository.lockNextBatch()).thenReturn(List.of(event));
        when(kafka.send(anyString(), anyString(), any()))
                .thenReturn(CompletableFuture.completedFuture(null));

        relay.publishPending();

        assertThat(registry.get("outbox.publish.errors").counter().count()).isZero();
        assertThat(event.getSentAt()).isNotNull();
    }
}
