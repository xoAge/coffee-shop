package io.github.xoage.orders.outbox;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

/// Метрики outbox: сколько событий ждёт отправки и сколько попыток публикации провалилось
@Component
public class OutboxMetrics {

    private final Counter publishErrors;

    public OutboxMetrics(MeterRegistry registry, OutboxRepository outboxRepository) {
        // значение считается при каждом запросе метрик
        Gauge.builder("outbox.events.pending", outboxRepository, OutboxRepository::countBySentAtIsNull)
                .description("События в outbox, ещё не опубликованные в Kafka")
                .register(registry);

        this.publishErrors = Counter.builder("outbox.publish.errors")
                .description("Неудачные попытки опубликовать событие из outbox в Kafka")
                .register(registry);
    }

    public void publishFailed() {
        publishErrors.increment();
    }
}
