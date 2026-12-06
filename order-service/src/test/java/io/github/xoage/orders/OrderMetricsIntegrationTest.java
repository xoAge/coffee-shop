package io.github.xoage.orders;

import io.github.xoage.orders.events.OrderStatusChangedEvent;
import io.github.xoage.orders.model.Order;
import io.github.xoage.orders.service.OrderService;
import io.micrometer.core.instrument.MeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.core.KafkaTemplate;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/// Метрики order-service на настоящих PostgreSQL и Kafka.
@SpringBootTest(properties = "ORDERS_DB_PASSWORD=unused")
@Import(TestcontainersConfiguration.class)
class OrderMetricsIntegrationTest {

    @Autowired
    private OrderService orderService;

    @Autowired
    private KafkaTemplate kafkaTemplate;

    @Autowired
    private MeterRegistry registry;

    @Test
    void createOrder_incrementsNewCounter() {
        double before = statusCount("NEW");

        orderService.create("мокко", "Тест");

        assertThat(statusCount("NEW")).isEqualTo(before + 1);
    }

    @Test
    void statusEvents_countOnlyRealTransitions() {
        Order order = orderService.create("раф", "Тест");
        String key = order.getId().toString();
        double readyBefore = statusCount("READY");
        double preparingBefore = statusCount("PREPARING");

        kafkaTemplate.send("orders.status-changed", key, new OrderStatusChangedEvent(order.getId(), "READY"));
        kafkaTemplate.send("orders.status-changed", key, new OrderStatusChangedEvent(order.getId(), "PREPARING"));
        kafkaTemplate.send("orders.status-changed", key, new OrderStatusChangedEvent(order.getId(), "READY"));

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(statusCount("READY")).isEqualTo(readyBefore + 1));

        // даём слушателю обработать лишние события: счётчики не должны сдвинуться
        await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
            assertThat(statusCount("READY")).isEqualTo(readyBefore + 1);
            assertThat(statusCount("PREPARING")).isEqualTo(preparingBefore);
        });
    }

    @Test
    void pendingGauge_dropsToZeroOnceRelayPublishesEverything() {
        orderService.create("флэт уайт", "Тест");

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(registry.get("outbox.events.pending").gauge().value()).isZero());
    }

    private double statusCount(String status) {
        return registry.get("orders.by.status").tag("status", status).counter().count();
    }
}