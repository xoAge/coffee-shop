package io.github.xoage.barista;

import io.github.xoage.barista.events.OrderCreatedEvent;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.core.KafkaTemplate;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Метрики barista-service на настоящей Kafka.
 */
@SpringBootTest(properties = "barista.preparation-time=100ms")
@Import(TestcontainersConfiguration.class)
class BaristaMetricsIntegrationTest {

    @Autowired
    private KafkaTemplate kafkaTemplate;

    @Autowired
    private MeterRegistry registry;

    @Test
    void successfulOrder_isRecordedByTimer() {
        long countBefore = timer("success").count();
        double secondsBefore = timer("success").totalTime(TimeUnit.SECONDS);

        kafkaTemplate.send("orders.created", "1001", new OrderCreatedEvent(1001L, "латте", "Тест"));

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(timer("success").count()).isGreaterThanOrEqualTo(countBefore + 1));
        assertThat(timer("success").totalTime(TimeUnit.SECONDS)).isGreaterThanOrEqualTo(secondsBefore + 0.1);
    }

    @Test
    void failingOrder_isRecordedAsErrorAndCountedInDlt() {
        long errorsBefore = timer("error").count();
        double dltBefore = dltCount();

        kafkaTemplate.send("orders.created", "1002", new OrderCreatedEvent(1002L, "сломанный", "Тест"));

        // 1 попытка + 2 повтора, затем DLT
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
            assertThat(timer("error").count()).isGreaterThanOrEqualTo(errorsBefore + 1);
            assertThat(dltCount()).isGreaterThanOrEqualTo(dltBefore + 1);
        });
    }

    private Timer timer(String outcome) {
        return registry.get("barista.order.preparation").tag("outcome", outcome).timer();
    }

    private double dltCount() {
        Counter counter = registry.find("barista.dlt.messages").tag("topic", "orders.created").counter();
        return counter == null ? 0 : counter.count();
    }
}