package io.github.xoage.barista.kitchen;

import io.github.xoage.barista.config.KafkaTopicsConfig;
import io.github.xoage.barista.events.OrderCreatedEvent;
import io.github.xoage.barista.events.OrderStatusChangedEvent;
import io.github.xoage.barista.metrics.BaristaMetrics;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;

@Component
public class OrderListener {

    private static final Logger log = LoggerFactory.getLogger(OrderListener.class);

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final Duration preparationTime;
    private final BaristaMetrics metrics;

    public OrderListener(KafkaTemplate<String, Object> kafkaTemplate,
                         @Value("${barista.preparation-time}") Duration preparationTime,
                         BaristaMetrics metrics) {
        this.kafkaTemplate = kafkaTemplate;
        this.preparationTime = preparationTime;
        this.metrics = metrics;
    }

    @KafkaListener(topics = "orders.created")
    public void onOrderCreated(OrderCreatedEvent event) throws InterruptedException {
        Timer.Sample sample = metrics.startPreparation();
        boolean success = false;
        try {
            log.info("Новый заказ {}: {} для {}", event.orderId(), event.drink(), event.customerName());
            // демонстрационная поломка: так можно вызвать ошибку обработки по желанию
            if ("сломанный".equalsIgnoreCase(event.drink())) {
                throw new IllegalStateException("Кофемашина сломалась на заказе " + event.orderId());
            }
            sendStatus(event.orderId(), "PREPARING");

            Thread.sleep(preparationTime.toMillis());

            sendStatus(event.orderId(), "READY");
            log.info("Заказ {} готов: {}", event.orderId(), event.drink());
            success = true;
        } finally {
            metrics.finishPreparation(sample, success);
        }
    }

    private void sendStatus(Long orderId, String status) {
        kafkaTemplate.send(KafkaTopicsConfig.ORDERS_STATUS_CHANGED,
                orderId.toString(),
                new OrderStatusChangedEvent(orderId, status));
    }
}
