package io.github.xoage.barista.config;

import io.github.xoage.barista.metrics.BaristaMetrics;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ConsumerRecordRecoverer;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

/// Что делать, если бариста не смог обработать заказ.
@Configuration
public class KafkaErrorHandlingConfig {

    public static final String ORDERS_CREATED_DLT = "orders.created.dlt";

    /// Топик для заказов, которые не удалось обработать.
    @Bean
    public NewTopic ordersCreatedDltTopic() {
        return TopicBuilder.name(ORDERS_CREATED_DLT)
                .partitions(3)
                .replicas(1)
                .build();
    }

    @Bean
    public DefaultErrorHandler errorHandler(KafkaTemplate kafkaTemplate, BaristaMetrics metrics) {
        // после неудачи - отправить сообщение в .dlt, в ту же партицию
        DeadLetterPublishingRecoverer dltRecoverer = new DeadLetterPublishingRecoverer(kafkaTemplate,
                (record, exception) -> new TopicPartition(record.topic() + ".dlt", record.partition()));

        // считаем только после успешной отправки
        ConsumerRecordRecoverer recoverer = (record, exception) -> {
            dltRecoverer.accept(record, exception);
            metrics.sentToDlt(record.topic());
        };

        // 1 попытка + 2 повтора с паузой 1 секунда
        DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, new FixedBackOff(1000L, 2L));

        handler.addNotRetryableExceptions(IllegalArgumentException.class);

        return handler;
    }
}
