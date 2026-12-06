package io.github.xoage.orders.service;

import io.github.xoage.orders.model.OrderStatus;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.EnumMap;
import java.util.Map;

/// Счётчики заказов по статусам
@Component
public class OrderMetrics {

    private final Map<OrderStatus, Counter> byStatus = new EnumMap<>(OrderStatus.class);

    public OrderMetrics(MeterRegistry registry) {
        for (OrderStatus status : OrderStatus.values()) {
            byStatus.put(status, Counter.builder("orders.by.status")
                    .description("Сколько раз заказы достигали статуса")
                    .tag("status", status.name())
                    .register(registry));
        }
    }

    /// Увеличивает счётчик после коммита транзакции: откатанный заказ в метрику не попадёт.
    public void statusReached(OrderStatus status) {
        Counter counter = byStatus.get(status);
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    counter.increment();
                }
            });
        } else {
            counter.increment();
        }
    }
}