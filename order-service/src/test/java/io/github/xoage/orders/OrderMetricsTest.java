package io.github.xoage.orders;

import io.github.xoage.orders.model.OrderStatus;
import io.github.xoage.orders.service.OrderMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import static org.assertj.core.api.Assertions.assertThat;

class OrderMetricsTest {

    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final OrderMetrics metrics = new OrderMetrics(registry);

    @Test
    void allStatuses_areRegisteredWithZero() {
        for (OrderStatus status : OrderStatus.values()) {
            assertThat(count(status)).isZero();
        }
    }

    @Test
    void statusReached_withoutTransaction_incrementsImmediately() {
        metrics.statusReached(OrderStatus.READY);

        assertThat(count(OrderStatus.READY)).isEqualTo(1);
        assertThat(count(OrderStatus.NEW)).isZero();
    }

    @Test
    void statusReached_inTransaction_countsOnlyAfterCommit() {
        TransactionSynchronizationManager.initSynchronization();
        try {
            metrics.statusReached(OrderStatus.NEW);
            assertThat(count(OrderStatus.NEW)).isZero();

            TransactionSynchronizationManager.getSynchronizations()
                    .forEach(TransactionSynchronization::afterCommit);
            assertThat(count(OrderStatus.NEW)).isEqualTo(1);
        } finally {
            TransactionSynchronizationManager.clearSynchronization();
        }
    }

    @Test
    void statusReached_inRolledBackTransaction_isNotCounted() {
        TransactionSynchronizationManager.initSynchronization();
        try {
            metrics.statusReached(OrderStatus.NEW);
        } finally {
            TransactionSynchronizationManager.clearSynchronization();
        }

        assertThat(count(OrderStatus.NEW)).isZero();
    }

    private double count(OrderStatus status) {
        return registry.get("orders.by.status").tag("status", status.name()).counter().count();
    }
}
