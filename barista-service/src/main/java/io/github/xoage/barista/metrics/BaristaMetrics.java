package io.github.xoage.barista.metrics;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

/// Метрики бариста: время приготовления заказа и сообщения
@Component
public class BaristaMetrics {

    private final MeterRegistry registry;
    private final Timer successTimer;
    private final Timer errorTimer;

    public BaristaMetrics(MeterRegistry registry) {
        this.registry = registry;
        this.successTimer = preparationTimer("success");
        this.errorTimer = preparationTimer("error");
    }

    private Timer preparationTimer(String outcome) {
        return Timer.builder("barista.order.preparation")
                .description("Время обработки заказа бариста")
                .tag("outcome", outcome)
                .publishPercentileHistogram() // бакеты нужны для histogram_quantile в Grafana
                .register(registry);
    }

    public Timer.Sample startPreparation() {
        return Timer.start(registry);
    }

    public void finishPreparation(Timer.Sample sample, boolean success) {
        sample.stop(success ? successTimer : errorTimer);
    }

    /// Вызывается, когда сообщение уже отправлено в DLT
    public void sentToDlt(String sourceTopic) {
        registry.counter("barista.dlt.messages", "topic", sourceTopic).increment();
    }
}
