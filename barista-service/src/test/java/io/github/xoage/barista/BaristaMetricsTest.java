package io.github.xoage.barista;

import io.github.xoage.barista.metrics.BaristaMetrics;
import io.micrometer.core.instrument.MockClock;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleConfig;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

class BaristaMetricsTest {

    private final MockClock clock = new MockClock();
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry(SimpleConfig.DEFAULT, clock);
    private final BaristaMetrics metrics = new BaristaMetrics(registry);

    @Test
    void seriesAreRegisteredWithZero_beforeFirstOrder() {
        assertThat(timer("success").count()).isZero();
        assertThat(timer("error").count()).isZero();
    }

    @Test
    void successfulPreparation_isRecordedWithItsDuration() {
        Timer.Sample sample = metrics.startPreparation();
        clock.add(5, TimeUnit.SECONDS);
        metrics.finishPreparation(sample, true);

        assertThat(timer("success").count()).isEqualTo(1);
        assertThat(timer("success").totalTime(TimeUnit.SECONDS)).isEqualTo(5.0);
        assertThat(timer("error").count()).isZero();
    }

    @Test
    void failedPreparation_goesToErrorSeries() {
        Timer.Sample sample = metrics.startPreparation();
        clock.add(20, TimeUnit.MILLISECONDS);
        metrics.finishPreparation(sample, false);

        assertThat(timer("error").count()).isEqualTo(1);
        assertThat(timer("success").count()).isZero();
    }

    @Test
    void sentToDlt_countsPerSourceTopic() {
        metrics.sentToDlt("orders.created");
        metrics.sentToDlt("orders.created");
        metrics.sentToDlt("other.topic");

        assertThat(registry.get("barista.dlt.messages").tag("topic", "orders.created").counter().count())
                .isEqualTo(2);
        assertThat(registry.get("barista.dlt.messages").tag("topic", "other.topic").counter().count())
                .isEqualTo(1);
    }

    private Timer timer(String outcome) {
        return registry.get("barista.order.preparation").tag("outcome", outcome).timer();
    }
}