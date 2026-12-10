package org.studentdiscounts.moderation;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.List;
import java.util.Map;
import org.springframework.dao.DataAccessException;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.web.bind.annotation.*;

@RestController
class ModerationOperations {
  private static final String METRICS_SQL =
      """
      with command_metrics as (
        select count(*) as commands_pending,
               coalesce(extract(epoch from now() - min(created_at)), 0) as commands_age
        from commands where state = 'PENDING'
      ), outbox_metrics as (
        select count(*) as outbox_pending,
               coalesce(extract(epoch from now() - min(created_at)), 0) as outbox_age
        from outbox where published_at is null
      ), queue_metrics as (
        select count(*) as queue_pending,
               coalesce(extract(epoch from now() - min(snapshots.occurred_at)), 0) as queue_age
        from reviews join snapshots using (version_id)
        where reviews.submission_status = 'PENDING_REVIEW'
      ), decision_metrics as (
        select count(*) as decisions_total,
               count(*) filter (where reason ~ '[^[:space:]]') as decisions_with_reason,
               count(*) filter (where action in ('CHANGES_REQUESTED', 'REQUEST_EVIDENCE'))
                 as decisions_returned,
               coalesce(percentile_cont(0.5) within group (order by greatest(0,
                 extract(epoch from decisions.occurred_at - snapshots.occurred_at))),
                 'NaN'::double precision) as decisions_median
        from decisions join snapshots using (version_id)
        where decisions.occurred_at >= now() - interval '24 hours'
          and action in ('APPROVE', 'REJECT', 'CHANGES_REQUESTED', 'REQUEST_EVIDENCE')
      )
      select command_metrics.*, outbox_metrics.*, queue_metrics.*, decision_metrics.*,
             (select count(*) from consumer_failures) as consumer_failures,
             (select count(*) from reports where state in ('OPEN', 'TRIAGED', 'ESCALATED'))
               as reports_open
      from command_metrics cross join outbox_metrics cross join queue_metrics
      cross join decision_metrics
      """;

  private record Signals(
      double commandsPending,
      double commandsAge,
      double outboxPending,
      double outboxAge,
      double queuePending,
      double queueAge,
      double decisionsTotal,
      double decisionsWithReason,
      double decisionsReturned,
      double decisionsMedian,
      double consumerFailures,
      double reportsOpen) {
    private static final double MISSING = Double.NaN;
    private static final Signals UNAVAILABLE =
        new Signals(
            MISSING, MISSING, MISSING, MISSING, MISSING, MISSING, MISSING, MISSING, MISSING,
            MISSING, MISSING, MISSING);
  }

  private final ReviewStore store;
  private volatile Signals signals = Signals.UNAVAILABLE;

  ModerationOperations(ReviewStore store, MeterRegistry metrics) {
    this.store = store;
    metrics.gauge("moderation.commands.pending", this, s -> s.signals.commandsPending());
    metrics.gauge("moderation.commands.oldest.seconds", this, s -> s.signals.commandsAge());
    metrics.gauge("moderation.outbox.pending", this, s -> s.signals.outboxPending());
    metrics.gauge("moderation.outbox.oldest.seconds", this, s -> s.signals.outboxAge());
    metrics.gauge("moderation.queue.pending", this, s -> s.signals.queuePending());
    Gauge.builder("moderation.queue.oldest.seconds", this, s -> s.signals.queueAge())
        .description("Age since immutable version submitted")
        .register(metrics);
    metrics.gauge("moderation.decisions.window.total", this, s -> s.signals.decisionsTotal());
    metrics.gauge(
        "moderation.decisions.window.with_reason", this, s -> s.signals.decisionsWithReason());
    metrics.gauge("moderation.decisions.window.returned", this, s -> s.signals.decisionsReturned());
    metrics.gauge(
        "moderation.decisions.window.median.seconds", this, s -> s.signals.decisionsMedian());
    metrics.gauge("moderation.consumer.failures", this, s -> s.signals.consumerFailures());
    metrics.gauge("moderation.reports.open", this, s -> s.signals.reportsOpen());
  }

  @Scheduled(fixedDelay = 60000)
  void refreshMetrics() {
    try {
      signals =
          store
              .jdbc()
              .query(
                  METRICS_SQL,
                  statement -> statement.setQueryTimeout(1),
                  rs -> {
                    rs.next();
                    return new Signals(
                        rs.getDouble("commands_pending"),
                        rs.getDouble("commands_age"),
                        rs.getDouble("outbox_pending"),
                        rs.getDouble("outbox_age"),
                        rs.getDouble("queue_pending"),
                        rs.getDouble("queue_age"),
                        rs.getDouble("decisions_total"),
                        rs.getDouble("decisions_with_reason"),
                        rs.getDouble("decisions_returned"),
                        rs.getDouble("decisions_median"),
                        rs.getDouble("consumer_failures"),
                        rs.getDouble("reports_open"));
                  });
    } catch (DataAccessException unavailable) {
      signals = Signals.UNAVAILABLE;
    }
  }

  @Scheduled(fixedDelay = 60000)
  void pruneRateWindows() {
    store
        .jdbc()
        .update(
            "delete from request_windows where minute<date_trunc('minute',now())-interval '2"
                + " minutes'");
  }

  @GetMapping("/api/v1/moderation/consumer-failures")
  @PreAuthorize("hasRole('SENIOR_MODERATOR')")
  List<Map<String, Object>> failures(@RequestParam(defaultValue = "20") int limit) {
    ReviewService.bound(limit);
    return store.records(
        "select * from consumer_failures order by occurred_at desc limit ?", limit);
  }
}
