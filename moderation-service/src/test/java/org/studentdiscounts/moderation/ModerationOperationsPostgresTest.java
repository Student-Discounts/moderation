package org.studentdiscounts.moderation;

import static org.junit.jupiter.api.Assertions.*;

import io.micrometer.core.instrument.MeterRegistry;
import java.time.Instant;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tools.jackson.databind.ObjectMapper;

@Testcontainers
@SpringBootTest(
    properties = {
      "moderation.listener-enabled=false",
      "moderation.outbox-enabled=false",
      "moderation.local-topics-enabled=false",
      "spring.kafka.bootstrap-servers=localhost:1",
      "spring.security.oauth2.resourceserver.jwt.issuer-uri=http://localhost:18080",
      "spring.security.oauth2.resourceserver.jwt.jwk-set-uri=http://localhost:18080/.well-known/jwks.json"
    })
class ModerationOperationsPostgresTest {
  @Container
  static final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:17-alpine");

  @DynamicPropertySource
  static void database(DynamicPropertyRegistry properties) {
    properties.add("spring.datasource.url", postgres::getJdbcUrl);
    properties.add("spring.datasource.username", postgres::getUsername);
    properties.add("spring.datasource.password", postgres::getPassword);
  }

  @Autowired ModerationOperations operations;
  @Autowired MeterRegistry meters;
  @Autowired JdbcTemplate jdbc;
  @Autowired ReviewService reviews;
  @Autowired WorkflowService workflow;
  @Autowired ObjectMapper json;

  @Test
  @Timeout(15)
  void queueAgeAndDecisionWindowUseImmutableSubmissionTimeAndExcludePrivateDetails()
      throws Exception {
    operations.refreshMetrics();
    assertEquals(0, gauge("queue.pending"));
    assertEquals(0, gauge("queue.oldest.seconds"));
    assertEquals(0, gauge("decisions.window.total"));
    assertTrue(Double.isNaN(gauge("decisions.window.median.seconds")));

    UUID submission = UUID.randomUUID();
    UUID version = UUID.randomUUID();
    UUID author = UUID.randomUUID();
    UUID actor = UUID.randomUUID();
    String reason = "private-reason-sentinel";
    jdbc.update(
        """
        insert into reviews(submission_id, author_id, version_id, version_no,
                            submission_status, submission_row_version)
        values (?, ?, ?, 1, 'PENDING_REVIEW', 3)
        """,
        submission,
        author,
        version);
    jdbc.update(
        """
        insert into snapshots(version_id, submission_id, version_no, payload,
                              payload_schema_version, content_sha256, author_id, occurred_at)
        values (?, ?, 1, '{}', 1, repeat('a',64), ?, now() - interval '120 seconds')
        """,
        version,
        submission,
        author);
    operations.refreshMetrics();
    assertEquals(1, gauge("queue.pending"));
    assertTrue(gauge("queue.oldest.seconds") >= 120);

    var moderator = new ReviewRules.Actor(actor, Set.of("MODERATOR"));
    reviews.command(
        submission,
        moderator,
        "claim",
        0,
        new ReviewService.Command(ReviewRules.Action.CLAIM, version, 1, null),
        "metrics-test");
    confirm(submission, version, actor, 1, 4, "PENDING_REVIEW", "IN_REVIEW");
    reviews.command(
        submission,
        moderator,
        "change",
        2,
        new ReviewService.Command(ReviewRules.Action.CHANGES_REQUESTED, version, 1, reason),
        "metrics-test");
    operations.refreshMetrics();
    assertEquals(0, gauge("queue.pending"));
    assertEquals(0, gauge("decisions.window.total"));
    assertTrue(Double.isNaN(gauge("decisions.window.median.seconds")));

    confirm(submission, version, actor, 2, 5, "IN_REVIEW", "CHANGES_REQUESTED");
    operations.refreshMetrics();
    assertEquals(1, gauge("decisions.window.total"));
    assertEquals(1, gauge("decisions.window.with_reason"));
    assertEquals(1, gauge("decisions.window.returned"));
    assertTrue(gauge("decisions.window.median.seconds") >= 120);
    for (var meter : meters.getMeters()) {
      if (meter.getId().getName().startsWith("moderation.")) {
        String identity = meter.getId().toString();
        assertFalse(identity.contains(actor.toString()));
        assertFalse(identity.contains(reason));
      }
    }

    try (var connection = jdbc.getDataSource().getConnection();
        var statement = connection.createStatement()) {
      connection.setAutoCommit(false);
      statement.execute("lock table decisions in access exclusive mode");
      operations.refreshMetrics();
      assertTrue(Double.isNaN(gauge("queue.pending")));
      assertTrue(Double.isNaN(gauge("decisions.window.returned")));
      connection.rollback();
    }
    operations.refreshMetrics();
    assertEquals(1, gauge("decisions.window.returned"));
  }

  private double gauge(String name) {
    return meters.get("moderation." + name).gauge().value();
  }

  private void confirm(
      UUID submission,
      UUID version,
      UUID actor,
      int sequence,
      int rowVersion,
      String from,
      String to) {
    var event = json.createObjectNode();
    event
        .put("eventId", UUID.randomUUID().toString())
        .put("eventType", "SubmissionStatusChanged")
        .put("producer", "submission")
        .put("schemaVersion", 1)
        .put("occurredAt", Instant.now().toString())
        .put("correlationId", "metrics-test")
        .put("aggregateSequence", sequence);
    event
        .putObject("data")
        .put("submissionId", submission.toString())
        .put("versionId", version.toString())
        .put("versionNo", 1)
        .put("fromStatus", from)
        .put("toStatus", to)
        .put("rowVersion", rowVersion)
        .put("expectedRowVersion", rowVersion - 1)
        .put("actorId", actor.toString());
    workflow.accept(event.toString(), submission.toString());
  }
}
