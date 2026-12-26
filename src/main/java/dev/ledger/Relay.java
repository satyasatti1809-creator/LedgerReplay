package dev.ledger;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

@Component
@ConditionalOnProperty(name = "ledger.stream", havingValue = "true")
class Relay {

  static final String TOPIC = "ledger.transitions";
  private final JdbcTemplate db;
  private final KafkaTemplate<String, String> kafka;

  Relay(JdbcTemplate db, KafkaTemplate<String, String> kafka) {
    this.db = db;
    this.kafka = kafka;
  }

  @Bean
  NewTopic transitions() {
    return new NewTopic(TOPIC, 1, (short) 1);
  }

  // A crash after the broker ack may repeat a message. The receipt key deduplicates it.
  @Scheduled(fixedDelay = 50)
  @Transactional(rollbackFor = Exception.class)
  public void publish() throws Exception {
    var rows = db.queryForList(
      """
      select * from outbox where sent_at is null order by seq limit 500 for update skip locked
      """
    );
    if (rows.isEmpty()) return;
    var acknowledgments = rows
      .stream()
      .map(row -> {
        String id = row.get("transfer_id").toString();
        return kafka.send(
          TOPIC,
          id,
          row.get("seq") + ":" + id + ":" + row.get("state")
        );
      })
      .toArray(CompletableFuture<?>[]::new);
    // Keep the whole selection eligible for retry if any one send fails.
    CompletableFuture.allOf(acknowledgments).get(16, TimeUnit.SECONDS);
    db.batchUpdate(
      "update outbox set sent_at=now() where seq=?",
      rows,
      500,
      (statement, row) -> statement.setLong(1, (Long) row.get("seq"))
    );
  }

  @KafkaListener(topics = TOPIC)
  public void consume(String message) {
    String[] parts = message.split(":", 3);
    long seq = Long.parseLong(parts[0]);
    // A replay cannot advance the projection twice. Recording delivery and
    // applying the delta share one SQL statement and therefore one commit.
    db.update(
      """
      WITH accepted AS (
        INSERT INTO receipts(seq)
        SELECT seq FROM outbox WHERE seq=? AND transfer_id=? AND state=?
        ON CONFLICT DO NOTHING RETURNING seq
      )
      INSERT INTO merchant_activity(transfer_id,seq,delta_cents)
      SELECT o.transfer_id,o.seq,e.cents FROM accepted a JOIN outbox o USING(seq)
      JOIN entries e ON e.transfer_id=o.transfer_id AND e.account='merchant'
      WHERE o.state='posted'
      """,
      seq,
      parts[1],
      parts[2]
    );
  }
}
