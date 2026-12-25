package dev.ledger;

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
  @Scheduled(fixedDelay = 500)
  @Transactional(rollbackFor = Exception.class)
  public void publish() throws Exception {
    for (var row : db.queryForList(
      """
      select * from outbox where sent_at is null order by seq limit 100 for update skip locked
      """
    )) {
      String id = row.get("transfer_id").toString();
      kafka
        .send(TOPIC, id, row.get("seq") + ":" + id + ":" + row.get("state"))
        .get(16, TimeUnit.SECONDS);
      db.update("update outbox set sent_at=now() where seq=?", row.get("seq"));
    }
  }

  @KafkaListener(topics = TOPIC)
  public void consume(String message) {
    long seq = Long.parseLong(message.split(":", 2)[0]);
    db.update(
      "insert into receipts(seq) values (?) on conflict do nothing",
      seq
    );
  }
}
