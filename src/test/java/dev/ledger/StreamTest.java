package dev.ledger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;

@DirtiesContext
@SpringBootTest(
  properties = {
    "ledger.stream=true",
    "ledger.cache=false",
    "spring.datasource.hikari.maximum-pool-size=4",
    "spring.datasource.hikari.connection-init-sql=CREATE SCHEMA IF NOT EXISTS relay_test; SET search_path TO relay_test",
  }
)
@EmbeddedKafka(
  partitions = 1,
  topics = "ledger.transitions",
  kraft = true,
  bootstrapServersProperty = "spring.kafka.bootstrap-servers"
)
class StreamTest {

  @Autowired
  Ledger ledger;

  @Autowired
  JdbcTemplate db;

  @Autowired
  Relay relay;

  @Test
  void receiptIsIdempotent() {
    String id = UUID.randomUUID().toString();
    ledger.receive(new Ledger.Payment(id, 100, null));
    long seq = db.queryForObject(
      "select seq from outbox where transfer_id=?",
      Long.class,
      id
    );
    await()
      .atMost(Duration.ofSeconds(40))
      .untilAsserted(() ->
        assertThat(
          db.queryForObject(
            "select count(*) from receipts where seq=?",
            Integer.class,
            seq
          )
        ).isOne()
      );
    relay.consume(seq + ":" + id + ":posted");
    assertThat(
      db.queryForObject(
        "select delta_cents from merchant_activity where transfer_id=?",
        Long.class,
        id
      )
    ).isEqualTo(100L);
    ledger.receive(new Ledger.Payment("r" + id, 100, id));
    await()
      .atMost(Duration.ofSeconds(30))
      .untilAsserted(() -> {
        assertThat(
          db.queryForObject(
            "select count(*) from merchant_activity where transfer_id in (?,?)",
            Integer.class,
            id,
            "r" + id
          )
        ).isEqualTo(2);
        assertThat(
          db.queryForObject(
            "select sum(delta_cents) from merchant_activity where transfer_id in (?,?)",
            Long.class,
            id,
            "r" + id
          )
        ).isZero();
      });
    assertThat(
      db.queryForObject(
        "select count(*) from receipts where seq=?",
        Integer.class,
        seq
      )
    ).isOne();
  }
}
