package dev.ledger;

import static org.junit.jupiter.api.Assertions.*;

import java.util.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.server.ResponseStatusException;

@SpringBootTest(properties = { "ledger.stream=false", "ledger.cache=false" })
class LedgerTest {

  @Autowired
  Ledger ledger;

  @Autowired
  JdbcTemplate db;

  @Test
  void refundBeforeCharge() {
    String id = UUID.randomUUID().toString();
    var refund = new Ledger.Payment("r" + id, 500, id);
    assertEquals("pending", ledger.receive(refund).state());
    assertTrue(ledger.receive(refund).replay());
    assertThrows(ResponseStatusException.class, () ->
      ledger.receive(new Ledger.Payment("nested" + id, 500, refund.id()))
    );
    assertTrue(ledger.receive(refund).replay());
    assertEquals(
      0,
      db.queryForObject(
        "select count(*) from entries where transfer_id=?",
        Integer.class,
        refund.id()
      )
    );
    assertEquals(
      "reversed",
      ledger.receive(new Ledger.Payment(id, 500, null)).state()
    );
    assertEquals("posted", ledger.receive(refund).state());
    assertEquals(
      "failed",
      ledger.receive(new Ledger.Payment("other" + id, 500, id)).state()
    );
    assertEquals(
      "failed",
      ledger.receive(new Ledger.Payment("wrong" + id, 501, id)).state()
    );
    assertThrows(ResponseStatusException.class, () ->
      ledger.receive(new Ledger.Payment(id, 123, null))
    );
    assertEquals(
      0,
      db.queryForObject(
        "select sum(cents) from entries where transfer_id in (?,?) and account='merchant'",
        Long.class,
        id,
        "r" + id
      )
    );
  }

  @Test
  void concurrentReplays() throws Exception {
    String id = UUID.randomUUID().toString();
    ExecutorService pool = Executors.newFixedThreadPool(6);
    try {
      List<Callable<Ledger.Result>> calls = new ArrayList<>();
      for (int i = 0; i < 48; i++) {
        var p =
          i % 2 == 0
            ? new Ledger.Payment(id, 600, null)
            : new Ledger.Payment("r" + id, 600, id);
        calls.add(() -> ledger.receive(p));
      }
      int fresh = 0;
      for (var result : pool.invokeAll(calls))
        if (!result.get().replay()) fresh++;
      assertEquals(2, fresh);
      assertEquals(
        4,
        db.queryForObject(
          "select count(*) from entries where transfer_id in (?,?)",
          Integer.class,
          id,
          "r" + id
        )
      );
    } finally {
      pool.shutdownNow();
    }
  }

  @Test
  void shuffledStream() {
    String prefix = UUID.randomUUID().toString();
    var events = new ArrayList<Ledger.Payment>();
    for (int i = 0; i < 4000; i++) {
      String id = prefix + "c" + i;
      events.add(new Ledger.Payment(id, i + 1, null));
      events.add(new Ledger.Payment(prefix + "r" + i, i + 1, id));
    }
    var rng = new Random(1701);
    Collections.shuffle(events, rng);
    events.addAll(new ArrayList<>(events.subList(0, 2000)));
    Collections.shuffle(events, rng);
    assertEquals(
      2000,
      events.stream().map(ledger::receive).filter(Ledger.Result::replay).count()
    );
    assertEquals(
      16000,
      db.queryForObject(
        "select count(*) from entries where transfer_id like ?",
        Integer.class,
        prefix + "%"
      )
    );
    assertEquals(
      4000,
      db.queryForObject(
        "select count(*) from transfers where id like ? and state='reversed'",
        Integer.class,
        prefix + "%"
      )
    );
    assertEquals(
      0,
      db.queryForObject(
        "select count(*) from mismatches where id like ?",
        Integer.class,
        prefix + "%"
      )
    );
  }
}
