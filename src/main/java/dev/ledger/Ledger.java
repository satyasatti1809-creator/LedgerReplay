package dev.ledger;

import jakarta.validation.Valid;
import jakarta.validation.constraints.*;
import java.time.Duration;
import java.util.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.*;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.*;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@SpringBootApplication
@EnableScheduling
@RestController
public class Ledger {

  public static void main(String[] args) {
    SpringApplication.run(Ledger.class, args);
  }

  static final String KEY = "[a-zA-Z0-9_-]{1,80}";

  public record Payment(
    @NotNull @Pattern(regexp = KEY) String id,
    @Positive @Max(100000000000L) long cents,
    @Pattern(regexp = KEY) String refundOf
  ) {}

  record Result(String id, String state, boolean replay) {}

  private final JdbcTemplate db;
  private final TransactionTemplate tx;
  private final StringRedisTemplate cache;

  @Value("${ledger.cache}")
  boolean caching;

  private volatile long lastErrors = -1;

  Ledger(JdbcTemplate db, TransactionTemplate tx, StringRedisTemplate cache) {
    this.db = db;
    this.tx = tx;
    this.cache = cache;
  }

  // The cache holds immutable outcomes only. A posted charge may still be reversed.
  @PostMapping("/api/transfers")
  Result receive(@Valid @RequestBody Payment p) {
    if (p.id.equals(p.refundOf)) throw new ResponseStatusException(
      HttpStatus.BAD_REQUEST
    );
    String key =
      "ledger:v1:" +
      p.id +
      ":" +
      p.cents +
      ":" +
      (p.refundOf == null ? "" : p.refundOf);
    if (caching) {
      try {
        String hit = cache.opsForValue().get(key);
        if (hit != null) return new Result(p.id, hit, true);
      } catch (DataAccessException ignored) {
        /* SQL remains authoritative. */
      }
    }
    Result result = Objects.requireNonNull(tx.execute(status -> accept(p)));
    if (
      caching &&
      !result.state.equals("pending") &&
      (p.refundOf != null || result.state.equals("reversed"))
    ) {
      try {
        cache.opsForValue().set(key, result.state, Duration.ofMinutes(5));
      } catch (DataAccessException ignored) {
        /* post-commit best effort */
      }
    }
    return result;
  }

  private Result accept(Payment p) {
    // Lock the whole payment family, even when the parent row doesn't exist yet.
    String root = p.refundOf == null ? p.id : p.refundOf;
    // Take both IDs in a stable order so a future parent cannot be registered as a refund.
    for (String lock : new TreeSet<>(List.of(root, p.id))) {
      db.queryForObject(
        "select pg_advisory_xact_lock(hashtextextended(?,0))",
        Object.class,
        lock
      );
    }
    if (
      p.refundOf != null &&
      Boolean.TRUE.equals(
        db.queryForObject(
          "select exists(select 1 from transfers where refund_of=? or (id=? and refund_of is not null))",
          Boolean.class,
          p.id,
          p.refundOf
        )
      )
    ) {
      throw new ResponseStatusException(
        HttpStatus.CONFLICT,
        "A refund must reference a charge and cannot itself be a charge"
      );
    }
    int added = db.update(
      """
      insert into transfers(id,cents,refund_of,state) values(?,?,?,'pending')
      on conflict(id) do nothing
      """,
      p.id,
      p.cents,
      p.refundOf
    );
    if (added == 0) {
      var row = db.queryForMap("select * from transfers where id=?", p.id);
      if (
        !Objects.equals(row.get("refund_of"), p.refundOf) ||
        (Long) row.get("cents") != p.cents
      ) throw new ResponseStatusException(
        HttpStatus.CONFLICT,
        "ID already bound to another operation"
      );
      return new Result(p.id, (String) row.get("state"), true);
    }
    if (p.refundOf == null) post(p.id, p.cents);
    var charge = db.queryForList("select * from transfers where id=?", root);
    if (charge.isEmpty()) {
      notify(p.id, "pending");
    } else {
      var parent = charge.get(0);
      boolean open =
        parent.get("refund_of") == null && parent.get("state").equals("posted");
      for (var refund : db.queryForList(
        """
        select id,cents from transfers where refund_of=? and state='pending'
        order by created_at,id
        """,
        root
      )) {
        String id = (String) refund.get("id");
        long amount = (Long) refund.get("cents");
        if (open && amount == (Long) parent.get("cents")) {
          post(id, -amount);
          transition(root, "reversed");
          open = false;
        } else transition(id, "failed");
      }
    }
    return new Result(
      p.id,
      db.queryForObject(
        "select state from transfers where id=?",
        String.class,
        p.id
      ),
      false
    );
  }

  private void post(String id, long amount) {
    db.update(
      "insert into entries values (?,'customer',?),(?,'merchant',?)",
      id,
      -amount,
      id,
      amount
    );
    transition(id, "posted");
  }

  private void transition(String id, String state) {
    db.update("update transfers set state=? where id=?", state, id);
    notify(id, state);
  }

  private void notify(String id, String state) {
    db.update("insert into outbox(transfer_id,state) values(?,?)", id, state);
  }

  @Scheduled(fixedDelay = 30000)
  void reconcile() {
    lastErrors = db.queryForObject(
      "select count(*) from mismatches",
      Long.class
    );
  }

  @GetMapping("/api/overview")
  Map<String, Object> overview() {
    return Map.of(
      "transfers",
      db.queryForList(
        "select * from transfers order by created_at desc limit 40"
      ),
      "totals",
      db.queryForMap(
        """
        select count(*) as operations, count(*) filter(where state='pending') as pending,
        (select coalesce(sum(cents),0) from entries where account='merchant') as merchant,
        (select count(*) from receipts) as delivered,
        (select coalesce(sum(delta_cents),0) from merchant_activity) as projected,
        (select count(*) from outbox o left join receipts r using(seq) where r.seq is null) as backlog
        from transfers
        """
      ),
      "errors",
      lastErrors
    );
  }

  @GetMapping("/api/transfers/{id}")
  Map<String, Object> details(@PathVariable String id) {
    var rows = db.queryForList("select * from transfers where id=?", id);
    if (rows.isEmpty()) throw new ResponseStatusException(HttpStatus.NOT_FOUND);
    return Map.of(
      "transfer",
      rows.get(0),
      "entries",
      db.queryForList(
        "select account,cents from entries where transfer_id=? order by account",
        id
      ),
      "history",
      db.queryForList(
        "select seq,state,sent_at from outbox where transfer_id=? order by seq",
        id
      )
    );
  }
}
