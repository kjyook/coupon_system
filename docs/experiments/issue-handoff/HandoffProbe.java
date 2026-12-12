package coupon.worker;

import com.fasterxml.jackson.databind.ObjectMapper;
import coupon.CouponApplication;
import coupon.model.Events;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static java.util.concurrent.TimeUnit.MILLISECONDS;

public final class HandoffProbe {
    private static final long TIMEOUT = TimeUnit.SECONDS.toNanos(15);
    private static final Duration RPC = Duration.ofSeconds(5);
    private static final String HEADER = "trial,phase,release,budget_ms,first_offset,db_visible_at_revoke,broker_at_revoke,b_start,b_minji_replays,b_junho_calls,db_wait_seen,callback_ms,handoff_ms,final_offset,issued_id";
    private static volatile Trial current;
    private final JdbcTemplate db;
    private final KafkaTemplate<String, String> producer;
    private final ConsumerFactory<String, String> factory;
    private final ObjectMapper json;
    private final RingIssueConsumer ring;
    private final Admin admin;
    private final String topic = "handoff-" + UUID.randomUUID();
    private final String group = topic + "-issuance";
    private final TopicPartition tp = new TopicPartition(topic, 0);

    @SuppressWarnings("unchecked")
    HandoffProbe(ConfigurableApplicationContext app, Admin admin) {
        db = app.getBean(JdbcTemplate.class);
        producer = app.getBean(KafkaTemplate.class);
        factory = app.getBean(ConsumerFactory.class);
        json = app.getBean(ObjectMapper.class);
        ring = app.getBean(RingIssueConsumer.class);
        this.admin = admin;
    }

    private static final class Trial {
        final JdbcTemplate db;
        final long campaign;
        final boolean pre, overlap;
        final int budget;
        final CountDownLatch gate = new CountDownLatch(1), release = new CountDownLatch(1), exited = new CountDownLatch(1);
        final AtomicInteger minji = new AtomicInteger(), junho = new AtomicInteger();
        volatile long revoked, assigned, callbackEnd, bStart = -1, issuedId;
        volatile Thread first;
        boolean sawWait;
        Trial(JdbcTemplate db, long campaign, boolean pre, boolean overlap, int budget) {
            this.db = db;
            this.campaign = campaign;
            this.pre = pre;
            this.overlap = overlap;
            this.budget = budget;
        }

        void hold() {
            gate.countDown();
            await(release);
            if (!overlap) sleep(25);
            exited.countDown();
        }
    }

    // Called immediately before the real SELECT FOR UPDATE, including redelivery.
    public static void enter(Events.Issue req) {
        var t = current;
        if (t == null || req.couponId() != t.campaign) return;
        if (req.userId() == 2) t.junho.incrementAndGet();
        else if (t.minji.incrementAndGet() == 1) t.first = Thread.currentThread();
    }

    // Hook the first Minji transaction only. Both hooks run on its DB worker thread.
    public static void observeCommit(Events.Issue req) {
        var t = current;
        if (t == null || req.couponId() != t.campaign || req.userId() != 1 ||
                Thread.currentThread() != t.first || t.gate.getCount() == 0) return;
        t.issuedId = t.db.queryForObject("SELECT id FROM issued_coupon WHERE coupon_id=? AND user_id=1", Long.class, t.campaign);
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            public void beforeCommit(boolean readOnly) { if (t.pre) t.hold(); }
            public void afterCommit() { if (!t.pre) t.hold(); }
        });
    }

    private final class Handoff implements ConsumerRebalanceListener {
        final Consumer<String,String> client;
        final RingIssueConsumer.Session session;
        final Trial t;
        final boolean old;
        Handoff(Consumer<String,String> client, Trial t, boolean old) {
            this.client = client;
            this.session = ring.new Session(client);
            this.t = t;
            this.old = old;
        }
        public void onPartitionsAssigned(Collection<TopicPartition> parts) {
            session.onPartitionsAssigned(parts);
            if (!old && parts.contains(tp)) {
                t.assigned = System.nanoTime();
                t.bStart = client.position(tp, RPC);
            }
        }
        public void onPartitionsLost(Collection<TopicPartition> parts) { session.onPartitionsLost(parts); }
        public void onPartitionsRevoked(Collection<TopicPartition> parts) {
            if (old && parts.contains(tp) && t.gate.getCount() == 0 && t.revoked == 0) {
                t.revoked = System.nanoTime();
                if (!t.overlap) t.release.countDown();
                try {
                    if (t.budget > 0) flushRunningPrefix();
                } finally {
                    session.onPartitionsRevoked(parts);
                    t.callbackEnd = System.nanoTime();
                }
            } else session.onPartitionsRevoked(parts);
        }
        // Only Minji was delivered to A. Junho is already in the log when this callback begins.
        void flushRunningPrefix() {
            long end = t.revoked + MILLISECONDS.toNanos(t.budget);
            var window = session.window(tp);
            while (System.nanoTime() < end) {
                var next = window.committable();
                if (next != null) {
                    long left = end - System.nanoTime();
                    if (left <= 0) return;
                    try {
                        client.commitSync(Map.of(tp, next), Duration.ofNanos(left));
                        window.committed(next.offset());
                    } catch (org.apache.kafka.common.errors.TimeoutException | CommitFailedException |
                             org.apache.kafka.common.errors.RebalanceInProgressException e) {
                        System.err.println("final offset commit " + e.getClass().getSimpleName());
                    }
                    return;
                }
                sleep(1);
            }
        }
    }

    private long send(long campaign, long user, String receipt) throws Exception {
        String data = json.writeValueAsString(new Events.Issue(campaign, user, receipt));
        return producer.send(topic, Long.toString(campaign), data).get(5, TimeUnit.SECONDS).getRecordMetadata().offset();
    }

    private long stored() throws Exception {
        var offsets = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS);
        return offsets.get(tp).offset();
    }

    private void run(int trial, boolean pre, boolean overlap, int budget, long start) throws Exception {
        db.update("""
                INSERT INTO coupon(name,coupon_type,discount_value,total_quantity,valid_days,start_date,end_date)
                VALUES (?,'FIXED_AMOUNT',100,1,1,UTC_TIMESTAMP()-INTERVAL 1 DAY,UTC_TIMESTAMP()+INTERVAL 1 DAY)
                """, topic + "-" + trial);
        long event = db.queryForObject("SELECT id FROM coupon WHERE name=?", Long.class, topic + "-" + trial);
        Trial t = new Trial(db, event, pre, overlap, budget);
        current = t;
        try (var a = factory.createConsumer(group, "lab-A-", "", null);
             var b = factory.createConsumer(group, "lab-B-", "", null)) {
            var old = new Handoff(a, t, true);
            var next = new Handoff(b, t, false);
            a.subscribe(List.of(topic), old);
            long end = System.nanoTime() + TIMEOUT;
            while (!a.assignment().contains(tp)) { deadline(end); old.session.poll(); }
            if (trial == 0) a.commitSync(Map.of(tp, new OffsetAndMetadata(start)), RPC);
            check(stored() == start, "previous group offset");
            check(send(event, 1, "minji") == start, "unexpected first offset");
            while (t.gate.getCount() > 0) { deadline(end); old.session.poll(); }
            check(send(event, 2, "junho") == start + 1, "unexpected second offset");
            long visible = db.queryForObject("SELECT COUNT(*) FROM issued_coupon WHERE coupon_id=?", Long.class, event);
            long atRevoke = stored();
            check(visible == (pre ? 0 : 1) && atRevoke == start, "barrier placement");
            b.subscribe(List.of(topic), next);
            // Real group leave and revoke callback on A. Only then does the standby first poll.
            a.unsubscribe();
            check(t.revoked != 0 && t.callbackEnd >= t.revoked, "A never revoked");
            end = System.nanoTime() + TIMEOUT;
            while (true) {
                deadline(end);
                next.session.poll();
                if (overlap && t.minji.get() >= 2 && t.release.getCount() > 0) {
                    if (pre) {
                        t.sawWait = db.queryForObject("""
                                SELECT COUNT(*) FROM performance_schema.data_lock_waits w
                                JOIN performance_schema.data_locks l ON l.ENGINE_LOCK_ID=w.REQUESTING_ENGINE_LOCK_ID
                                WHERE l.OBJECT_SCHEMA=DATABASE() AND l.OBJECT_NAME='coupon'
                                """, Integer.class) > 0;
                    }
                    if (!pre || t.sawWait) t.release.countDown();
                }
                if (t.junho.get() == 1 && stored() == start + 2) break;
            }
            await(t.exited);
            var receipts = db.queryForList("""
                    SELECT user_id,state,issued_coupon_id,source_offset FROM issue_request
                    WHERE coupon_id=? ORDER BY source_offset
                    """, event);
            check(receipts.size() == 2, "receipt count");
            var winner = receipts.get(0);
            var loser = receipts.get(1);
            check(number(winner, "user_id") == 1 && winner.get("state").equals("ISSUED")
                    && number(winner, "issued_coupon_id") == t.issuedId && number(winner, "source_offset") == start, "winner mismatch");
            check(number(loser, "user_id") == 2 && loser.get("state").equals("CLOSED")
                    && loser.get("issued_coupon_id") == null && number(loser, "source_offset") == start + 1, "loser mismatch");
            check(db.queryForObject("""
                    SELECT COUNT(*) FROM issued_coupon i JOIN coupon c ON c.id=i.coupon_id
                    WHERE c.id=? AND c.issued_quantity=1 AND i.user_id=1 AND i.id=?
                    """, Integer.class, event, t.issuedId) == 1, "stock or identity mismatch");
            check(db.queryForObject("SELECT COUNT(*) FROM issued_coupon WHERE coupon_id=?", Integer.class, event)==1, "overissue");
            check(t.bStart == start || t.bStart == start+1, "invalid resume position");
            check(t.minji.get()-1 == start+1-t.bStart && t.junho.get()==1, "wrong number of replays");
            check(!(budget==0 || overlap) || t.bStart==start, "skipped blocked record");
            System.out.printf(Locale.ROOT, "ROW %d,%s,%s,%d,%d,%d,%d,%d,%d,%d,%s,%.2f,%.2f,%d,%d%n",
                    trial, pre?"before":"after", overlap?"until-B":"25ms", budget, start, visible, atRevoke,
                    t.bStart, t.minji.get()-1, t.junho.get(), t.sawWait,
                    (t.callbackEnd-t.revoked)/1e6, (t.assigned-t.revoked)/1e6, stored(), t.issuedId);
        } finally { t.release.countDown(); current = null; }
    }

    private void suite() throws Exception {
        var newTopic = new NewTopic(topic, 1, (short)1).configs(Map.of("message.timestamp.type","LogAppendTime"));
        admin.createTopics(List.of(newTopic)).all().get(10, TimeUnit.SECONDS);
        System.out.println("CSV " + HEADER);
        // Warm up both connections and the decision code. Trial zero is excluded from measurements.
        run(0, true, true, 0, 0);
        int trial = 0;
        for (int round=0; round<5; round++) {
            for (boolean pre : List.of(true,false)) for (boolean overlap : List.of(false,true)) {
                for (int budget : round%2==0 ? List.of(0,100) : List.of(100,0)) {
                    trial++;
                    run(trial,pre,overlap,budget,2L*trial);
                }
            }
        }
    }

    private static long number(Map<String,Object> row,String key) { return ((Number)row.get(key)).longValue(); }
    private static void check(boolean ok,String message) { if (!ok) throw new IllegalStateException(message); }
    private static void deadline(long end) { check(System.nanoTime()<end, "trial timed out"); }
    private static void sleep(int ms) {
        try { Thread.sleep(ms); } catch (InterruptedException e) { Thread.currentThread().interrupt(); throw new IllegalStateException(e); }
    }
    private static void await(CountDownLatch latch) {
        try { check(latch.await(20,TimeUnit.SECONDS), "barrier timed out"); }
        catch (InterruptedException e) { Thread.currentThread().interrupt(); throw new IllegalStateException(e); }
    }
    public static void main(String[] args) throws Exception {
        try (var app = new SpringApplicationBuilder(CouponApplication.class).profiles("worker").run(
                "--spring.main.web-application-type=none","--spring.kafka.listener.auto-startup=false",
                "--logging.level.root=WARN");
             var admin = Admin.create(Map.of("bootstrap.servers", System.getenv("KAFKA_SERVERS")))) {
            new HandoffProbe(app,admin).suite();
        }
    }
}
