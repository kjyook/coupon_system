package coupon;

import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import redis.clients.jedis.*;
import redis.clients.jedis.exceptions.JedisDataException;
import redis.clients.jedis.params.XAutoClaimParams;
import redis.clients.jedis.params.XReadGroupParams;
import redis.clients.jedis.resps.StreamEntry;

import java.util.*;

@Component
@Profile("worker")
class StreamRelay {
    private final JedisPool pool;
    private final Messaging kafka;
    private final String consumer = UUID.randomUUID().toString();
    private StreamEntryID cursor = new StreamEntryID("0-0");

    StreamRelay(JedisPool pool, Messaging kafka) {
        this.pool = pool;
        this.kafka = kafka;
    }

    @Scheduled(fixedDelay = 50)
    void forward() {
        try (Jedis redis = pool.getResource()) {
            try {
                redis.xgroupCreate(Events.STREAM, Events.RELAY, new StreamEntryID("0-0"), true);
            } catch (JedisDataException e) {
                if (!e.getMessage().startsWith("BUSYGROUP")) throw e;
            }
            var claimed =
                    redis.xautoclaim(
                            Events.STREAM,
                            Events.RELAY,
                            consumer,
                            5000,
                            cursor,
                            new XAutoClaimParams().count(64));
            cursor = claimed.getKey();
            for (var record : claimed.getValue()) send(redis, record);
            var batches =
                    redis.xreadGroup(
                            Events.RELAY,
                            consumer,
                            new XReadGroupParams().count(64).block(400),
                            Map.of(Events.STREAM, StreamEntryID.XREADGROUP_UNDELIVERED_ENTRY));
            if (batches != null) {
                for (var batch : batches) for (var record : batch.getValue()) send(redis, record);
            }
        }
    }

    private void send(Jedis redis, StreamEntry record) {
        var data = record.getFields();
        var allocation =
                new Events.Allocation(
                        Long.parseLong(data.get("couponId")),
                        Long.parseLong(data.get("userId")),
                        data.get("allocationId"),
                        Long.parseLong(data.get("allocatedAt")));
        kafka.send(Events.ISSUE, allocation.allocationId(), allocation);
        redis.eval(
                """
                redis.call('XACK', KEYS[1], ARGV[1], ARGV[2])
                return redis.call('XDEL', KEYS[1], ARGV[2])
                """,
                List.of(Events.STREAM),
                List.of(Events.RELAY, record.getID().toString()));
    }
}
