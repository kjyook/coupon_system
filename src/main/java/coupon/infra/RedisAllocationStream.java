package coupon.infra;

import coupon.model.Events;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import redis.clients.jedis.*;
import redis.clients.jedis.exceptions.JedisDataException;
import redis.clients.jedis.params.XAutoClaimParams;
import redis.clients.jedis.params.XReadGroupParams;
import redis.clients.jedis.resps.StreamEntry;

import java.util.*;
import java.util.function.Consumer;

@Component
@Profile("worker")
public class RedisAllocationStream {
    static final String STREAM = "coupon:allocations";
    private static final String GROUP = "issue-relay";
    private final JedisPool pool;
    private final String consumer = UUID.randomUUID().toString();
    private StreamEntryID cursor = new StreamEntryID("0-0");

    public RedisAllocationStream(JedisPool pool) {
        this.pool = pool;
    }

    public void forward(Consumer<Events.Allocation> deliver) {
        try (Jedis redis = pool.getResource()) {
            if (redis.xlen(STREAM) == 0) return;
            try {
                redis.xgroupCreate(STREAM, GROUP, new StreamEntryID("0-0"), true);
            } catch (JedisDataException e) {
                if (!e.getMessage().startsWith("BUSYGROUP")) throw e;
            }
            var claimed =
                    redis.xautoclaim(
                            STREAM,
                            GROUP,
                            consumer,
                            5000,
                            cursor,
                            new XAutoClaimParams().count(64));
            cursor = claimed.getKey();
            for (var record : claimed.getValue()) send(redis, record, deliver);
            var batches =
                    redis.xreadGroup(
                            GROUP,
                            consumer,
                            new XReadGroupParams().count(64).block(400),
                            Map.of(STREAM, StreamEntryID.XREADGROUP_UNDELIVERED_ENTRY));
            if (batches != null) {
                for (var batch : batches) {
                    for (var record : batch.getValue()) send(redis, record, deliver);
                }
            }
        }
    }

    private void send(Jedis redis, StreamEntry record, Consumer<Events.Allocation> deliver) {
        var data = record.getFields();
        var allocation =
                new Events.Allocation(
                        Long.parseLong(data.get("couponId")),
                        Long.parseLong(data.get("userId")),
                        data.get("allocationId"),
                        Long.parseLong(data.get("allocatedAt")));
        deliver.accept(allocation);
        redis.eval(
                """
                redis.call('XACK', KEYS[1], ARGV[1], ARGV[2])
                return redis.call('XDEL', KEYS[1], ARGV[2])
                """,
                List.of(STREAM),
                List.of(GROUP, record.getID().toString()));
    }
}
