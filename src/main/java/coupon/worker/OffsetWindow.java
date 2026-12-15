package coupon.worker;

import org.apache.kafka.clients.consumer.OffsetAndMetadata;

import org.apache.kafka.common.TopicPartition;

import java.util.ArrayList;
import java.util.BitSet;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

// Only the consumer thread changes head, size and slots. A DB worker completes its own ticket.
final class OffsetWindow {
    final class Ticket {
        final long offset;
        private volatile boolean done;

        Ticket(long offset) {
            this.offset = offset;
        }

        void complete() {
            if (!done) {
                done = true;
                completions.incrementAndGet();
            }
        }
    }

    private final Ticket[] slots;
    private final int workLimit;
    private final ArrayList<Ticket> active;
    private final AtomicLong completions = new AtomicLong();
    private long acknowledged;
    private long snapshot;
    private boolean pending;
    private long changedAt;
    private int head;
    private int size;

    OffsetWindow(int capacity) {
        this(capacity, capacity);
    }

    OffsetWindow(int capacity, int workLimit) {
        if (workLimit < 1 || workLimit > capacity) throw new IllegalArgumentException("work limit");
        slots = new Ticket[capacity];
        this.workLimit = workLimit;
        this.active = workLimit < capacity ? new ArrayList<>(workLimit) : null;
    }

    int remaining() {
        return slots.length - size;
    }

    // Only the consumer removes completed tickets from the work budget. The commit
    // ring keeps the same ticket until Kafka confirms its prefix. Never recycle a
    // ticket object: a late callback can only change its original assignment/offset.
    int availableWork() {
        if (active == null) return remaining();
        active.removeIf(ticket -> ticket.done);
        return workLimit - active.size();
    }

    int tracked() {
        return size;
    }

    Ticket append(long offset) {
        if (remaining() == 0) throw new IllegalStateException("offset window full");
        if (active != null && active.size() == workLimit && availableWork() == 0) {
            throw new IllegalStateException("work limit reached");
        }
        var ticket = new Ticket(offset);
        slots[(head + size) % slots.length] = ticket;
        if (active != null) active.add(ticket);
        size++;
        return ticket;
    }

    OffsetAndMetadata committable() {
        int n = 0;
        while (n < size && slots[(head + n) % slots.length].done) n++;
        if (n == 0) return null;
        // The broker may skip offset numbers. Use the actual next record if it has arrived.
        long next = n < size ? slots[(head + n) % slots.length].offset
                : slots[(head + n - 1) % slots.length].offset + 1;
        return new OffsetAndMetadata(next);
    }

    // Called by the consumer thread only. Prefix progress never waits for a checkpoint.
    OffsetAndMetadata checkpoint(TopicPartition tp, long now) {
        snapshot = completions.get();
        var prefix = committable();
        if (prefix == null) {
            if (snapshot == acknowledged || size == 0) return null;
            if (!pending) {
                pending = true;
                changedAt = now;
            }
            if (snapshot - acknowledged < 100 && now - changedAt < TimeUnit.SECONDS.toNanos(1)) return null;
        }

        int first = 0;
        while (first < size && slots[(head + first) % slots.length].done) first++;
        if (first == size) return prefix;
        long start = slots[(head + first) % slots.length].offset;
        // Completion may have raced the prefix scan. A later poll can attach the new hint.
        if (start != (prefix == null ? slots[head].offset : prefix.offset())) return prefix;
        int last = size - 1;
        while (last > first && !slots[(head + last) % slots.length].done) last--;
        if (first == last) return prefix;
        var holes = new BitSet();
        holes.set(0);
        for (int i = first + 1; i <= last; i++) {
            var ticket = slots[(head + i) % slots.length];
            // Kafka offsets can have gaps. Never infer completion for a number not seen.
            if (ticket.offset - start != i - first) return prefix;
            if (!ticket.done) holes.set(i - first);
        }
        String metadata = IssueCheckpoint.encode(tp, start, last - first + 1, holes);
        return metadata.isEmpty() ? prefix : new OffsetAndMetadata(start, metadata);
    }

    void committed(long next) {
        acknowledged = snapshot;
        pending = false;
        while (size > 0 && slots[head].offset < next) {
            slots[head] = null;
            head = (head + 1) % slots.length;
            size--;
        }
    }
}
