package coupon.worker;

import org.apache.kafka.clients.consumer.OffsetAndMetadata;

import java.util.ArrayList;

// Only the consumer thread changes head, size and slots. A DB worker completes its own ticket.
final class OffsetWindow {
    static final class Ticket {
        final long offset;
        private volatile boolean done;

        Ticket(long offset) {
            this.offset = offset;
        }

        void complete() {
            done = true;
        }
    }

    private final Ticket[] slots;
    private final int workLimit;
    private final ArrayList<Ticket> active;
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

    void committed(long next) {
        while (size > 0 && slots[head].offset < next) {
            slots[head] = null;
            head = (head + 1) % slots.length;
            size--;
        }
    }
}
