package coupon.worker;

import org.apache.kafka.clients.consumer.OffsetAndMetadata;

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
    private int head;
    private int size;

    OffsetWindow(int capacity) {
        if (capacity < 1) throw new IllegalArgumentException("capacity");
        slots = new Ticket[capacity];
    }

    int remaining() {
        return slots.length - size;
    }

    Ticket append(long offset) {
        if (remaining() == 0) throw new IllegalStateException("offset window full");
        var ticket = new Ticket(offset);
        slots[(head + size) % slots.length] = ticket;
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
