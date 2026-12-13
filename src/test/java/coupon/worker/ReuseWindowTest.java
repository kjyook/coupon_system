package coupon.worker;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class ReuseWindowTest {
    @Test void workAndConfirmedOffsetsAdvanceIndependently() {
        var ring = new OffsetWindow(4096, 4);
        var first = ring.append(100);
        var second = ring.append(101);
        var third = ring.append(102);
        var fourth = ring.append(103);
        assertThrows(IllegalStateException.class, () -> ring.append(104));
        second.complete();
        fourth.complete();
        assertEquals(2, ring.availableWork());
        ring.append(104).complete();
        ring.append(105).complete();
        assertNull(ring.committable());
        assertEquals(6, ring.tracked());
        first.complete();
        assertEquals(102, ring.committable().offset());
        ring.committed(102);
        assertEquals(4, ring.tracked());
        assertEquals(3, ring.availableWork());
        third.complete();
        assertEquals(106, ring.committable().offset());
        ring.committed(106);
        assertEquals(0, ring.tracked());
        assertEquals(4, ring.availableWork());
    }

    @Test void timeoutAndDuplicateCallbacksCannotFreeWorkTwiceOrConfirmNewTickets() {
        var ring = new OffsetWindow(3, 2);
        var old = ring.append(10);
        old.complete();
        long sent = ring.committable().offset();
        // No confirmation from Kafka. A retry may include new work, but no slot
        // is removed from the tracking budget until a successful commit.
        assertEquals(11, sent);
        assertEquals(2, ring.availableWork());
        var slow = ring.append(15);
        var late = ring.append(21);
        late.complete();
        late.complete();
        assertEquals(1, ring.availableWork());
        assertThrows(IllegalStateException.class, () -> ring.append(22));
        assertEquals(15, ring.committable().offset());
        ring.committed(sent);
        var reused = ring.append(22);
        old.complete();
        assertEquals(0, ring.availableWork());
        assertNull(ring.committable());
        slow.complete();
        assertEquals(22, ring.committable().offset());
        var reassigned = new OffsetWindow(3, 2);
        reassigned.append(22);
        reused.complete();
        assertNull(reassigned.committable());
        assertEquals(1, reassigned.availableWork());
        assertEquals(23, ring.committable().offset());
    }
}
