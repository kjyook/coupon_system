package coupon.worker;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.*;

class OffsetWindowTest {
    @Test void blocked101AllowsLaterWorkUpToTheTrackingLimitWithoutSkippingTheHead() {
        var window = new OffsetWindow(4096, 32);
        var head = window.append(101);
        for (long offset = 102; offset <= 4196; offset++) {
            assertTrue(window.availableWork() > 0);
            window.append(offset).complete();
        }
        assertEquals(31, window.availableWork());
        assertEquals(0, window.remaining());
        assertNull(window.committable());
        assertThrows(IllegalStateException.class, () -> window.append(4197));
        head.complete();
        assertEquals(4197, window.committable().offset());
        assertEquals(0, window.remaining());
        window.committed(4197);
        assertEquals(4096, window.remaining());
        assertEquals(32, window.availableWork());
        window.append(4197);
        assertNull(window.committable());
    }

    @Test void rejectsInvalidWorkLimits() {
        assertThrows(IllegalArgumentException.class, () -> new OffsetWindow(3, 0));
        assertThrows(IllegalArgumentException.class, () -> new OffsetWindow(3, 4));
    }

    @Test void agreesWithTheSmallestUnfinishedOffsetInEveryFourRecordCompletionOrder() {
        checkPermutations(new ArrayList<>(List.of(100L, 101L, 102L, 103L)), 0);
    }

    private void checkPermutations(List<Long> order, int fixed) {
        if (fixed < order.size()) {
            for (int i = fixed; i < order.size(); i++) {
                Collections.swap(order, fixed, i);
                checkPermutations(order, fixed + 1);
                Collections.swap(order, fixed, i);
            }
            return;
        }
        var unfinished = new TreeSet<>(order);
        var window = new OffsetWindow(4);
        var tickets = new ArrayList<OffsetWindow.Ticket>();
        for (long offset : unfinished) tickets.add(window.append(offset));
        long committed = 100;
        for (long offset : order) {
            tickets.get((int) (offset - 100)).complete();
            unfinished.remove(offset);
            long expected = unfinished.isEmpty() ? 104 : unfinished.first();
            var next = window.committable();
            if (next != null) {
                committed = next.offset();
                window.committed(committed);
            }
            assertEquals(expected, committed, order.toString());
        }
    }

    @Test void laterCompletionsWaitForTheHeadAndAConfirmedCommit() {
        var window = new OffsetWindow(4);
        var first = window.append(100);
        window.append(101).complete();
        var third = window.append(102);
        window.append(103).complete();
        third.complete();
        assertNull(window.committable());
        assertThrows(IllegalStateException.class, () -> window.append(104));
        first.complete();
        assertEquals(104, window.committable().offset());
        assertEquals(0, window.remaining()); // A failed commit frees nothing.
        window.committed(104);
        assertEquals(4, window.remaining());
        assertNull(window.committable());
    }

    @Test void wrapsWithoutTreatingAnOffsetGapAsUnfinishedWork() {
        var window = new OffsetWindow(3);
        window.append(9_000_000_000L).complete();
        var slow = window.append(9_000_000_004L);
        window.append(9_000_000_006L).complete();
        long prefix = window.committable().offset();
        assertEquals(9_000_000_004L, prefix);
        slow.complete(); // Arrived while Kafka was confirming the earlier prefix.
        window.committed(prefix);
        var reused = window.append(9_000_000_010L);
        assertEquals(9_000_000_010L, window.committable().offset());
        window.committed(9_000_000_010L);
        assertEquals(2, window.remaining());
        assertNull(window.committable());
        reused.complete();
        assertEquals(9_000_000_011L, window.committable().offset());
    }
}
