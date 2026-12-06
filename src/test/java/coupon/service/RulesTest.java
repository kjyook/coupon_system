package coupon.service;

import static org.junit.jupiter.api.Assertions.*;

import coupon.model.Coupon;
import org.junit.jupiter.api.Test;

import java.util.List;

class RulesTest {
    @Test
    void cleanupStopsAtFirstUnconfirmedOffset() {
        assertEquals(35, KafkaLogCleanupService.contiguousEnd(34, List.of(34L, 36L)));
        assertEquals(37, KafkaLogCleanupService.contiguousEnd(34, List.of(34L, 35L, 36L)));
        assertEquals(34, KafkaLogCleanupService.contiguousEnd(34, List.of()));
    }

    @Test
    void discountRoundsDownAndHonorsBothCaps() {
        Coupon c = new Coupon();
        c.couponType = "PERCENTAGE";
        c.discountValue = 15;
        assertEquals(2999, c.discount(19999));
        c.maxDiscountAmount = 2000;
        assertEquals(2000, c.discount(19999));
        c.couponType = "FIXED_AMOUNT";
        c.discountValue = 5000;
        assertEquals(1500, c.discount(1500));
    }

    @Test
    void aLargePercentageAmountDoesNotOverflow() {
        Coupon c = new Coupon();
        c.couponType = "PERCENTAGE";
        c.discountValue = 100;
        assertEquals(Long.MAX_VALUE, c.discount(Long.MAX_VALUE));
    }
}
