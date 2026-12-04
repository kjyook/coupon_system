package coupon;

import org.springframework.data.jpa.repository.JpaRepository;

import java.time.LocalDateTime;
import java.util.List;

public interface CouponRepository extends JpaRepository<Coupon, Long> {
    List<Coupon>
            findByStatusAndStockPublishedTrueAndStartDateLessThanEqualAndEndDateGreaterThanOrderById(
                    String status, LocalDateTime start, LocalDateTime end);

    List<Coupon> findByStockPreparedFalseOrderById();
}
