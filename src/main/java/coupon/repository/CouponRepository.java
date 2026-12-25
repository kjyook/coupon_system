package coupon.repository;

import coupon.model.Coupon;
import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;

public interface CouponRepository extends JpaRepository<Coupon, Long> {
    @Query("""
            select c from Coupon c where c.status='ACTIVE' and c.startDate<=:now
            and c.endDate>:now and c.issuedQuantity+c.heldQuantity+c.forfeitedQuantity<c.totalQuantity order by c.id
            """)
    List<Coupon> findAvailableAt(@Param("now") LocalDateTime now);

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select c from Coupon c where c.id=:id")
    Optional<Coupon> lockById(@Param("id") long id);
}
