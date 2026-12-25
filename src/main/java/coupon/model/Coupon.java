package coupon.model;

import jakarta.persistence.*;

import java.time.LocalDateTime;

@Entity
@Table(name = "coupon")
public class Coupon {
    @Id public Long id;
    public String name;
    public String description;
    public String couponType;
    public String status;
    public int discountValue;
    public Integer minOrderAmount;
    public Integer maxDiscountAmount;
    public int totalQuantity;
    public int issuedQuantity;
    public int heldQuantity;
    public int forfeitedQuantity;
    public int validDays;
    public LocalDateTime startDate;
    public LocalDateTime endDate;

    /** Seats that no new applicant can take. Once this reaches the total it never drops again. */
    public int taken() {
        return issuedQuantity + heldQuantity + forfeitedQuantity;
    }

    public long discount(long amount) {
        long discounted =
                "PERCENTAGE".equals(couponType)
                        ? (amount / 100) * discountValue + (amount % 100) * discountValue / 100
                        : discountValue;
        if (maxDiscountAmount != null) discounted = Math.min(discounted, maxDiscountAmount);
        return Math.min(amount, discounted);
    }
}
