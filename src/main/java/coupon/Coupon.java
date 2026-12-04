package coupon;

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
    public int validDays;
    public LocalDateTime startDate;
    public LocalDateTime endDate;
    @com.fasterxml.jackson.annotation.JsonIgnore public boolean stockPrepared;
    @com.fasterxml.jackson.annotation.JsonIgnore public boolean stockPublished;

    public long discount(long amount) {
        long discounted =
                "PERCENTAGE".equals(couponType)
                        ? (amount / 100) * discountValue + (amount % 100) * discountValue / 100
                        : discountValue;
        if (maxDiscountAmount != null) discounted = Math.min(discounted, maxDiscountAmount);
        return Math.min(amount, discounted);
    }
}
