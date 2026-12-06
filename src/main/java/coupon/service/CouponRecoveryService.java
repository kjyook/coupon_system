package coupon.service;

import coupon.model.Events;
import coupon.repository.ProcessedRecordRepository;
import coupon.repository.RecoveryJobRepository;
import coupon.repository.RecoveryJobRepository.DueJob;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Objects;

@Service
@Profile("worker")
public class CouponRecoveryService {
    private final RecoveryJobRepository jobs;
    private final ProcessedRecordRepository records;
    private final CouponFulfillmentService fulfillment;

    public CouponRecoveryService(
            RecoveryJobRepository jobs, ProcessedRecordRepository records, CouponFulfillmentService fulfillment) {
        this.jobs = jobs;
        this.records = records;
        this.fulfillment = fulfillment;
    }

    static String reason(Throwable failure) {
        String reason = failure.getClass().getSimpleName() + " " + Objects.toString(failure.getMessage(), "");
        return reason.substring(0, Math.min(reason.length(), 650));
    }

    @Transactional
    public void register(Events.Message dlt, Events.Failure failure) {
        jobs.register(failure);
        records.markStored(failure.original());
        records.markStored(dlt);
    }

    @Transactional
    public void replay(DueJob due) {
        var pending = jobs.lockDue(due);
        if (pending.isEmpty()) return;
        var record = pending.get();
        if (Events.USE.equals(record.topic())) fulfillment.registerUse(record);
        fulfillment.finish(record);
        jobs.markDone(due.id());
    }

    void delay(DueJob due, RuntimeException failure) {
        int attempt = due.attempts() + 1;
        int minutes = attempt == 1 ? 5 : 15;
        jobs.reschedule(due, attempt, attempt >= 3 ? "MANUAL" : "WAITING", reason(failure), minutes);
    }
}
