package coupon.infra;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import coupon.model.Events;

import org.apache.kafka.common.utils.Utils;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Component
public class KafkaMessages {
    public static final String ISSUE_GROUP = "coupon-issuance";
    public static final String USE_GROUP = "coupon-redemption";
    public static final String DLT_GROUP = "coupon-recovery";
    public static final int REQUEST_PARTITIONS = 2;

    private final ObjectMapper json;
    private final KafkaTemplate<String, String> producer;

    public KafkaMessages(ObjectMapper json, KafkaTemplate<String, String> producer) {
        this.json = json;
        this.producer = producer;
    }

    public void publishIssue(Events.Issue request) {
        send(Events.ISSUE_REQUEST, Long.toString(request.couponId()), request);
    }

    public void publishUse(Events.Use use) {
        send(Events.USE, use.key(), use);
    }

    public void publishFailure(Events.Message message, String reason) {
        send(message.topic() + ".dlt", message.key(), new Events.Failure(message, reason));
    }

    public boolean isOriginalUsePartition(Events.Message message, Events.Use use) {
        String key = use.key();
        int partition = Utils.toPositive(Utils.murmur2(key.getBytes(StandardCharsets.UTF_8))) % REQUEST_PARTITIONS;
        return key.equals(message.key()) && partition == message.partition();
    }

    private void send(String topic, String key, Object value) {
        try {
            producer.send(topic, key, write(value)).get(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("메시지 전송 확인 중 중단", e);
        } catch (ExecutionException | TimeoutException e) {
            throw new IllegalStateException("Kafka 기록 확인 실패", e);
        }
    }

    public String write(Object value) {
        try {
            return json.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("메시지 변환 실패", e);
        }
    }

    public <T> T read(String value, Class<T> type) {
        try {
            return json.readValue(value, type);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("메시지 형식 오류", e);
        }
    }
}
