package coupon;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.concurrent.*;

@Component
class Messaging {
    final ObjectMapper json;
    private final KafkaTemplate<String, String> producer;

    Messaging(ObjectMapper json, KafkaTemplate<String, String> producer) {
        this.json = json;
        this.producer = producer;
    }

    void send(String topic, String key, Object value) {
        try {
            producer.send(topic, key, json.writeValueAsString(value)).get(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("메시지 전송 확인 중 중단", e);
        } catch (ExecutionException | TimeoutException | JsonProcessingException e) {
            throw new IllegalStateException("Kafka 기록 확인 실패", e);
        }
    }

    <T> T read(String value, Class<T> type) {
        try {
            return json.readValue(value, type);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("메시지 형식 오류", e);
        }
    }
}
