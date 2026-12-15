package coupon.worker;

import coupon.repository.ProcessedRecordRepository;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.BitSet;
import java.util.zip.CRC32;

// The Kafka position stays at the first unresolved request. Metadata is only a replay hint.
final class IssueCheckpoint {
    private static final short VERSION = 0x4901;
    private static final int HEADER = 16;
    private static final int MAX_BYTES = 4096;
    private static final int MAX_HOLES = (MAX_BYTES / 4 * 3 - HEADER) / 2;
    private final long start;
    private final BitSet completed;

    private IssueCheckpoint(long start, BitSet completed) {
        this.start = start;
        this.completed = completed;
    }

    boolean contains(long offset) {
        long index = offset - start;
        return offset >= start && index < completed.length() && completed.get((int) index);
    }

    int size() {
        return completed.cardinality();
    }

    // Bind the hint to the exact topic, partition and restart position, including on manual offset resets.
    private static int checksum(TopicPartition tp, long start, byte[] bytes) {
        var crc = new CRC32();
        crc.update(tp.topic().getBytes(StandardCharsets.UTF_8));
        crc.update(ByteBuffer.allocate(12).putInt(tp.partition()).putLong(start).array());
        crc.update(bytes, 0, bytes.length - 4);
        return (int) crc.getValue();
    }

    static String encode(TopicPartition tp, long start, int length, BitSet holes) {
        int count = holes.cardinality();
        if (start < 0 || length < 2 || length > 65536 || start > Long.MAX_VALUE - length
                || !holes.get(0) || holes.length() >= length || count > MAX_HOLES) return "";
        var data = ByteBuffer.allocate(HEADER + count * 2);
        data.putShort(VERSION).putLong(start + length - 1).putShort((short) count);
        for (int i = holes.nextSetBit(0); i >= 0; i = holes.nextSetBit(i + 1)) data.putShort((short) i);
        data.putInt(checksum(tp, start, data.array()));
        return Base64.getEncoder().encodeToString(data.array());
    }

    static IssueCheckpoint decode(TopicPartition tp, OffsetAndMetadata position, int limit) {
        if (position == null || position.metadata().isEmpty() || position.metadata().length() > MAX_BYTES) return null;
        byte[] bytes;
        try {
            bytes = Base64.getDecoder().decode(position.metadata());
        } catch (IllegalArgumentException invalid) {
            return null;
        }
        var data = ByteBuffer.wrap(bytes);
        if (bytes.length < HEADER || data.getShort() != VERSION) return null;
        long start = position.offset();
        long end = data.getLong();
        int count = Short.toUnsignedInt(data.getShort());
        if (end <= start || end == Long.MAX_VALUE || end - start >= Math.min(limit, 65536)
                || count == 0 || bytes.length != HEADER + 2 * count
                || data.getInt(bytes.length - 4) != checksum(tp, start, bytes)) return null;
        int length = (int) (end - start + 1);
        var completed = new BitSet(length);
        completed.set(0, length);
        int previous = -1;
        for (int i = 0; i < count; i++) {
            int index = Short.toUnsignedInt(data.getShort());
            if ((i == 0 && index != 0) || index <= previous || index >= length - 1) return null;
            completed.clear(index);
            previous = index;
        }
        return new IssueCheckpoint(start, completed);
    }

    // Cross-check once at assignment, using indexed pages rather than per-request queries.
    boolean verified(TopicPartition tp, ProcessedRecordRepository records) {
        long end = start + completed.length();
        long from = start;
        var missing = (BitSet) completed.clone();
        while (!missing.isEmpty()) {
            var page = records.storedOffsets(tp.topic(), tp.partition(), from, end);
            if (page.isEmpty()) return false;
            for (long offset : page) {
                if (offset < from || offset >= end) return false;
                missing.clear((int) (offset - start));
                from = offset + 1;
            }
            if (missing.nextSetBit(0) >= 0 && start + missing.nextSetBit(0) < from) return false;
        }
        return true;
    }
}
