package mk.ukim.finki.rnmp.dz1;

import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.nio.charset.StandardCharsets;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Kafka starting offsets and the JSON sink. */
public final class KafkaUtils {

    private KafkaUtils() {}

    public static OffsetsInitializer startingOffsets(String offset) {
        switch (offset) {
            case "earliest": return OffsetsInitializer.earliest();
            case "latest":   return OffsetsInitializer.latest();
            default: throw new IllegalArgumentException("--offset must be 'earliest' or 'latest', got: " + offset);
        }
    }

    public static KafkaSink<String> jsonSink(String bootstrap, String topic) {
        return KafkaSink.<String>builder()
                .setBootstrapServers(bootstrap)
                .setRecordSerializer(new JsonRecordSerializer(topic))
                .build();
    }

    /**
     * Uses the JSON "zone" field as the record key and leaves the record timestamp empty.
     * The default serializer would store the event time (September 2026) as the timestamp,
     * and Kafka's 7-day retention would then delete the results soon after they are written.
     */
    static class JsonRecordSerializer implements KafkaRecordSerializationSchema<String> {
        private static final Pattern ZONE = Pattern.compile("\"zone\":(\\d+)");
        private final String topic;

        JsonRecordSerializer(String topic) {
            this.topic = topic;
        }

        @Override
        public ProducerRecord<byte[], byte[]> serialize(String json, KafkaSinkContext ctx, Long timestamp) {
            Matcher m = ZONE.matcher(json);
            byte[] key = m.find() ? m.group(1).getBytes(StandardCharsets.UTF_8) : null;
            return new ProducerRecord<>(topic, null, null, key, json.getBytes(StandardCharsets.UTF_8));
        }
    }
}
