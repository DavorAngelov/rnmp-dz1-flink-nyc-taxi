package mk.ukim.finki.rnmp.dz1;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.formats.json.JsonDeserializationSchema;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.util.OutputTag;

import java.time.Duration;

/**
 * Reads taxi trips from Kafka, keys them by pickup zone and runs the analytics module
 * ({@link ZoneStatsAnalytics}) and the event-driven module ({@link QuietZoneDetector}).
 *
 * Arguments: --offset earliest|latest, --ooo-sec, --window-min, --parallelism, --bootstrap
 */
public class StreamingJob {

    public static final String INPUT_TOPIC = "taxi-trips";
    public static final String STATS_TOPIC = "taxi-zone-stats";
    public static final String ALERTS_TOPIC = "taxi-zone-alerts";

    public static void main(String[] args) throws Exception {
        String bootstrap = KafkaUtils.bootstrap(args);
        String offset = KafkaUtils.arg(args, "--offset", "latest");
        long oooSec = Long.parseLong(KafkaUtils.arg(args, "--ooo-sec", "120"));
        long windowMin = Long.parseLong(KafkaUtils.arg(args, "--window-min", "15"));
        int parallelism = Integer.parseInt(KafkaUtils.arg(args, "--parallelism", "4"));

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(parallelism);

        KafkaSource<TaxiTrip> source = KafkaSource.<TaxiTrip>builder()
                .setBootstrapServers(bootstrap)
                .setTopics(INPUT_TOPIC)
                .setGroupId("dz1-taxi-" + offset)
                .setStartingOffsets(KafkaUtils.startingOffsets(args))
                .setValueOnlyDeserializer(new JsonDeserializationSchema<>(TaxiTrip.class))
                .build();

        // The producer delays trips by at most --max-delay-sec (120 s of data time), so the
        // watermark allows the same out-of-orderness and no trip arrives after its window closed.
        WatermarkStrategy<TaxiTrip> watermarks = WatermarkStrategy
                .<TaxiTrip>forBoundedOutOfOrderness(Duration.ofSeconds(oooSec))
                .withTimestampAssigner((trip, kafkaTs) -> trip.pickup_ts)
                .withIdleness(Duration.ofSeconds(10));

        DataStream<TaxiTrip> trips = env.fromSource(source, watermarks, "kafka-" + INPUT_TOPIC);
        KeyedStream<TaxiTrip, Integer> byZone = trips.keyBy(t -> t.pickup_zone);

        OutputTag<TaxiTrip> tooLate = new OutputTag<>("too-late") {};
        SingleOutputStreamOperator<String> stats = byZone
                .window(TumblingEventTimeWindows.of(Duration.ofMinutes(windowMin)))
                .sideOutputLateData(tooLate)
                .aggregate(new ZoneStatsAnalytics.Accumulate(), new ZoneStatsAnalytics.ToJson())
                .name("zone-stats");
        stats.sinkTo(KafkaUtils.stringSink(bootstrap, STATS_TOPIC)).name("sink-" + STATS_TOPIC);
        stats.getSideOutput(tooLate).map(t -> "TOO LATE for its window: " + t).print();

        DataStream<String> alerts = byZone.process(new QuietZoneDetector()).name("quiet-zone-detector");
        alerts.sinkTo(KafkaUtils.stringSink(bootstrap, ALERTS_TOPIC)).name("sink-" + ALERTS_TOPIC);
        alerts.print();

        env.execute("RNMP DZ1 - NYC taxi (offset " + offset + ")");
    }
}
