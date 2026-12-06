package mk.ukim.finki.rnmp.dz1;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.kafka.source.KafkaSource;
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
    private static final Duration SOURCE_IDLENESS = Duration.ofSeconds(10);

    public static void main(String[] args) throws Exception {
        String bootstrap = arg(args, "--bootstrap", "localhost:9092");
        String offset = arg(args, "--offset", "latest");
        long oooSec = positive(args, "--ooo-sec", 120);
        long windowMin = positive(args, "--window-min", 15);
        int parallelism = (int) positive(args, "--parallelism", 4);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(parallelism);

        KafkaSource<TaxiTrip> source = KafkaSource.<TaxiTrip>builder()
                .setBootstrapServers(bootstrap)
                .setTopics(INPUT_TOPIC)
                .setGroupId("dz1-taxi-" + offset)
                .setStartingOffsets(KafkaUtils.startingOffsets(offset))
                .setValueOnlyDeserializer(new TaxiTripDeserializer())
                .build();

        // The producer delays trips by at most --max-delay-sec (120 s of data time), so the
        // watermark allows the same out-of-orderness and no trip arrives after its window closed.
        WatermarkStrategy<TaxiTrip> watermarks = WatermarkStrategy
                .<TaxiTrip>forBoundedOutOfOrderness(Duration.ofSeconds(oooSec))
                .withTimestampAssigner((trip, kafkaTs) -> trip.pickup_ts)
                .withIdleness(SOURCE_IDLENESS);

        DataStream<TaxiTrip> trips = env.fromSource(source, watermarks, "kafka-" + INPUT_TOPIC)
                .uid("taxi-trips-source");
        KeyedStream<TaxiTrip, Integer> byZone = trips.keyBy(t -> t.pickup_zone);

        OutputTag<TaxiTrip> lateForWindow = new OutputTag<>("late-for-window") {};
        SingleOutputStreamOperator<String> stats = byZone
                .window(TumblingEventTimeWindows.of(Duration.ofMinutes(windowMin)))
                .sideOutputLateData(lateForWindow)
                .aggregate(new ZoneStatsAnalytics.Accumulate(), new ZoneStatsAnalytics.ToJson())
                .name("zone-stats").uid("zone-stats");
        stats.sinkTo(KafkaUtils.jsonSink(bootstrap, STATS_TOPIC))
                .name("sink-" + STATS_TOPIC).uid("sink-" + STATS_TOPIC);

        OutputTag<TaxiTrip> lateForDetector = new OutputTag<>("late-for-detector") {};
        SingleOutputStreamOperator<String> alerts = byZone
                .process(new QuietZoneDetector(lateForDetector))
                .name("quiet-zone-detector").uid("quiet-zone-detector");
        alerts.sinkTo(KafkaUtils.jsonSink(bootstrap, ALERTS_TOPIC))
                .name("sink-" + ALERTS_TOPIC).uid("sink-" + ALERTS_TOPIC);
        alerts.print().name("print-alerts");

        stats.getSideOutput(lateForWindow)
                .union(alerts.getSideOutput(lateForDetector))
                .map(t -> "TOO LATE, dropped: " + t).name("format-late-trips")
                .print().name("print-late-trips");

        env.execute("RNMP DZ1 - NYC taxi (offset " + offset + ")");
    }

    private static String arg(String[] args, String name, String defaultValue) {
        for (int i = 0; i < args.length; i++) {
            if (!args[i].equals(name)) continue;
            if (i + 1 == args.length) throw new IllegalArgumentException(name + " needs a value");
            return args[i + 1];
        }
        return defaultValue;
    }

    private static long positive(String[] args, String name, long defaultValue) {
        long value = Long.parseLong(arg(args, name, String.valueOf(defaultValue)));
        if (value <= 0) throw new IllegalArgumentException(name + " must be positive, got: " + value);
        return value;
    }
}
