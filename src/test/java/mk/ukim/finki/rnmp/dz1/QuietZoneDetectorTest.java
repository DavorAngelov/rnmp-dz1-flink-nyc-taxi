package mk.ukim.finki.rnmp.dz1;

import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.streaming.util.ProcessFunctionTestHarnesses;
import org.apache.flink.util.OutputTag;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static mk.ukim.finki.rnmp.dz1.Times.MS_PER_MINUTE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class QuietZoneDetectorTest {

    private static final int ZONE = 161;
    private static final long START = 1_789_430_400_000L;   // 2026-09-15T00:00:00
    private static final int BUSY_TRIPS = 30;                // one per minute, so the threshold is MIN_QUIET
    private static final long LAST_PICKUP = START + (BUSY_TRIPS - 1) * MS_PER_MINUTE;
    private static final long DEADLINE = LAST_PICKUP + QuietZoneDetector.MIN_QUIET_MS;

    private final OutputTag<TaxiTrip> late = new OutputTag<>("late") {};
    private KeyedOneInputStreamOperatorTestHarness<Integer, TaxiTrip, String> harness;

    @BeforeEach
    void setUp() throws Exception {
        harness = ProcessFunctionTestHarnesses.forKeyedProcessFunction(
                new QuietZoneDetector(late), t -> t.pickup_zone, Types.INT);
    }

    @AfterEach
    void tearDown() throws Exception {
        harness.close();
    }

    @Test
    void quietZoneRaisesAlertAndRecovers() throws Exception {
        sendBusyMinutes();
        harness.processWatermark(DEADLINE - 1);
        assertTrue(alerts().isEmpty());

        harness.processWatermark(DEADLINE);
        assertEquals(1, alerts().size());
        assertTrue(alerts().get(0).contains("\"alert\":\"QUIET\""));

        sendTrip(DEADLINE + 5 * MS_PER_MINUTE);
        harness.processWatermark(DEADLINE + 5 * MS_PER_MINUTE);
        assertEquals(2, alerts().size());
        assertTrue(alerts().get(1).contains("\"alert\":\"RECOVERED\""));
    }

    @Test
    void outOfOrderTripsAreHandledInEventTimeOrder() throws Exception {
        sendBusyMinutes();
        // The trip that ends the silence arrives before an older delayed trip; both are buffered.
        sendTrip(DEADLINE - MS_PER_MINUTE);
        sendTrip(LAST_PICKUP + 30_000);
        harness.processWatermark(DEADLINE + MS_PER_MINUTE);
        assertTrue(alerts().isEmpty());
    }

    @Test
    void pickupExactlyAtDeadlineIsNotQuiet() throws Exception {
        sendBusyMinutes();
        sendTrip(DEADLINE);
        harness.processWatermark(DEADLINE);
        assertTrue(alerts().isEmpty());
    }

    @Test
    void tripsBehindTheWatermarkGoToSideOutput() throws Exception {
        harness.processWatermark(START);
        sendTrip(START - MS_PER_MINUTE);
        assertEquals(1, harness.getSideOutput(late).size());
        assertTrue(alerts().isEmpty());
    }

    @Test
    void deserializerSkipsBadMessages() throws Exception {
        TaxiTripDeserializer deserializer = new TaxiTripDeserializer();
        deserializer.open(null);
        assertEquals(ZONE, deserializer.deserialize(json("{\"pickup_zone\":161,\"pickup_ts\":5,\"new_field\":1}")).pickup_zone);
        assertEquals(null, deserializer.deserialize(json("not json")));
        assertEquals(null, deserializer.deserialize(json("{\"pickup_zone\":161}")));
        assertEquals(null, deserializer.deserialize(null));
    }

    private void sendBusyMinutes() throws Exception {
        for (int i = 0; i < BUSY_TRIPS; i++) sendTrip(START + i * MS_PER_MINUTE);
    }

    private void sendTrip(long pickupTs) throws Exception {
        TaxiTrip trip = new TaxiTrip();
        trip.pickup_zone = ZONE;
        trip.pickup_ts = pickupTs;
        harness.processElement(trip, pickupTs);
    }

    private List<String> alerts() {
        return harness.extractOutputValues();
    }

    private static byte[] json(String s) {
        return s.getBytes(java.nio.charset.StandardCharsets.UTF_8);
    }
}
