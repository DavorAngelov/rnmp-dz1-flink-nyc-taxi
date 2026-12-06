package mk.ukim.finki.rnmp.dz1;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.util.Locale;

import static mk.ukim.finki.rnmp.dz1.Times.MS_PER_MINUTE;

/**
 * Event-driven module: raises a QUIET alert when a busy zone has no pickup for much longer
 * than its usual gap between pickups, and RECOVERED at the next pickup.
 *
 * After each pickup a deadline timer is set at
 * {@code lastPickup + max(MIN_QUIET, QUIET_FACTOR * average gap)}. If the watermark passes the
 * deadline before the next pickup, the zone is quiet.
 *
 * Trips are buffered and handled in {@link #onTimer} once the watermark reaches them, so each
 * zone sees its trips in event-time order. When reading from the earliest offset, partitions are
 * consumed at different speeds and a zone's trips can arrive well ahead of the watermark; handling
 * them on arrival would move the deadline before the watermark could reach it.
 */
public class QuietZoneDetector extends KeyedProcessFunction<Integer, TaxiTrip, String> {

    static final double ALPHA = 0.1;
    static final long MIN_TRIPS = 20;
    static final long MAX_WATCHED_GAP_MS = 5 * MS_PER_MINUTE;
    static final long MIN_QUIET_MS = 15 * MS_PER_MINUTE;
    static final double QUIET_FACTOR = 8.0;

    public static class ZoneState {
        public long lastPickup;
        public double avgGapMs;     // exponential moving average of the gap between pickups
        public long trips;
        public long deadline;       // 0 = none
        public boolean alarm;
        public ZoneState() {}
    }

    private final OutputTag<TaxiTrip> lateTrips;
    private transient ValueState<ZoneState> state;
    private transient MapState<Long, Integer> buffer;   // pickup time -> number of trips

    public QuietZoneDetector(OutputTag<TaxiTrip> lateTrips) {
        this.lateTrips = lateTrips;
    }

    @Override
    public void open(OpenContext ctx) {
        state = getRuntimeContext().getState(new ValueStateDescriptor<>("zone-state", ZoneState.class));
        buffer = getRuntimeContext().getMapState(new MapStateDescriptor<>("buffer", Long.class, Integer.class));
    }

    @Override
    public void processElement(TaxiTrip trip, Context ctx, Collector<String> out) throws Exception {
        long ts = trip.pickup_ts;
        if (ts <= ctx.timerService().currentWatermark()) {
            ctx.output(lateTrips, trip);
            return;
        }
        Integer n = buffer.get(ts);
        buffer.put(ts, n == null ? 1 : n + 1);
        ctx.timerService().registerEventTimeTimer(ts);
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<String> out) throws Exception {
        Integer n = buffer.get(timestamp);
        if (n != null) {
            buffer.remove(timestamp);
            for (int i = 0; i < n; i++) handlePickup(timestamp, ctx, out);
        }

        ZoneState s = state.value();
        if (s != null && s.deadline == timestamp) {
            out.collect(String.format(Locale.ROOT,
                    "{\"alert\":\"QUIET\",\"zone\":%d,\"last_pickup\":\"%s\",\"alarm_time\":\"%s\","
                            + "\"usual_gap_min\":%.1f,\"threshold_min\":%.1f,\"trips_seen\":%d}",
                    ctx.getCurrentKey(), Times.iso(s.lastPickup), Times.iso(timestamp),
                    Times.minutes(s.avgGapMs), Times.minutes(timestamp - s.lastPickup), s.trips));
            s.alarm = true;
            s.deadline = 0;
            state.update(s);
        }
    }

    private void handlePickup(long ts, OnTimerContext ctx, Collector<String> out) throws Exception {
        ZoneState s = state.value();
        if (s == null) {
            s = new ZoneState();
            s.lastPickup = ts;
            s.trips = 1;
            state.update(s);
            return;
        }

        long gap = ts - s.lastPickup;
        if (s.alarm) {
            out.collect(String.format(Locale.ROOT,
                    "{\"alert\":\"RECOVERED\",\"zone\":%d,\"pickup_time\":\"%s\",\"quiet_min\":%.1f}",
                    ctx.getCurrentKey(), Times.iso(ts), Times.minutes(gap)));
            s.alarm = false;
        }
        s.trips++;
        s.avgGapMs = (s.trips == 2) ? gap : ALPHA * gap + (1 - ALPHA) * s.avgGapMs;
        s.lastPickup = ts;

        // The previous deadline timer is left in place rather than deleted: it may share its
        // timestamp with a buffered trip's timer. onTimer ignores it because s.deadline changed.
        s.deadline = 0;
        if (s.trips >= MIN_TRIPS && s.avgGapMs <= MAX_WATCHED_GAP_MS) {
            s.deadline = ts + Math.max(MIN_QUIET_MS, (long) (QUIET_FACTOR * s.avgGapMs));
            ctx.timerService().registerEventTimeTimer(s.deadline);
        }
        state.update(s);
    }
}
