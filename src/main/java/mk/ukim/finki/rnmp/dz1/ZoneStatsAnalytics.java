package mk.ukim.finki.rnmp.dz1;

import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.util.Locale;

/**
 * Analytics module: trip statistics per pickup zone and event-time window.
 * {@link Accumulate} keeps running totals per window, {@link ToJson} adds the zone and window bounds.
 */
public final class ZoneStatsAnalytics {

    private ZoneStatsAnalytics() {}

    public static class Stats {
        public long trips;
        public long passengers;
        public long cardTrips;
        public double revenue;
        public double fares;
        public double distance;
        public double cardTips;
        public double cardFares;
        public double maxFare;
        public long durationMs;

        public Stats() {}
    }

    public static class Accumulate implements AggregateFunction<TaxiTrip, Stats, Stats> {
        @Override
        public Stats createAccumulator() {
            return new Stats();
        }

        @Override
        public Stats add(TaxiTrip t, Stats s) {
            s.trips++;
            s.passengers += t.passenger_count;
            s.revenue += t.total_amount;
            s.fares += t.fare_amount;
            s.distance += t.trip_distance;
            s.maxFare = Math.max(s.maxFare, t.fare_amount);
            s.durationMs += Math.max(0, t.dropoff_ts - t.pickup_ts);
            // Tips are only recorded for card payments, so the tip rate uses card trips only.
            if (t.payment_type == TaxiTrip.PAYMENT_CARD) {
                s.cardTrips++;
                s.cardTips += t.tip_amount;
                s.cardFares += t.fare_amount;
            }
            return s;
        }

        @Override
        public Stats getResult(Stats s) {
            return s;
        }

        @Override
        public Stats merge(Stats a, Stats b) {
            a.trips += b.trips;
            a.passengers += b.passengers;
            a.cardTrips += b.cardTrips;
            a.revenue += b.revenue;
            a.fares += b.fares;
            a.distance += b.distance;
            a.cardTips += b.cardTips;
            a.cardFares += b.cardFares;
            a.maxFare = Math.max(a.maxFare, b.maxFare);
            a.durationMs += b.durationMs;
            return a;
        }
    }

    public static class ToJson extends ProcessWindowFunction<Stats, String, Integer, TimeWindow> {
        @Override
        public void process(Integer zone, Context ctx, Iterable<Stats> results, Collector<String> out) {
            Stats s = results.iterator().next();
            double n = s.trips;
            out.collect(String.format(Locale.ROOT,
                    "{\"zone\":%d,\"window_start\":\"%s\",\"window_end\":\"%s\",\"trips\":%d,\"passengers\":%d,"
                            + "\"revenue\":%.2f,\"avg_fare\":%.2f,\"max_fare\":%.2f,\"avg_distance_mi\":%.2f,"
                            + "\"avg_duration_min\":%.1f,\"card_tip_pct\":%.1f}",
                    zone, Times.iso(ctx.window().getStart()), Times.iso(ctx.window().getEnd()),
                    s.trips, s.passengers, s.revenue, s.fares / n, s.maxFare, s.distance / n,
                    Times.minutes(s.durationMs / n),
                    s.cardFares > 0 ? 100.0 * s.cardTips / s.cardFares : 0.0));
        }
    }
}
