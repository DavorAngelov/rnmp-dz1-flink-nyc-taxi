package mk.ukim.finki.rnmp.dz1;

/** One taxi trip as sent by the producer. Field names match the JSON keys. */
public class TaxiTrip {
    public static final int PAYMENT_CARD = 1;

    public int pickup_zone;
    public int dropoff_zone;
    public long pickup_ts;        // event time, epoch millis
    public long dropoff_ts;
    public String pickup_time;
    public int passenger_count;
    public double trip_distance;  // miles
    public double fare_amount;
    public double tip_amount;
    public double total_amount;
    public int payment_type;

    public TaxiTrip() {}

    @Override
    public String toString() {
        return String.format(java.util.Locale.ROOT, "zone %3d  %s  %.2f mi  $%.2f",
                pickup_zone, pickup_time, trip_distance, total_amount);
    }
}
