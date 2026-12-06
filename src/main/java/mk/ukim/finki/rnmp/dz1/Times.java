package mk.ukim.finki.rnmp.dz1;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;

public final class Times {
    public static final long MS_PER_MINUTE = 60_000;

    // The producer encodes NYC local time as UTC, so formatting in UTC shows the original time.
    private static final DateTimeFormatter ISO =
            DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss").withZone(ZoneOffset.UTC);

    private Times() {}

    public static String iso(long epochMillis) {
        return ISO.format(Instant.ofEpochMilli(epochMillis));
    }

    public static double minutes(double millis) {
        return millis / MS_PER_MINUTE;
    }
}
