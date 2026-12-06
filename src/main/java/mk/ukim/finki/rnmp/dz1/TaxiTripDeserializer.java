package mk.ukim.finki.rnmp.dz1;

import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.formats.json.JsonDeserializationSchema;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.flink.util.Collector;
import org.apache.flink.util.jackson.JacksonMapperFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;

/**
 * Parses trips from JSON and skips messages that are malformed or lack a valid zone or time,
 * instead of failing the job. Unknown fields are ignored so the producer can add fields.
 */
public class TaxiTripDeserializer implements DeserializationSchema<TaxiTrip> {

    private static final Logger LOG = LoggerFactory.getLogger(TaxiTripDeserializer.class);

    private final JsonDeserializationSchema<TaxiTrip> json = new JsonDeserializationSchema<>(TaxiTrip.class,
            () -> JacksonMapperFactory.createObjectMapper()
                    .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES));

    @Override
    public void open(InitializationContext context) throws Exception {
        json.open(context);
    }

    @Override
    public TaxiTrip deserialize(byte[] message) {
        if (message == null) return null;
        try {
            TaxiTrip trip = json.deserialize(message);
            if (trip.pickup_zone > 0 && trip.pickup_ts > 0) return trip;
            LOG.warn("Skipping trip without a valid zone or pickup time: {}", trip);
        } catch (IOException e) {
            LOG.warn("Skipping malformed message: {}", e.getMessage());
        }
        return null;
    }

    @Override
    public void deserialize(byte[] message, Collector<TaxiTrip> out) {
        TaxiTrip trip = deserialize(message);
        if (trip != null) out.collect(trip);
    }

    @Override
    public boolean isEndOfStream(TaxiTrip next) {
        return false;
    }

    @Override
    public TypeInformation<TaxiTrip> getProducedType() {
        return json.getProducedType();
    }
}
