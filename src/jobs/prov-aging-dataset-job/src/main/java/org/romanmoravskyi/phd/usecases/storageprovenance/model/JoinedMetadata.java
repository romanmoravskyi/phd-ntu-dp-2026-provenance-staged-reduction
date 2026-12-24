package org.romanmoravskyi.phd.usecases.storageprovenance.model;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import lombok.ToString;

import java.io.Serializable;

/**
 * Snapshot of the metadata that is joined to a reading. It is computed once per metadata update in
 * {@code SensorReadingMetadataJoinFunction#processElement2}, kept in the {@code ValueState} of the join and
 * attached by reference to every {@code EnrichedSensorReading} of the sensor.
 *
 * <p>It is a flat class and not the Avro record {@code SensorMetadata}, so that the readings do not
 * carry an Avro record. The two content hashes are computed in advance:
 * <ul>
 *   <li>{@code metadataUid}: the first 8 bytes (big-endian) of SHA-256 over the canonical Avro binary of
 *       the whole {@code SensorMetadata} record; the UID of the metadata parent in the graph.</li>
 *   <li>{@code metadataHashHex}: the full 64 hex characters of the same digest; identifies the metadata
 *       version.</li>
 *   <li>{@code sharedSubgraphId}: 64 hex characters of SHA-256 over the shared block (the
 *       {@code LocationBlock}, {@code firmwareVersion} and {@code updatedAt}); the key of the shared
 *       metadata document.</li>
 * </ul>
 * The other fields hold the content of the shared block and some descriptive metadata.
 */
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@ToString
public class JoinedMetadata implements Serializable {

    private long metadataUid;
    private String metadataHashHex;
    private String sharedSubgraphId;

    private String sensorType;
    private String manufacturer;
    private String firmwareVersion;
    private long updatedAt;

    private String locationId;
    private String locationName;
    private String region;
    private String facilityType;
    private String geohash;
}
