package ca.etsmtl.log721.labo3.model;

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;

/**
 * Une trace GTFS-RT brute, telle que lue sur disque par la FileSource.
 *
 * <p>Le contenu (payload) est encore encodé en protobuf : c'est l'opérateur Decode qui le
 * convertira en JSON. Le timestamp vient du nom du fichier
 * (vehiclePositions_&lt;timestamp&gt;.bin).
 *
 * <p>POJO Flink : classe publique, constructeur vide et champs publics, pour que Flink utilise
 * son sérialiseur POJO (plus rapide que Kryo).
 */
public class RawTrace {

    private static final DateTimeFormatter AFFICHAGE =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss").withZone(ZoneId.of("America/Toronto"));

    /** Timestamp Unix (secondes) extrait du nom du fichier. */
    public long timestamp;

    /** Nom du fichier source, utile pour le débogage. */
    public String fileName;

    /** Contenu binaire du fichier (FeedMessage GTFS-RT encodé en protobuf). */
    public byte[] payload;

    public RawTrace() {
    }

    public RawTrace(long timestamp, String fileName, byte[] payload) {
        this.timestamp = timestamp;
        this.fileName = fileName;
        this.payload = payload;
    }

    @Override
    public String toString() {
        // On n'affiche pas le payload (binaire, ~45 Ko) : seulement de quoi valider la lecture.
        return "RawTrace{timestamp=" + timestamp
                + " (" + AFFICHAGE.format(Instant.ofEpochSecond(timestamp)) + ")"
                + ", fichier=" + fileName
                + ", taille=" + (payload == null ? 0 : payload.length) + " octets}";
    }
}
