package ca.etsmtl.log721.labo3.model;

/**
 * Une trace GTFS-RT décodée : le même contenu que {@link RawTrace}, mais converti du format
 * protobuf (binaire) vers le format JSON (texte).
 *
 * <p>Le JSON contient les positions de tous les véhicules en service au timestamp donné
 * (tableau "entity"). C'est l'opérateur Split qui le découpera en un tuple par véhicule.
 *
 * <p>POJO Flink : classe publique, constructeur vide et champs publics.
 */
public class DecodedTrace {

    /** Timestamp Unix (secondes), repris du nom du fichier. */
    public long timestamp;

    /** Le FeedMessage GTFS-RT au format JSON. */
    public String json;

    public DecodedTrace() {
    }

    public DecodedTrace(long timestamp, String json) {
        this.timestamp = timestamp;
        this.json = json;
    }

    @Override
    public String toString() {
        // On affiche seulement le début du JSON (le document complet fait plusieurs centaines de Ko).
        String apercu = json == null ? "null"
                : json.length() <= 150 ? json
                : json.substring(0, 150) + "...";
        return "DecodedTrace{timestamp=" + timestamp
                + ", taille JSON=" + (json == null ? 0 : json.length()) + " caractères"
                + ", début=" + apercu + "}";
    }
}
