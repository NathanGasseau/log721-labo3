package ca.etsmtl.log721.labo3.model;

/**
 * La position d'un véhicule à un timestamp donné : le résultat final de la partie 1 du pipeline
 * (sortie d'Extract).
 *
 * <p>C'est l'interface avec la suite du DAG :
 * <ul>
 *   <li>branche Redis : ajoute [vehicleId, latitude, longitude] à la liste dont la clé est
 *       {@code timestamp};</li>
 *   <li>branche alertes : {@code keyBy(p -> p.vehicleId)}, puis détection d'arrêt.</li>
 * </ul>
 *
 * <p>POJO Flink : classe publique, constructeur vide et champs publics.
 */
public class VehiclePosition {

    /** Timestamp Unix (secondes) de la trace d'origine (nom du fichier). */
    public long timestamp;

    /** Numéro du véhicule (ex. "39075"). Gardé en String : c'est un identifiant, pas un nombre. */
    public String vehicleId;

    public double latitude;

    public double longitude;

    public VehiclePosition() {
    }

    public VehiclePosition(long timestamp, String vehicleId, double latitude, double longitude) {
        this.timestamp = timestamp;
        this.vehicleId = vehicleId;
        this.latitude = latitude;
        this.longitude = longitude;
    }

    @Override
    public String toString() {
        return "VehiclePosition{timestamp=" + timestamp
                + ", vehicleId=" + vehicleId
                + ", latitude=" + latitude
                + ", longitude=" + longitude + "}";
    }
}
