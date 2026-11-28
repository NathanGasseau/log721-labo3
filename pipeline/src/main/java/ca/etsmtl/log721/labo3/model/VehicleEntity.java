package ca.etsmtl.log721.labo3.model;

/**
 * Les données brutes d'un seul véhicule, à un timestamp donné : une entrée du tableau "entity"
 * d'une trace GTFS-RT, toujours au format JSON.
 *
 * <p>Produit par Split (une trace → environ 500 VehicleEntity), consommé par Extract qui en
 * tirera seulement le numéro de véhicule et la position.
 *
 * <p>POJO Flink : classe publique, constructeur vide et champs publics.
 */
public class VehicleEntity {

    /** Timestamp Unix (secondes) de la trace d'origine (nom du fichier). */
    public long timestamp;

    /** L'entité GTFS-RT au format JSON, ex. {"id":"39075","vehicle":{"position":{...},...}}. */
    public String json;

    public VehicleEntity() {
    }

    public VehicleEntity(long timestamp, String json) {
        this.timestamp = timestamp;
        this.json = json;
    }

    @Override
    public String toString() {
        String apercu = json == null ? "null"
                : json.length() <= 200 ? json
                : json.substring(0, 200) + "...";
        return "VehicleEntity{timestamp=" + timestamp + ", json=" + apercu + "}";
    }
}
