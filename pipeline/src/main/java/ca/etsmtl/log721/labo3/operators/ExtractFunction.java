package ca.etsmtl.log721.labo3.operators;

import ca.etsmtl.log721.labo3.model.VehicleEntity;
import ca.etsmtl.log721.labo3.model.VehiclePosition;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Opérateur 4 du DAG — Extract.
 *
 * <p>Pour un véhicule, ne garde que ce dont la suite du pipeline a besoin : le numéro de véhicule
 * et sa position. Sémantique 1 → 1.
 *
 * <p>Champs lus dans l'entité JSON :
 * <pre>
 * { "id": "39075",                                   ← repli si vehicle.vehicle.id est absent
 *   "vehicle": {
 *     "vehicle":  { "id": "39075" },                 → vehicleId
 *     "position": { "latitude": 45.655834,           → latitude
 *                   "longitude": -73.569824, ... },  → longitude
 *     ... } }
 * </pre>
 *
 * <p>C'est le premier opérateur exécuté en plusieurs copies (voir PipelineJob) : Flink répartit
 * à tour de rôle les ≈ 500 tuples de chaque trace entre les instances.
 *
 * <p>flatMap plutôt que map pour pouvoir ignorer (0 sortie) un véhicule sans numéro ou sans
 * position valide, au lieu de faire planter le pipeline.
 */
public class ExtractFunction extends RichFlatMapFunction<VehicleEntity, VehiclePosition> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(ExtractFunction.class);

    private transient ObjectMapper mapper;

    @Override
    public void open(Configuration parameters) {
        mapper = new ObjectMapper();
    }

    @Override
    public void flatMap(VehicleEntity entity, Collector<VehiclePosition> out) throws Exception {
        JsonNode root = mapper.readTree(entity.json);
        JsonNode vehicle = root.path("vehicle");

        // Numéro de véhicule : vehicle.vehicle.id, sinon l'id de l'entité (identiques dans les données STM).
        String vehicleId = vehicle.path("vehicle").path("id").asText(null);
        if (vehicleId == null || vehicleId.isEmpty()) {
            vehicleId = root.path("id").asText(null);
        }

        JsonNode position = vehicle.path("position");
        JsonNode latitude = position.path("latitude");
        JsonNode longitude = position.path("longitude");

        if (vehicleId == null || vehicleId.isEmpty() || !latitude.isNumber() || !longitude.isNumber()) {
            LOG.warn("Extract : véhicule ignoré à la trace {}, numéro ou position manquant : {}",
                    entity.timestamp, entity.json);
            return;
        }

        out.collect(new VehiclePosition(entity.timestamp, vehicleId, latitude.asDouble(), longitude.asDouble()));
    }
}
