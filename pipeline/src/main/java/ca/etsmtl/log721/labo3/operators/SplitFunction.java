package ca.etsmtl.log721.labo3.operators;

import ca.etsmtl.log721.labo3.model.DecodedTrace;
import ca.etsmtl.log721.labo3.model.VehicleEntity;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Opérateur 3 du DAG — Split.
 *
 * <p>Découpe une trace JSON (tous les véhicules en service à un timestamp) en un tuple par
 * véhicule. Sémantique <b>1 → n</b> : une trace en entrée donne environ 500 {@link VehicleEntity}
 * en sortie, d'où le flatMap (un map ne peut émettre qu'un seul élément).
 *
 * <p>Structure du JSON reçu :
 * <pre>
 * { "header": {...},
 *   "entity": [ {"id":"39075","vehicle":{...}}, {"id":"39076","vehicle":{...}}, ... ] }
 * </pre>
 *
 * <p>Seule tâche de cet opérateur : découper. L'extraction du numéro de véhicule et de la position
 * est faite par l'opérateur suivant (Extract), qui pourra être exécuté en plusieurs copies.
 */
public class SplitFunction extends RichFlatMapFunction<DecodedTrace, VehicleEntity> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(SplitFunction.class);

    /** Lecteur/écrivain JSON (Jackson), créé sur le TaskManager dans open(). */
    private transient ObjectMapper mapper;

    @Override
    public void open(Configuration parameters) {
        mapper = new ObjectMapper();
    }

    @Override
    public void flatMap(DecodedTrace trace, Collector<VehicleEntity> out) throws Exception {
        JsonNode entities;
        try {
            entities = mapper.readTree(trace.json).path("entity");
        } catch (JsonProcessingException e) {
            LOG.warn("Split : trace {} ignorée, JSON invalide ({})", trace.timestamp, e.getOriginalMessage());
            return;
        }

        if (!entities.isArray()) {
            LOG.warn("Split : trace {} ignorée, aucun tableau \"entity\"", trace.timestamp);
            return;
        }

        int emis = 0;
        for (JsonNode entity : entities) {
            // Une entité GTFS-RT peut aussi être un TripUpdate ou une Alert : on ne garde que les
            // entités qui décrivent un véhicule.
            if (!entity.has("vehicle")) {
                continue;
            }
            out.collect(new VehicleEntity(trace.timestamp, mapper.writeValueAsString(entity)));
            emis++;
        }

        LOG.info("Split : trace {} → {} véhicules", trace.timestamp, emis);
    }
}
