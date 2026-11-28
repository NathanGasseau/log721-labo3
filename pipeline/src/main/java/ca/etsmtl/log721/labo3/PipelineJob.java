package ca.etsmtl.log721.labo3;

import ca.etsmtl.log721.labo3.model.RawTrace;
import ca.etsmtl.log721.labo3.source.GtfsTraceFileSource;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Point d'entrée du pipeline Flink du Labo 3 (LOG721).
 *
 * <p>DAG visé (un opérateur = une seule tâche) :
 * <pre>
 *   FileSource → Decode → Split → Extract ─┬─→ Redis (historique des positions)
 *                                          └─→ keyBy(vehicleId) → Détection d'arrêt → MQTT
 * </pre>
 *
 * <p>État actuel : seule la FileSource est en place, avec une sortie console pour valider la
 * lecture aux N secondes.
 */
public class PipelineJob {

    private static final Logger LOG = LoggerFactory.getLogger(PipelineJob.class);

    public static void main(String[] args) throws Exception {
        JobConfig config = JobConfig.fromArgsAndEnv(args);
        LOG.info("Démarrage du pipeline avec {}", config);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // 1. FileSource : une trace (fichier .bin) toutes les config.intervalMs millisecondes.
        DataStream<RawTrace> traces = env
                .addSource(new GtfsTraceFileSource(config.dataDir, config.intervalMs))
                .name("FileSource")
                .uid("file-source");

        // TODO 2. Decode  : RawTrace (protobuf) → trace JSON                         (map, 1 → 1)
        // TODO 3. Split   : trace JSON → une entité par véhicule                    (flatMap, 1 → n)
        // TODO 4. Extract : entité → VehiclePosition {timestamp, vehicleId, lat, lon} (map, 1 → 1)

        // Sortie console temporaire (visible dans les logs du TaskManager).
        // Parallélisme 1 pour que l'affichage reste dans l'ordre chronologique.
        traces.print("FileSource").name("Console (debug)").setParallelism(1);

        env.execute("LOG721 Labo 3 - Pipeline GTFS-RT");
    }
}
