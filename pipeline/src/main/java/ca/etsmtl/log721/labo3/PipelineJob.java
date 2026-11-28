package ca.etsmtl.log721.labo3;

import ca.etsmtl.log721.labo3.model.DecodedTrace;
import ca.etsmtl.log721.labo3.model.RawTrace;
import ca.etsmtl.log721.labo3.model.VehicleEntity;
import ca.etsmtl.log721.labo3.operators.DecodeFunction;
import ca.etsmtl.log721.labo3.operators.SplitFunction;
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
 * <p>État actuel : FileSource → Decode → Split, avec une sortie console pour valider les tuples
 * produits (un par véhicule).
 */
public class PipelineJob {

    private static final Logger LOG = LoggerFactory.getLogger(PipelineJob.class);

    public static void main(String[] args) throws Exception {
        JobConfig config = JobConfig.fromArgsAndEnv(args);
        LOG.info("Démarrage du pipeline avec {}", config);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // Par défaut, Flink fusionne ("chaîne") les opérateurs consécutifs dans une même tâche.
        // On désactive le chaînage pour que chaque opérateur apparaisse comme une boîte distincte
        // dans l'interface web (localhost:8081) : le DAG est alors visible tel que conçu.
        env.disableOperatorChaining();

        // 1. FileSource : une trace (fichier .bin) toutes les config.intervalMs millisecondes.
        DataStream<RawTrace> traces = env
                .addSource(new GtfsTraceFileSource(config.dataDir, config.intervalMs))
                .name("FileSource")
                .uid("file-source");

        // 2. Decode : RawTrace (protobuf) → DecodedTrace (JSON), 1 → 1.
        //    Parallélisme 1 : un seul fichier arrive toutes les 20 s, et ça garde les traces dans
        //    l'ordre chronologique. La parallélisation commence après Split (≈ 1 000 tuples/trace).
        DataStream<DecodedTrace> decoded = traces
                .flatMap(new DecodeFunction())
                .name("Decode")
                .uid("decode")
                .setParallelism(1);

        // 3. Split : DecodedTrace → un VehicleEntity par véhicule, 1 → n (≈ 500 par trace).
        //    Parallélisme 1 : il n'y a toujours qu'une trace à découper toutes les 20 s.
        DataStream<VehicleEntity> vehicles = decoded
                .flatMap(new SplitFunction())
                .name("Split")
                .uid("split")
                .setParallelism(1);

        // TODO 4. Extract : VehicleEntity → VehiclePosition {timestamp, vehicleId, lat, lon} (map, 1 → 1)
        //         C'est ici que commence la parallélisation (plusieurs copies d'Extract).

        // Sortie console temporaire (visible dans les logs du TaskManager).
        // Parallélisme 1 pour que l'affichage reste dans l'ordre chronologique.
        vehicles.print("Split").name("Console (debug)").setParallelism(1);

        env.execute("LOG721 Labo 3 - Pipeline GTFS-RT");
    }
}
