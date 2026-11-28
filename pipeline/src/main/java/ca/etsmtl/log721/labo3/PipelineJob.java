package ca.etsmtl.log721.labo3;

import ca.etsmtl.log721.labo3.model.DecodedTrace;
import ca.etsmtl.log721.labo3.model.RawTrace;
import ca.etsmtl.log721.labo3.model.VehicleEntity;
import ca.etsmtl.log721.labo3.model.VehiclePosition;
import ca.etsmtl.log721.labo3.operators.DecodeFunction;
import ca.etsmtl.log721.labo3.operators.ExtractFunction;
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
 * <p>État actuel : partie 1 complète (FileSource → Decode → Split → Extract), avec une sortie
 * console des positions extraites.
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

        // 4. Extract : VehicleEntity → VehiclePosition {timestamp, vehicleId, latitude, longitude}, 1 → 1.
        //    C'est ici que commence la parallélisation : plusieurs copies d'Extract se partagent les
        //    ≈ 500 tuples de chaque trace. Comme le parallélisme change (1 → N), Flink distribue les
        //    tuples à tour de rôle entre les instances (rebalance).
        DataStream<VehiclePosition> positions = vehicles
                .flatMap(new ExtractFunction())
                .name("Extract")
                .uid("extract")
                .setParallelism(config.extractParallelism);

        // ---- Suite du DAG : deux branches à partir de "positions" ----
        // TODO Branche 1 : positions → sink Redis (liste par timestamp + liste des timestamps)
        // TODO Branche 2 : positions.keyBy(p -> p.vehicleId) → détection d'arrêt → sink MQTT alerts/<vehicleId>

        // Sortie console temporaire (visible dans les logs du TaskManager).
        positions.print("Extract").name("Console (debug)").setParallelism(1);

        env.execute("LOG721 Labo 3 - Pipeline GTFS-RT");
    }
}
