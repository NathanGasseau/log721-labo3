package ca.etsmtl.log721.labo3.source;

import ca.etsmtl.log721.labo3.model.RawTrace;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.source.RichSourceFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Opérateur 1 du DAG — FileSource.
 *
 * <p>Lit les fichiers de traces GTFS-RT (vehiclePositions_&lt;timestamp&gt;.bin) en ordre
 * chronologique et émet un {@link RawTrace} par fichier, avec une pause de {@code intervalMs}
 * entre deux fichiers (20 s selon l'énoncé, une petite valeur pour les tests et la démo).
 *
 * <p>Seule tâche de cet opérateur : lire le fichier. Le décodage protobuf est fait par
 * l'opérateur suivant (Decode).
 *
 * <p>Note : {@link RichSourceFunction} est dépréciée dans Flink 1.x (remplacée par l'API
 * Source de FLIP-27), mais elle fonctionne toujours en 1.20 et elle est beaucoup plus simple pour
 * ce besoin. Une SourceFunction non parallèle s'exécute toujours avec un parallélisme de 1, ce
 * qui garantit l'ordre chronologique des fichiers.
 */
public class GtfsTraceFileSource extends RichSourceFunction<RawTrace> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(GtfsTraceFileSource.class);
    private static final Pattern NOM_FICHIER = Pattern.compile("^vehiclePositions_(\\d+)\\.bin$");

    private final String dataDir;
    private final long intervalMs;

    /** Fichiers à émettre, triés par timestamp. Calculé dans open(), sur le TaskManager. */
    private transient List<File> fichiers;

    /** Passe à false quand Flink annule le job (cancel()). */
    private volatile boolean running = true;

    public GtfsTraceFileSource(String dataDir, long intervalMs) {
        this.dataDir = dataDir;
        this.intervalMs = intervalMs;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        File dossier = new File(dataDir);
        File[] candidats = dossier.listFiles((d, nom) -> NOM_FICHIER.matcher(nom).matches());
        if (candidats == null || candidats.length == 0) {
            throw new IllegalStateException("Aucun fichier vehiclePositions_<timestamp>.bin trouvé dans "
                    + dossier.getAbsolutePath() + " — vérifie GTFS_DATA_DIR / --data-dir.");
        }

        fichiers = new ArrayList<>(List.of(candidats));
        fichiers.sort(Comparator.comparingLong(f -> extraireTimestamp(f.getName())));

        LOG.info("FileSource : {} fichiers trouvés dans {} (de {} à {}), intervalle = {} ms",
                fichiers.size(), dossier.getAbsolutePath(),
                fichiers.get(0).getName(), fichiers.get(fichiers.size() - 1).getName(), intervalMs);
    }

    @Override
    public void run(SourceContext<RawTrace> ctx) throws Exception {
        for (int i = 0; i < fichiers.size() && running; i++) {
            File fichier = fichiers.get(i);
            RawTrace trace = lire(fichier);

            // Le verrou de checkpoint garantit que l'émission n'est pas entrelacée avec un checkpoint.
            synchronized (ctx.getCheckpointLock()) {
                ctx.collect(trace);
            }

            // Pas de pause après le dernier fichier.
            if (i < fichiers.size() - 1 && intervalMs > 0) {
                try {
                    Thread.sleep(intervalMs);
                } catch (InterruptedException e) {
                    // Flink interrompt le thread lors d'une annulation : on sort proprement.
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
        LOG.info("FileSource : toutes les traces ont été émises.");
    }

    @Override
    public void cancel() {
        running = false;
    }

    private static RawTrace lire(File fichier) throws IOException {
        byte[] contenu = Files.readAllBytes(fichier.toPath());
        return new RawTrace(extraireTimestamp(fichier.getName()), fichier.getName(), contenu);
    }

    static long extraireTimestamp(String nomFichier) {
        Matcher m = NOM_FICHIER.matcher(nomFichier);
        if (!m.matches()) {
            throw new IllegalArgumentException("Nom de fichier inattendu : " + nomFichier);
        }
        return Long.parseLong(m.group(1));
    }
}
