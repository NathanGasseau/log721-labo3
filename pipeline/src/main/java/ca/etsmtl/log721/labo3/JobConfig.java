package ca.etsmtl.log721.labo3;

import java.io.Serializable;

/**
 * Paramètres du pipeline.
 *
 * <p>Ordre de priorité : argument en ligne de commande (--interval-ms 200) &gt; variable
 * d'environnement (INTERVAL_MS=200, pratique avec Docker Compose) &gt; valeur par défaut.
 */
public class JobConfig implements Serializable {

    private static final long serialVersionUID = 1L;

    /** Dossier qui contient les fichiers vehiclePositions_&lt;timestamp&gt;.bin. */
    public final String dataDir;

    /** Pause entre deux traces, en millisecondes (20 000 selon l'énoncé). */
    public final long intervalMs;

    /** Nombre de copies (instances parallèles) de l'opérateur Extract. */
    public final int extractParallelism;

    private JobConfig(String dataDir, long intervalMs, int extractParallelism) {
        this.dataDir = dataDir;
        this.intervalMs = intervalMs;
        this.extractParallelism = extractParallelism;
    }

    public static JobConfig fromArgsAndEnv(String[] args) {
        String dataDir = valeur(args, "--data-dir", "GTFS_DATA_DIR", "/data/gtfs");

        long intervalMs = Long.parseLong(valeur(args, "--interval-ms", "INTERVAL_MS", "20000"));
        if (intervalMs < 0) {
            throw new IllegalArgumentException("L'intervalle doit être >= 0 ms (reçu : " + intervalMs + ")");
        }

        int extractParallelism = Integer.parseInt(
                valeur(args, "--extract-parallelism", "EXTRACT_PARALLELISM", "2"));
        if (extractParallelism < 1) {
            throw new IllegalArgumentException(
                    "Le parallélisme d'Extract doit être >= 1 (reçu : " + extractParallelism + ")");
        }

        return new JobConfig(dataDir, intervalMs, extractParallelism);
    }

    private static String valeur(String[] args, String option, String variableEnv, String defaut) {
        for (int i = 0; i < args.length - 1; i++) {
            if (option.equals(args[i])) {
                return args[i + 1];
            }
        }
        String env = System.getenv(variableEnv);
        return (env != null && !env.isBlank()) ? env.trim() : defaut;
    }

    @Override
    public String toString() {
        return "JobConfig{dataDir=" + dataDir
                + ", intervalMs=" + intervalMs
                + ", extractParallelism=" + extractParallelism + "}";
    }
}
