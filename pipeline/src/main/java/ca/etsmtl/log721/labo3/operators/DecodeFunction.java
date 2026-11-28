package ca.etsmtl.log721.labo3.operators;

import ca.etsmtl.log721.labo3.model.DecodedTrace;
import ca.etsmtl.log721.labo3.model.RawTrace;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.util.JsonFormat;
import com.google.transit.realtime.GtfsRealtime.FeedMessage;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Opérateur 2 du DAG — Decode.
 *
 * <p>Convertit une trace GTFS-RT du format protobuf (binaire) vers le format JSON :
 * <ol>
 *   <li>{@code FeedMessage.parseFrom(bytes)} : désérialise le binaire en objet Java, grâce aux
 *       classes générées à partir de gtfs-realtime.proto (librairie gtfs-realtime-bindings);</li>
 *   <li>{@code JsonFormat.printer().print(feed)} : convertit cet objet en JSON
 *       (librairie protobuf-java-util).</li>
 * </ol>
 *
 * <p>Sémantique 1 → 1 : une trace en entrée donne une trace JSON en sortie. C'est un flatMap
 * plutôt qu'un map seulement pour pouvoir <b>ignorer un fichier corrompu</b> (0 sortie) au lieu
 * de faire planter tout le pipeline : Flink n'accepte pas qu'un map retourne null.
 */
public class DecodeFunction extends RichFlatMapFunction<RawTrace, DecodedTrace> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(DecodeFunction.class);

    /**
     * Le convertisseur JSON n'est pas sérialisable : on le crée dans open(), directement sur le
     * TaskManager, plutôt que dans le constructeur (transient = exclu de la sérialisation).
     */
    private transient JsonFormat.Printer printer;

    @Override
    public void open(Configuration parameters) {
        printer = JsonFormat.printer()
                // JSON compact (sans espaces ni retours de ligne) : moins de données à transférer
                // entre les opérateurs.
                .omittingInsignificantWhitespace();
    }

    @Override
    public void flatMap(RawTrace trace, Collector<DecodedTrace> out) throws Exception {
        FeedMessage feed;
        try {
            feed = FeedMessage.parseFrom(trace.payload);
        } catch (InvalidProtocolBufferException e) {
            LOG.warn("Decode : fichier {} ignoré, contenu protobuf invalide ({})", trace.fileName, e.getMessage());
            return;
        }

        out.collect(new DecodedTrace(trace.timestamp, printer.print(feed)));
    }
}
