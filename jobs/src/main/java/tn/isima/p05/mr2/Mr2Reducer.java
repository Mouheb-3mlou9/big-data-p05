package tn.isima.p05.mr2;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

/**
 * MR2 — Reducer.
 *
 * Reçoit : term -> liste de (parent_asin, tf_raw).
 * Calcule : df(term) = nombre de produits distincts contenant ce terme,
 * puis pour chaque produit :
 *
 *     tfidf = (1 + ln(tf_raw)) * ln((N + 1) / (df + 1))
 *
 * - tf_raw : occurrences du terme dans tous les avis du produit (sortie MR1).
 * - 1 + ln(tf_raw) : atténue les très grandes fréquences (log-saturation).
 * - df : nombre de produits où le terme apparaît au moins une fois.
 * - N : nombre de produits ayant au moins un avis textuel valide (paramètre du run).
 * - ln((N+1)/(df+1)) : un terme présent dans presque tous les produits tend vers 0 ;
 *   un terme rare (df petit) reçoit un poids élevé. Le +1 évite ln(0) et ln(1).
 *
 * Sortie : "parent_asin \t term \t tf_raw \t df \t N \t tfidf" (6 décimales).
 */
public class Mr2Reducer extends Reducer<Text, Text, Text, Text> {

    public enum Counters {
        MALFORMED_VALUE,
        TERMS_PROCESSED,
        DF_ABOVE_N,
        NON_FINITE_TFIDF,
        ROWS_WRITTEN
    }

    /** Paramètre N, nombre de produits avec document textuel valide. */
    public static final String CONF_N_PRODUCTS = "p05.mr2.n_products";

    private long nProducts;
    private final Text outKey = new Text();
    private final Text outValue = new Text();

    @Override
    protected void setup(Context context) {
        nProducts = context.getConfiguration().getLong(CONF_N_PRODUCTS, -1L);
        if (nProducts < 1L) {
            throw new IllegalArgumentException(
                    "Paramètre " + CONF_N_PRODUCTS + " absent ou invalide (" + nProducts + "). "
                            + "MR2 exige le N du manifeste de préparation.");
        }
    }

    /**
     * Formule du cahier des charges : tfidf = (1 + ln(tf_raw)) * ln((N + 1) / (df + 1)).
     * Extraite en méthode statique pour être testée sans contexte Hadoop.
     */
    public static double computeTfIdf(long tfRaw, long df, long nProducts) {
        if (tfRaw <= 0L || df <= 0L || nProducts <= 0L || df > nProducts) {
            return Double.NaN;
        }
        double tf = 1.0 + Math.log((double) tfRaw);
        double idf = Math.log((nProducts + 1.0) / (df + 1.0));
        return tf * idf;
    }

    @Override
    protected void reduce(Text term, Iterable<Text> values, Context context)
            throws IOException, InterruptedException {

        List<String> products = new ArrayList<>();
        List<Long> tfs = new ArrayList<>();

        for (Text v : values) {
            String[] parts = v.toString().split("\t", -1);
            if (parts.length != 2) {
                context.getCounter(Counters.MALFORMED_VALUE).increment(1L);
                continue;
            }
            try {
                long tf = Long.parseLong(parts[1]);
                if (tf <= 0L) {
                    context.getCounter(Counters.MALFORMED_VALUE).increment(1L);
                    continue;
                }
                products.add(parts[0]);
                tfs.add(tf);
            } catch (NumberFormatException e) {
                context.getCounter(Counters.MALFORMED_VALUE).increment(1L);
            }
        }

        if (products.isEmpty()) {
            return;
        }

        long df = products.size();
        if (df > nProducts) {
            // Un df supérieur à N signifie un manifeste incohérent : on ne fabrique
            // pas de score, on compte l'anomalie.
            context.getCounter(Counters.DF_ABOVE_N).increment(1L);
            return;
        }

        String termString = term.toString();

        for (int i = 0; i < products.size(); i++) {
            long tf = tfs.get(i);
            double tfidf = computeTfIdf(tf, df, nProducts);

            if (Double.isNaN(tfidf) || Double.isInfinite(tfidf)) {
                context.getCounter(Counters.NON_FINITE_TFIDF).increment(1L);
                continue;
            }

            outKey.set(products.get(i) + "\t" + termString + "\t" + tf + "\t" + df + "\t" + nProducts);
            outValue.set(String.format(java.util.Locale.ROOT, "%.6f", tfidf));
            context.write(outKey, outValue);
            context.getCounter(Counters.ROWS_WRITTEN).increment(1L);
        }
        context.getCounter(Counters.TERMS_PROCESSED).increment(1L);
    }
}
