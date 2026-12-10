package tn.isima.p05.mr1;

import java.io.IOException;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

import tn.isima.p05.common.ProductTermKey;

/**
 * MR1 — Reducer.
 *
 * Reçoit tous les compteurs d'une même paire (parent_asin, term) et écrit
 * tf_raw = nombre total d'occurrences du terme dans la totalité des avis du produit.
 *
 * Sortie : "parent_asin \t term \t tf_raw" (un enregistrement par ligne).
 * Les valeurs impossibles (<= 0) sont ignorées et comptées.
 */
public class Mr1Reducer extends Reducer<ProductTermKey, LongWritable, Text, Text> {

    public enum Counters {
        INVALID_COUNTERS,
        PAIRS_WRITTEN
    }

    private final Text outKey = new Text();
    private final Text outValue = new Text();

    @Override
    protected void reduce(ProductTermKey key, Iterable<LongWritable> values, Context context)
            throws IOException, InterruptedException {

        long tf = 0L;
        for (LongWritable v : values) {
            long n = v.get();
            if (n <= 0L) {
                context.getCounter(Counters.INVALID_COUNTERS).increment(1L);
                continue;
            }
            tf += n;
        }
        if (tf <= 0L) {
            context.getCounter(Counters.INVALID_COUNTERS).increment(1L);
            return;
        }

        outKey.set(key.getProduct() + "\t" + key.getTerm());
        outValue.set(Long.toString(tf));
        context.write(outKey, outValue);
        context.getCounter(Counters.PAIRS_WRITTEN).increment(1L);
    }
}
