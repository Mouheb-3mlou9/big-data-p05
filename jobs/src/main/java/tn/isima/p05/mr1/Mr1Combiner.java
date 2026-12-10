package tn.isima.p05.mr1;

import java.io.IOException;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.mapreduce.Reducer;

import tn.isima.p05.common.ProductTermKey;

/**
 * MR1 — Combiner.
 *
 * L'addition est associative et commutative, donc un Combiner est correct ici :
 * il additionne localement les "1" d'un même (produit, terme) avant le shuffle.
 * Le résultat final est identique ; seul le volume échangé diminue.
 */
public class Mr1Combiner extends Reducer<ProductTermKey, LongWritable, ProductTermKey, LongWritable> {

    private final LongWritable outValue = new LongWritable();

    @Override
    protected void reduce(ProductTermKey key, Iterable<LongWritable> values, Context context)
            throws IOException, InterruptedException {
        long sum = 0L;
        for (LongWritable v : values) {
            sum += v.get();
        }
        if (sum > 0L) {
            outValue.set(sum);
            context.write(key, outValue);
        }
    }
}
