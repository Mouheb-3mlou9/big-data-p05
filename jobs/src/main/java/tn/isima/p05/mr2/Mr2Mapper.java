package tn.isima.p05.mr2;

import java.io.IOException;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import tn.isima.p05.common.Tsv;

/**
 * MR2 — Mapper.
 *
 * Entrée : sortie de MR1, "parent_asin \t term \t tf_raw".
 * Sortie : (term, "parent_asin \t tf_raw").
 *
 * Le changement de clé est le cœur de MR2 : en regroupant par terme (et non par
 * produit), le reducer voit TOUS les produits qui contiennent ce terme et peut
 * donc calculer df(term).
 */
public class Mr2Mapper extends Mapper<LongWritable, Text, Text, Text> {

    public enum Counters {
        MALFORMED_LINE,
        INVALID_TF,
        PAIRS_EMITTED
    }

    private final Text outKey = new Text();
    private final Text outValue = new Text();

    @Override
    protected void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {

        String[] cols = Tsv.split(value.toString());
        if (cols.length < 3) {
            context.getCounter(Counters.MALFORMED_LINE).increment(1L);
            return;
        }
        String product = cols[0].trim();
        String term = cols[1].trim();
        long tf = Tsv.parsePositiveLong(cols[2]);
        if (!Tsv.isValidProductId(product) || term.isEmpty() || tf <= 0L) {
            context.getCounter(Counters.INVALID_TF).increment(1L);
            return;
        }

        outKey.set(term);
        outValue.set(product + "\t" + tf);
        context.write(outKey, outValue);
        context.getCounter(Counters.PAIRS_EMITTED).increment(1L);
    }
}
