package tn.isima.p05.mr3;

import java.io.IOException;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import tn.isima.p05.common.StatsWritable;
import tn.isima.p05.common.Tsv;

/**
 * MR3 — Mapper.
 *
 * Entrée  : silver ratings "review_key \t parent_asin \t month \t rating".
 * Sortie  : ((parent_asin, month), (1, rating, low, neutral, high)).
 *
 * Classes de notes (cahier des charges §8.3) :
 *   low     : 1 ou 2 étoiles
 *   neutral : 3 étoiles
 *   high    : 4 ou 5 étoiles
 */
public class Mr3Mapper extends Mapper<LongWritable, Text, Text, StatsWritable> {

    public enum Counters {
        MALFORMED_LINE,
        INVALID_RATING,
        INVALID_MONTH,
        REVIEWS_EMITTED
    }

    private final Text outKey = new Text();
    // Un seul objet réutilisé : Hadoop sérialise la valeur à chaque write.
    private final StatsWritable outValue = new StatsWritable();

    @Override
    protected void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {

        String[] cols = Tsv.split(value.toString());
        if (cols.length < 4) {
            context.getCounter(Counters.MALFORMED_LINE).increment(1L);
            return;
        }
        String product = cols[1];
        String month = cols[2];
        int rating = Tsv.parseRating(cols[3]);

        if (!Tsv.isValidProductId(product)) {
            context.getCounter(Counters.MALFORMED_LINE).increment(1L);
            return;
        }
        if (rating < 1) {
            context.getCounter(Counters.INVALID_RATING).increment(1L);
            return;
        }
        if (!Tsv.isValidMonth(month)) {
            context.getCounter(Counters.INVALID_MONTH).increment(1L);
            return;
        }

        outKey.set(product.trim() + "\t" + month);
        outValue.reset();
        outValue.addRating(rating);
        context.write(outKey, outValue);
        context.getCounter(Counters.REVIEWS_EMITTED).increment(1L);
    }
}
