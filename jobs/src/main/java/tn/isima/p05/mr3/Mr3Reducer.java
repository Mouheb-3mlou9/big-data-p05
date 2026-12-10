package tn.isima.p05.mr3;

import java.io.IOException;
import java.util.Locale;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

import tn.isima.p05.common.StatsWritable;
import tn.isima.p05.common.Tsv;

/**
 * MR3 — Reducer.
 *
 * Sortie par (parent_asin, month) :
 *   parent_asin, month, n_reviews, rating_sum, rating_avg,
 *   low, neutral, high, frac_low, frac_neutral, frac_high
 *
 * Contrôles bloquants (ligne refusée + compteur) :
 *   - low + neutral + high doit être égal à n_reviews ;
 *   - 1 <= rating_avg <= 5 ;
 *   - month au format YYYY-MM.
 *
 * Un mois sans avis n'est PAS écrit : son absence signifie « pas d'avis »,
 * et ne doit jamais devenir une note 0 (cahier des charges §8.3).
 */
public class Mr3Reducer extends Reducer<Text, StatsWritable, Text, Text> {

    public enum Counters {
        MONTHS_WRITTEN,
        INCONSISTENT_CLASSES,
        RATING_OUT_OF_RANGE,
        INVALID_MONTH
    }

    private final Text outKey = new Text();
    private final Text outValue = new Text();

    @Override
    protected void reduce(Text key, Iterable<StatsWritable> values, Context context)
            throws IOException, InterruptedException {

        StatsWritable agg = new StatsWritable();
        for (StatsWritable v : values) {
            agg.add(v);
        }

        String[] parts = key.toString().split("\t", -1);
        if (parts.length != 2 || !Tsv.isValidMonth(parts[1])) {
            context.getCounter(Counters.INVALID_MONTH).increment(1L);
            return;
        }
        String product = parts[0];
        String month = parts[1];

        long n = agg.getN();
        if (n <= 0L) {
            return;
        }
        if (agg.getLow() + agg.getNeutral() + agg.getHigh() != n) {
            context.getCounter(Counters.INCONSISTENT_CLASSES).increment(1L);
            return;
        }

        double avg = agg.average();
        if (Double.isNaN(avg) || avg < 1.0 || avg > 5.0) {
            context.getCounter(Counters.RATING_OUT_OF_RANGE).increment(1L);
            return;
        }

        double fracLow = (double) agg.getLow() / n;
        double fracNeutral = (double) agg.getNeutral() / n;
        double fracHigh = (double) agg.getHigh() / n;

        outKey.set(product + "\t" + month + "\t" + n + "\t" + agg.getRatingSum());
        outValue.set(String.format(Locale.ROOT, "%.6f\t%d\t%d\t%d\t%.6f\t%.6f\t%.6f",
                avg, agg.getLow(), agg.getNeutral(), agg.getHigh(),
                fracLow, fracNeutral, fracHigh));
        context.write(outKey, outValue);
        context.getCounter(Counters.MONTHS_WRITTEN).increment(1L);
    }
}
