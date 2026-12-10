package tn.isima.p05.mr3;

import java.io.IOException;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

import tn.isima.p05.common.StatsWritable;

/**
 * MR3 — Combiner.
 *
 * Correct car les compteurs et la somme des notes s'additionnent.
 * Le Combiner ne calcule AUCUNE moyenne : il ne renvoie que (n, somme, low, neutral, high).
 * C'est exactement l'erreur « moyenne de moyennes » que le cahier des charges interdit.
 */
public class Mr3Combiner extends Reducer<Text, StatsWritable, Text, StatsWritable> {

    @Override
    protected void reduce(Text key, Iterable<StatsWritable> values, Context context)
            throws IOException, InterruptedException {
        StatsWritable agg = new StatsWritable();
        for (StatsWritable v : values) {
            agg.add(v);
        }
        if (agg.getN() > 0L) {
            context.write(key, agg);
        }
    }
}
