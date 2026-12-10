package tn.isima.p05.mr1;

import java.io.IOException;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import tn.isima.p05.common.ProductTermKey;
import tn.isima.p05.common.Tsv;

/**
 * MR1 — Mapper.
 *
 * Entrée  : une ligne silver "review_key \t parent_asin \t month \t rating \t token_count \t tokens"
 * Sortie  : ((parent_asin, token), 1) pour chaque occurrence de token dans l'avis.
 *
 * Le mapper ne filtre pas les termes rares : le filtrage éventuel se fait APRÈS
 * comptage, pour rester traçable (exigence du cahier des charges §8.1).
 */
public class Mr1Mapper extends Mapper<LongWritable, Text, ProductTermKey, LongWritable> {

    public enum Counters {
        MALFORMED_LINE,
        INVALID_PRODUCT,
        EMPTY_TOKENS,
        TOKENS_EMITTED
    }

    private final ProductTermKey outKey = new ProductTermKey();
    private static final LongWritable ONE = new LongWritable(1L);

    @Override
    protected void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {

        String[] cols = Tsv.split(value.toString());
        if (cols.length < Tsv.SILVER_TOKENS_COLUMNS) {
            context.getCounter(Counters.MALFORMED_LINE).increment(1L);
            return;
        }
        String product = cols[1];
        if (!Tsv.isValidProductId(product)) {
            context.getCounter(Counters.INVALID_PRODUCT).increment(1L);
            return;
        }
        String tokens = cols[5].trim();
        if (tokens.isEmpty()) {
            context.getCounter(Counters.EMPTY_TOKENS).increment(1L);
            return;
        }

        // Un espace = un séparateur de tokens ; le préparateur garantit l'absence
        // de tabulation et de saut de ligne dans ce champ.
        String[] parts = tokens.split(" ");
        long emitted = 0L;
        for (String token : parts) {
            if (token.isEmpty()) {
                continue;
            }
            outKey.set(product.trim(), token);
            context.write(outKey, ONE);
            emitted++;
        }
        context.getCounter(Counters.TOKENS_EMITTED).increment(emitted);
    }
}
