package tn.isima.p05.mr1;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

import tn.isima.p05.common.JobUtils;
import tn.isima.p05.common.ProductTermKey;

/**
 * MR1 — Driver.
 *
 * Usage : hadoop jar p05-mapreduce.jar tn.isima.p05.mr1.Mr1Driver <entree_silver> <sortie_gold> [nbReducers]
 * Exemple : ... /p05/silver/tokens/run=dev /p05/gold/mr1_product_tf/run=dev 2
 *
 * Le couple (entrée, sortie) est explicite : chaque exécution écrit dans un
 * nouveau répertoire, jamais dans celui d'une exécution précédente.
 */
public class Mr1Driver extends Configured implements Tool {

    @Override
    public int run(String[] args) throws Exception {
        if (args.length < 2) {
            System.err.println("Usage : Mr1Driver <entree_silver_tokens> <sortie_gold_mr1> [nbReducers]");
            return 2;
        }
        String input = args[0];
        String output = args[1];
        int reducers = args.length >= 3 ? Integer.parseInt(args[2]) : 2;

        Configuration conf = getConf();
        JobUtils.requireInputsPresent(conf, input);
        JobUtils.requireOutputAbsent(conf, output);

        Job job = Job.getInstance(conf, "P05 MR1 - frequences lexicales par produit");
        job.setJarByClass(Mr1Driver.class);

        FileInputFormat.addInputPath(job, new Path(input));
        FileOutputFormat.setOutputPath(job, new Path(output));

        job.setMapperClass(Mr1Mapper.class);
        job.setCombinerClass(Mr1Combiner.class);
        job.setReducerClass(Mr1Reducer.class);

        job.setMapOutputKeyClass(ProductTermKey.class);
        job.setMapOutputValueClass(LongWritable.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        job.setNumReduceTasks(reducers);
        job.setSpeculativeExecution(false);

        long start = System.currentTimeMillis();
        boolean ok = job.waitForCompletion(true);
        long elapsed = System.currentTimeMillis() - start;

        System.out.println("MR1 terminee=" + ok + " duree_ms=" + elapsed);
        System.out.println("MR1 paires_ecrites=" + job.getCounters()
                .findCounter(Mr1Reducer.Counters.PAIRS_WRITTEN).getValue());
        System.out.println("MR1 tokens_emis=" + job.getCounters()
                .findCounter(Mr1Mapper.Counters.TOKENS_EMITTED).getValue());
        System.out.println("MR1 lignes_invalides=" + job.getCounters()
                .findCounter(Mr1Mapper.Counters.MALFORMED_LINE).getValue());
        return ok ? 0 : 1;
    }

    public static void main(String[] args) throws Exception {
        int code = ToolRunner.run(new Configuration(), new Mr1Driver(), args);
        System.exit(code);
    }
}
