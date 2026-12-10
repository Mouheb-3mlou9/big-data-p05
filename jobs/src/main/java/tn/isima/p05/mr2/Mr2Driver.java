package tn.isima.p05.mr2;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

import tn.isima.p05.common.JobUtils;

/**
 * MR2 — Driver.
 *
 * Usage : hadoop jar p05-mapreduce.jar tn.isima.p05.mr2.Mr2Driver <sortie_mr1> <sortie_mr2> <N> [nbReducers]
 *
 * N est le nombre de produits ayant au moins un document textuel valide.
 * Il provient du manifeste de préparation (manifest_prep.json), jamais d'une
 * estimation à la volée : un mauvais N fausse tous les IDF.
 */
public class Mr2Driver extends Configured implements Tool {

    @Override
    public int run(String[] args) throws Exception {
        if (args.length < 3) {
            System.err.println("Usage : Mr2Driver <entree_mr1> <sortie_mr2> <N> [nbReducers]");
            return 2;
        }
        String input = args[0];
        String output = args[1];
        long nProducts = Long.parseLong(args[2]);
        int reducers = args.length >= 4 ? Integer.parseInt(args[3]) : 2;

        if (nProducts < 1L) {
            System.err.println("N invalide : " + nProducts + " (attendu >= 1)");
            return 2;
        }

        Configuration conf = getConf();
        conf.setLong(Mr2Reducer.CONF_N_PRODUCTS, nProducts);

        JobUtils.requireInputsPresent(conf, input);
        JobUtils.requireOutputAbsent(conf, output);

        Job job = Job.getInstance(conf, "P05 MR2 - TF-IDF par produit (N=" + nProducts + ")");
        job.setJarByClass(Mr2Driver.class);

        FileInputFormat.addInputPath(job, new Path(input));
        FileOutputFormat.setOutputPath(job, new Path(output));

        job.setMapperClass(Mr2Mapper.class);
        job.setReducerClass(Mr2Reducer.class);
        // Pas de Combiner : le reducer a besoin de la liste complète des produits
        // d'un terme pour compter df. Un Combiner ne réduirait pas ce volume.

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Text.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        job.setNumReduceTasks(reducers);
        job.setSpeculativeExecution(false);

        long start = System.currentTimeMillis();
        boolean ok = job.waitForCompletion(true);
        long elapsed = System.currentTimeMillis() - start;

        System.out.println("MR2 terminee=" + ok + " duree_ms=" + elapsed);
        System.out.println("MR2 N=" + nProducts);
        System.out.println("MR2 lignes_ecrites=" + job.getCounters()
                .findCounter(Mr2Reducer.Counters.ROWS_WRITTEN).getValue());
        System.out.println("MR2 termes_traites=" + job.getCounters()
                .findCounter(Mr2Reducer.Counters.TERMS_PROCESSED).getValue());
        System.out.println("MR2 df_superieur_a_N=" + job.getCounters()
                .findCounter(Mr2Reducer.Counters.DF_ABOVE_N).getValue());
        System.out.println("MR2 scores_non_finis=" + job.getCounters()
                .findCounter(Mr2Reducer.Counters.NON_FINITE_TFIDF).getValue());
        return ok ? 0 : 1;
    }

    public static void main(String[] args) throws Exception {
        int code = ToolRunner.run(new Configuration(), new Mr2Driver(), args);
        System.exit(code);
    }
}
