package tn.isima.p05.mr3;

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
import tn.isima.p05.common.StatsWritable;

/**
 * MR3 — Driver.
 *
 * Usage : hadoop jar p05-mapreduce.jar tn.isima.p05.mr3.Mr3Driver <entree_silver_ratings> <sortie_gold_mr3> [nbReducers]
 */
public class Mr3Driver extends Configured implements Tool {

    @Override
    public int run(String[] args) throws Exception {
        if (args.length < 2) {
            System.err.println("Usage : Mr3Driver <entree_silver_ratings> <sortie_gold_mr3> [nbReducers]");
            return 2;
        }
        String input = args[0];
        String output = args[1];
        int reducers = args.length >= 3 ? Integer.parseInt(args[2]) : 2;

        Configuration conf = getConf();
        JobUtils.requireInputsPresent(conf, input);
        JobUtils.requireOutputAbsent(conf, output);

        Job job = Job.getInstance(conf, "P05 MR3 - tendances mensuelles des notes");
        job.setJarByClass(Mr3Driver.class);

        FileInputFormat.addInputPath(job, new Path(input));
        FileOutputFormat.setOutputPath(job, new Path(output));

        job.setMapperClass(Mr3Mapper.class);
        job.setCombinerClass(Mr3Combiner.class);
        job.setReducerClass(Mr3Reducer.class);

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(StatsWritable.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        job.setNumReduceTasks(reducers);
        job.setSpeculativeExecution(false);

        long start = System.currentTimeMillis();
        boolean ok = job.waitForCompletion(true);
        long elapsed = System.currentTimeMillis() - start;

        System.out.println("MR3 terminee=" + ok + " duree_ms=" + elapsed);
        System.out.println("MR3 avis_emis=" + job.getCounters()
                .findCounter(Mr3Mapper.Counters.REVIEWS_EMITTED).getValue());
        System.out.println("MR3 mois_ecrits=" + job.getCounters()
                .findCounter(Mr3Reducer.Counters.MONTHS_WRITTEN).getValue());
        System.out.println("MR3 classes_incoherentes=" + job.getCounters()
                .findCounter(Mr3Reducer.Counters.INCONSISTENT_CLASSES).getValue());
        System.out.println("MR3 notes_hors_plage=" + job.getCounters()
                .findCounter(Mr3Reducer.Counters.RATING_OUT_OF_RANGE).getValue());
        return ok ? 0 : 1;
    }

    public static void main(String[] args) throws Exception {
        int code = ToolRunner.run(new Configuration(), new Mr3Driver(), args);
        System.exit(code);
    }
}
