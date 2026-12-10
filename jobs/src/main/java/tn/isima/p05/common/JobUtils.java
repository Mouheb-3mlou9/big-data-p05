package tn.isima.p05.common;

import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;

/**
 * Garde-fous communs aux trois drivers.
 * Un job ne doit JAMAIS écraser silencieusement une sortie existante
 * (cahier des charges §8.4).
 */
public final class JobUtils {

    private JobUtils() {
    }

    public static void requireOutputAbsent(Configuration conf, String outputPath) throws IOException {
        Path out = new Path(outputPath);
        FileSystem fs = out.getFileSystem(conf);
        if (fs.exists(out)) {
            throw new IOException("Sortie déjà présente, exécution refusée (pas d'écrasement silencieux) : " + outputPath);
        }
    }

    public static void requireInputsPresent(Configuration conf, String... inputPaths) throws IOException {
        for (String p : inputPaths) {
            Path in = new Path(p);
            FileSystem fs = in.getFileSystem(conf);
            if (!fs.exists(in)) {
                throw new IOException("Entrée absente : " + p);
            }
        }
    }
}
