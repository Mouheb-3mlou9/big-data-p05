package tn.isima.p05;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import org.junit.Test;

import tn.isima.p05.mr2.Mr2Reducer;

/**
 * Test de référence de la formule TF-IDF (cahier des charges §8.2).
 *
 * Valeurs calculées à la main :
 *   tf_raw = 4, df = 1, N = 3
 *   tf  = 1 + ln(4)        = 2.3862943611
 *   idf = ln((3+1)/(1+1))  = ln(2) = 0.6931471806
 *   tfidf = 2.3862943611 * 0.6931471806 = 1.654053...
 */
public class TfIdfFormulaTest {

    private static final double EPS = 1e-9;

    @Test
    public void termeDistinctifRecoitUnPoidsPositif() {
        double expected = (1.0 + Math.log(4.0)) * Math.log((3.0 + 1.0) / (1.0 + 1.0));
        assertEquals(expected, Mr2Reducer.computeTfIdf(4L, 1L, 3L), EPS);
        assertEquals(1.654053, Mr2Reducer.computeTfIdf(4L, 1L, 3L), 1e-6);
    }

    @Test
    public void termePresentDansTousLesProduitsAUnPoidsFaible() {
        // df = N : idf = ln((N+1)/(N+1)) = 0, donc tfidf = 0 (terme non distinctif)
        assertEquals(0.0, Mr2Reducer.computeTfIdf(50L, 3L, 3L), EPS);
        // Un terme plus rare doit toujours peser plus qu'un terme très commun.
        assertTrue(Mr2Reducer.computeTfIdf(10L, 1L, 10L) > Mr2Reducer.computeTfIdf(10L, 8L, 10L));
    }

    @Test
    public void entreesInvalidesDonnentNaN() {
        assertTrue(Double.isNaN(Mr2Reducer.computeTfIdf(0L, 1L, 3L)));
        assertTrue(Double.isNaN(Mr2Reducer.computeTfIdf(5L, 0L, 3L)));
        assertTrue(Double.isNaN(Mr2Reducer.computeTfIdf(5L, 1L, 0L)));
        // df > N signale un manifeste incohérent : aucun score n'est fabriqué.
        assertTrue(Double.isNaN(Mr2Reducer.computeTfIdf(5L, 4L, 3L)));
    }

    @Test
    public void aucunScoreNonFiniSurUnePlageRealiste() {
        for (long tf = 1; tf <= 1000; tf++) {
            for (long df = 1; df <= 20; df++) {
                double v = Mr2Reducer.computeTfIdf(tf, df, 20L);
                assertTrue("score non fini pour tf=" + tf + " df=" + df, Double.isFinite(v));
                assertTrue("score négatif pour tf=" + tf + " df=" + df, v >= 0.0);
            }
        }
    }
}
