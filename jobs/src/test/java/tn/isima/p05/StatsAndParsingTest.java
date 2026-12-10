package tn.isima.p05;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import org.junit.Test;

import tn.isima.p05.common.StatsWritable;
import tn.isima.p05.common.Tsv;

/**
 * Tests de référence : agrégation MR3 et règles de validation des champs.
 * Ces tests ne lancent pas Hadoop, ils verrouillent les calculs « métier ».
 */
public class StatsAndParsingTest {

    @Test
    public void classesDeNotesEtMoyenne() {
        StatsWritable s = new StatsWritable();
        // 1, 2 -> low ; 3 -> neutral ; 4, 5 -> high
        int[] ratings = {1, 2, 3, 4, 5};
        for (int r : ratings) {
            s.addRating(r);
        }
        assertEquals(5L, s.getN());
        assertEquals(15L, s.getRatingSum());
        assertEquals(3.0, s.average(), 1e-9);
        assertEquals(2L, s.getLow());
        assertEquals(1L, s.getNeutral());
        assertEquals(2L, s.getHigh());
        assertEquals(s.getN(), s.getLow() + s.getNeutral() + s.getHigh());
    }

    @Test
    public void combinerAssociatifEtCommutatif() {
        StatsWritable a = new StatsWritable();
        a.addRating(5);
        a.addRating(1);
        StatsWritable b = new StatsWritable();
        b.addRating(3);
        b.addRating(4);
        b.addRating(2);

        StatsWritable ab = new StatsWritable();
        ab.add(a);
        ab.add(b);
        StatsWritable ba = new StatsWritable();
        ba.add(b);
        ba.add(a);

        assertEquals(ab.getN(), ba.getN());
        assertEquals(ab.getRatingSum(), ba.getRatingSum());
        assertEquals(3.0, ab.average(), 1e-9);
        assertEquals(3.0, ba.average(), 1e-9);
    }

    @Test
    public void moyenneJamaisHorsBornes() {
        StatsWritable s = new StatsWritable();
        for (int i = 0; i < 100; i++) {
            s.addRating(1 + (i % 5));
        }
        assertTrue(s.average() >= 1.0 && s.average() <= 5.0);
    }

    @Test
    public void validationMois() {
        assertTrue(Tsv.isValidMonth("2023-02"));
        assertTrue(Tsv.isValidMonth("2018-12"));
        assertFalse(Tsv.isValidMonth("2023-13"));
        assertFalse(Tsv.isValidMonth("2023-00"));
        assertFalse(Tsv.isValidMonth("23-02"));
        assertFalse(Tsv.isValidMonth("2023-2"));
        assertFalse(Tsv.isValidMonth(""));
    }

    @Test
    public void validationNotes() {
        assertEquals(1, Tsv.parseRating("1"));
        assertEquals(5, Tsv.parseRating("5"));
        assertEquals(-1, Tsv.parseRating("0"));
        assertEquals(-1, Tsv.parseRating("6"));
        assertEquals(-1, Tsv.parseRating("abc"));
        assertEquals(-1, Tsv.parseRating(""));
    }

    @Test
    public void validationProduit() {
        assertTrue(Tsv.isValidProductId("B08XYZ1234"));
        assertFalse(Tsv.isValidProductId(""));
        assertFalse(Tsv.isValidProductId("   "));
        assertFalse(Tsv.isValidProductId("B08 XYZ"));
    }
}
