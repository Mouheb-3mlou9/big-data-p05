package tn.isima.p05.common;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

import org.apache.hadoop.io.Writable;

/**
 * Agrégat de MR3 : (nombre d'avis, somme des notes, low, neutral, high).
 *
 * Le Combiner additionne ces compteurs localement, ce qui réduit fortement le
 * volume envoyé au shuffle. On n'additionne jamais des moyennes : on additionne
 * la somme des notes et l'effectif, la moyenne n'est calculée qu'à la fin.
 */
public class StatsWritable implements Writable {

    private long n = 0L;
    private long ratingSum = 0L;
    private long low = 0L;
    private long neutral = 0L;
    private long high = 0L;

    public StatsWritable() {
    }

    public StatsWritable(long n, long ratingSum, long low, long neutral, long high) {
        this.n = n;
        this.ratingSum = ratingSum;
        this.low = low;
        this.neutral = neutral;
        this.high = high;
    }

    /** Remet tous les compteurs à zéro (réutilisation d'un seul objet côté Mapper). */
    public void reset() {
        this.n = 0L;
        this.ratingSum = 0L;
        this.low = 0L;
        this.neutral = 0L;
        this.high = 0L;
    }

    /** Ajoute un avis de note {@code rating} (1..5). */
    public void addRating(int rating) {
        this.n += 1L;
        this.ratingSum += rating;
        if (rating <= 2) {
            this.low += 1L;
        } else if (rating == 3) {
            this.neutral += 1L;
        } else {
            this.high += 1L;
        }
    }

    /** Fusion associative et commutative utilisée par le Combiner et le Reducer. */
    public void add(StatsWritable other) {
        this.n += other.n;
        this.ratingSum += other.ratingSum;
        this.low += other.low;
        this.neutral += other.neutral;
        this.high += other.high;
    }

    public long getN() {
        return n;
    }

    public long getRatingSum() {
        return ratingSum;
    }

    public long getLow() {
        return low;
    }

    public long getNeutral() {
        return neutral;
    }

    public long getHigh() {
        return high;
    }

    /** Moyenne des notes, ou NaN si aucun avis (cas qui doit être refusé en sortie). */
    public double average() {
        return n == 0 ? Double.NaN : (double) ratingSum / (double) n;
    }

    @Override
    public void write(DataOutput out) throws IOException {
        out.writeLong(n);
        out.writeLong(ratingSum);
        out.writeLong(low);
        out.writeLong(neutral);
        out.writeLong(high);
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        n = in.readLong();
        ratingSum = in.readLong();
        low = in.readLong();
        neutral = in.readLong();
        high = in.readLong();
    }

    @Override
    public String toString() {
        return n + "," + ratingSum + "," + low + "," + neutral + "," + high;
    }
}
