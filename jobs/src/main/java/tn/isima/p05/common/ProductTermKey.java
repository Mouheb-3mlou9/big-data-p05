package tn.isima.p05.common;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.Objects;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.WritableComparable;

/**
 * Clé composite de MR1 : (parent_asin, term).
 *
 * Pourquoi une clé composite ? Le shuffle de Hadoop regroupe les enregistrements
 * par clé. Ici la clé doit être le COUPLE produit + terme, sinon on compterait un
 * terme globalement au lieu de le compter par produit.
 */
public class ProductTermKey implements WritableComparable<ProductTermKey> {

    private final Text product = new Text();
    private final Text term = new Text();

    public ProductTermKey() {
    }

    public ProductTermKey(String product, String term) {
        set(product, term);
    }

    public void set(String product, String term) {
        this.product.set(product);
        this.term.set(term);
    }

    public String getProduct() {
        return product.toString();
    }

    public String getTerm() {
        return term.toString();
    }

    @Override
    public void write(DataOutput out) throws IOException {
        product.write(out);
        term.write(out);
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        product.readFields(in);
        term.readFields(in);
    }

    @Override
    public int compareTo(ProductTermKey other) {
        int c = product.compareTo(other.product);
        if (c != 0) {
            return c;
        }
        return term.compareTo(other.term);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof ProductTermKey)) {
            return false;
        }
        ProductTermKey that = (ProductTermKey) o;
        return product.equals(that.product) && term.equals(that.term);
    }

    @Override
    public int hashCode() {
        return Objects.hash(product, term);
    }

    @Override
    public String toString() {
        return product + "\t" + term;
    }
}
