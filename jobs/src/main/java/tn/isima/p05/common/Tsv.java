package tn.isima.p05.common;

/**
 * Petits utilitaires de parsing TSV, partagés par les trois jobs.
 * Aucune dépendance à Hadoop : ces méthodes sont testables en JUnit pur.
 */
public final class Tsv {

    public static final int SILVER_TOKENS_COLUMNS = 6;

    private Tsv() {
    }

    /** Découpe sur les tabulations en conservant les colonnes vides. */
    public static String[] split(String line) {
        return line.split("\t", -1);
    }

    /** Entier positif strict, ou -1 si la valeur est absente / invalide. */
    public static long parsePositiveLong(String value) {
        try {
            long v = Long.parseLong(value.trim());
            return v > 0 ? v : -1L;
        } catch (NumberFormatException e) {
            return -1L;
        }
    }

    /** Note 1..5, ou -1 si la valeur est hors plage. */
    public static int parseRating(String value) {
        try {
            int v = Integer.parseInt(value.trim());
            return (v >= 1 && v <= 5) ? v : -1;
        } catch (NumberFormatException e) {
            return -1;
        }
    }

    /** Format de mois attendu : YYYY-MM avec un mois 01..12. */
    public static boolean isValidMonth(String month) {
        if (month == null || month.length() != 7 || month.charAt(4) != '-') {
            return false;
        }
        try {
            int year = Integer.parseInt(month.substring(0, 4));
            int m = Integer.parseInt(month.substring(5, 7));
            return year >= 1995 && year <= 2100 && m >= 1 && m <= 12;
        } catch (NumberFormatException e) {
            return false;
        }
    }

    /** Vrai si l'identifiant produit est exploitable (non vide, sans espace). */
    public static boolean isValidProductId(String product) {
        if (product == null) {
            return false;
        }
        String p = product.trim();
        if (p.isEmpty() || p.length() > 64) {
            return false;
        }
        for (int i = 0; i < p.length(); i++) {
            char c = p.charAt(i);
            if (Character.isWhitespace(c) || c == '\t') {
                return false;
            }
        }
        return true;
    }
}
