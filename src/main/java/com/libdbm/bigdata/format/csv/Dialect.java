package com.libdbm.bigdata.format.csv;

/**
 * The parts of a CSV dialect a caller fixes for {@link CSVReader#sniff}; a null part is detected.
 *
 * @param delimiter the field separator, one character; null to detect it
 * @param quote     the quote character, one character or empty for none; null to detect it
 * @param escape    the escape character, one character or empty for none; null to detect it
 * @param header    whether the first record names the columns; null to detect it
 */
public record Dialect(String delimiter, String quote, String escape, Boolean header) {

    private static final Dialect NONE = new Dialect(null, null, null, null);

    /**
     * A dialect that fixes nothing, so every part is detected.
     *
     * @return the dialect
     */
    public static Dialect none() {
        return NONE;
    }
}
