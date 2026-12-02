package com.libdbm.bigdata.core.internal;

/**
 * A dictionary encoding of a string column: a code per row, the same for rows holding equal values (all nulls share
 * one), numbered by first appearance.
 *
 * @param codes  the code of each row
 * @param firsts the first row holding each code
 */
public record Codes(int[] codes, int[] firsts) {
}
