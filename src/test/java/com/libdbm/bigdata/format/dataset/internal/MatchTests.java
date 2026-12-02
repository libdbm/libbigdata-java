package com.libdbm.bigdata.format.dataset.internal;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Tests {@link Glob}: each form against paths it matches and paths it does not.
 */
class MatchTests {

    @ParameterizedTest
    @CsvSource({
            "a/b.csv, a/b.csv, true",
            "a/b.csv, a/c.csv, false",
            "a/*.csv, a/b.csv, true",
            "a/*.csv, a/x/b.csv, false",
            "a/?.csv, a/b.csv, true",
            "a/?.csv, a/bc.csv, false",
            "a/?.csv, a//.csv, false",
            "a/**/b.csv, a/b.csv, true",
            "a/**/b.csv, a/x/b.csv, true",
            "a/**/b.csv, a/x/y/z/b.csv, true",
            "a/**/b.csv, a/xb.csv, false",
            "a/**.csv, a/x/y.csv, true",
            "a/**, a/x/y.csv, true",
            "**/*.csv, x/y/z.csv, true",
            "**/*.csv, z.csv, true",
            "**/*.csv, x/y/z.parquet, false",
            "a/k=*/**/*.csv, a/k=1/x/y.csv, true",
            "a/k=*/**/*.csv, a/j=1/x/y.csv, false",
            "*a*a*a*b, aaaaaaaaaaaaaaaaaaaaaaaaaaaaaab, true",
            "*a*a*a*b, aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa, false",
    })
    void testAGlobMatchesWhatItsFormsDescribe(final String glob, final String path, final boolean expected) {
        assertEquals(expected, Glob.of(glob).matches(path), glob + " ~ " + path);
    }
}
