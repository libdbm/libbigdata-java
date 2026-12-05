package com.libdbm.bigdata.core.internal;

/**
 * This library's version, as {@code pom.xml} has it. Parquet's {@code created_by} and
 * {@code writer.version} name it; a test keeps the two in step.
 */
public final class Version {

    /**
     * The version, the project version of {@code pom.xml}.
     */
    public static final String VALUE = "1.0.4";

    private Version() {
    }
}
