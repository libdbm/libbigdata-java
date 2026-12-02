package org.libdbm.bigdata.format.parquet.internal.thrift;

/**
 * The compact protocol's wire type codes, and the code for each {@link TType}.
 */
final class Compact {

    static final int TRUE = 1;
    static final int FALSE = 2;
    static final int BYTE = 3;
    static final int I16 = 4;
    static final int I32 = 5;
    static final int I64 = 6;
    static final int DOUBLE = 7;
    static final int BINARY = 8;
    static final int LIST = 9;
    static final int SET = 10;
    static final int MAP = 11;
    static final int STRUCT = 12;

    private Compact() {
    }

    /**
     * The wire code of {@code type}; a boolean's is {@link #TRUE}.
     */
    static int code(final int type) {
        return switch (type) {
            case TType.BOOL -> TRUE;
            case TType.BYTE -> BYTE;
            case TType.I16 -> I16;
            case TType.I32 -> I32;
            case TType.I64 -> I64;
            case TType.DOUBLE -> DOUBLE;
            case TType.STRING -> BINARY;
            case TType.LIST -> LIST;
            case TType.SET -> SET;
            case TType.MAP -> MAP;
            case TType.STRUCT -> STRUCT;
            default -> throw new IllegalArgumentException("No compact type for " + type);
        };
    }
}
