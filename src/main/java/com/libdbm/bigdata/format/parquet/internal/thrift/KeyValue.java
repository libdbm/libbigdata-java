package com.libdbm.bigdata.format.parquet.internal.thrift;

/**
 * An entry of key-value metadata.
 *
 * @param key   the key ("" when a file omits it)
 * @param value the value, or null
 */
public record KeyValue(String key, String value) implements Struct {

    /**
     * Read the struct.
     *
     * @param reader the reader
     * @return the entry
     */
    public static KeyValue read(final CompactReader reader) {
        var key = "";
        String value = null;
        reader.begin();
        for (var field = reader.field(); field.type() != TType.STOP; field = reader.field()) {
            switch (field.id()) {
                case 1 -> key = reader.string();
                case 2 -> value = reader.string();
                default -> reader.skip(field.type());
            }
        }
        reader.end();
        return new KeyValue(key, value);
    }

    @Override
    public void fields(final CompactWriter writer) {
        writer.string(1, key);
        writer.string(2, value);
    }
}
