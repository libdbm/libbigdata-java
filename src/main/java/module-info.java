/**
 * libbigdata: a DataFrame API and an in-memory SQL engine with readers and writers for the common columnar and table
 * formats. Packages named {@code internal} are shared between the library's packages and are not exported, nor are
 * the command-line tool's ({@code org.libdbm.bigdata.cli}).
 */
module org.libdbm.bigdata {
    requires org.slf4j;
    requires com.libdbm.compress;
    requires java.net.http;
    requires java.xml;
    // The CLI's argument parser, needed only to run org.libdbm.bigdata.cli.Main.
    requires static info.picocli;

    exports org.libdbm.bigdata.core;
    exports org.libdbm.bigdata.dataframe;
    exports org.libdbm.bigdata.format.arrow;
    exports org.libdbm.bigdata.format.avro;
    exports org.libdbm.bigdata.format.csv;
    exports org.libdbm.bigdata.format.dataset;
    exports org.libdbm.bigdata.format.delta;
    exports org.libdbm.bigdata.format.iceberg;
    exports org.libdbm.bigdata.format.json;
    exports org.libdbm.bigdata.format.parquet;
    exports org.libdbm.bigdata.scan;
    exports org.libdbm.bigdata.sql;
    exports org.libdbm.bigdata.sql.parser;
    exports org.libdbm.bigdata.storage;
    exports org.libdbm.bigdata.storage.s3;

    uses org.libdbm.bigdata.scan.Format;

    provides org.libdbm.bigdata.scan.Format with org.libdbm.bigdata.format.arrow.ArrowFormat,
            org.libdbm.bigdata.format.avro.AvroFormat,
            org.libdbm.bigdata.format.csv.CSVFormat, org.libdbm.bigdata.format.delta.DeltaFormat,
            org.libdbm.bigdata.format.iceberg.IcebergFormat,
            org.libdbm.bigdata.format.json.JSONFormat,
            org.libdbm.bigdata.format.parquet.ParquetFormat;
}
