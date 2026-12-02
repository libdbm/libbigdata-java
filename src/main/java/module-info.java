/**
 * libbigdata: a DataFrame API and an in-memory SQL engine with readers and writers for the common columnar and table
 * formats. Packages named {@code internal} are shared between the library's packages and are not exported, nor are
 * the command-line tool's ({@code com.libdbm.bigdata.cli}).
 */
module com.libdbm.bigdata {
    requires org.slf4j;
    requires com.libdbm.compress;
    requires java.net.http;
    requires java.xml;
    // The CLI's argument parser, needed only to run com.libdbm.bigdata.cli.Main.
    requires static info.picocli;

    exports com.libdbm.bigdata.core;
    exports com.libdbm.bigdata.dataframe;
    exports com.libdbm.bigdata.format.arrow;
    exports com.libdbm.bigdata.format.avro;
    exports com.libdbm.bigdata.format.csv;
    exports com.libdbm.bigdata.format.dataset;
    exports com.libdbm.bigdata.format.delta;
    exports com.libdbm.bigdata.format.iceberg;
    exports com.libdbm.bigdata.format.json;
    exports com.libdbm.bigdata.format.parquet;
    exports com.libdbm.bigdata.scan;
    exports com.libdbm.bigdata.sql;
    exports com.libdbm.bigdata.sql.parser;
    exports com.libdbm.bigdata.storage;
    exports com.libdbm.bigdata.storage.s3;

    uses com.libdbm.bigdata.scan.Format;

    provides com.libdbm.bigdata.scan.Format with com.libdbm.bigdata.format.arrow.ArrowFormat,
            com.libdbm.bigdata.format.avro.AvroFormat,
            com.libdbm.bigdata.format.csv.CSVFormat, com.libdbm.bigdata.format.delta.DeltaFormat,
            com.libdbm.bigdata.format.iceberg.IcebergFormat,
            com.libdbm.bigdata.format.json.JSONFormat,
            com.libdbm.bigdata.format.parquet.ParquetFormat;
}
