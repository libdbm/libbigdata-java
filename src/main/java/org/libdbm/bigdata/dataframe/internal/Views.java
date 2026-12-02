package org.libdbm.bigdata.dataframe.internal;

import org.libdbm.bigdata.dataframe.DataFrame;
import org.libdbm.bigdata.scan.ScanOptions;
import org.libdbm.bigdata.sql.internal.Catalog;

import java.util.function.BiFunction;

/**
 * A frame as the SQL engine registers it: its view and its caps. Both need the frame's plan, which {@link DataFrame}
 * keeps to itself, so it installs them here when it loads.
 */
public final class Views {

    private static volatile BiFunction<DataFrame, ScanOptions, Catalog.Frame> views;

    private Views() {
    }

    /**
     * Install the frame's implementation; called once, from {@link DataFrame}.
     *
     * @param value gives a frame's catalog entry under the caps it is given
     */
    public static void install(final BiFunction<DataFrame, ScanOptions, Catalog.Frame> value) {
        if (views != null) {
            throw new IllegalStateException("Views are already installed");
        }
        views = value;
    }

    /**
     * {@code frame} as a catalog entry read as a view: its logical plan, its sources registered in the catalog the
     * plan is given under keys of their own, and its columns named as {@link DataFrame#columns} names them (through a
     * projection when the plan's names differ). Its caps are the tighter of {@code caps} and those of the readers the
     * frame is built on.
     *
     * @param frame the frame, whose class has loaded and so installed the implementation
     * @param caps  the caps on a result read from the frame: {@link ScanOptions#maxRows} and
     *              {@link ScanOptions#maxBytes}, null for none
     * @return the entry
     */
    public static Catalog.Frame frame(final DataFrame frame, final ScanOptions caps) {
        return views.apply(frame, caps);
    }
}
