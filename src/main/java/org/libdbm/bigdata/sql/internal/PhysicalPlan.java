package org.libdbm.bigdata.sql.internal;

import org.libdbm.bigdata.core.Schema;
import org.libdbm.bigdata.core.internal.Profile;

import java.util.OptionalLong;

/**
 * An executable node of a physical plan.
 */
public interface PhysicalPlan {

    /**
     * The schema this plan produces.
     *
     * @return the schema of every batch its operator yields
     */
    Schema schema();

    /**
     * Start this plan.
     *
     * @return a new operator over the plan's rows, which the caller must close
     */
    Operator execute();

    /**
     * The estimated number of rows, for planning.
     *
     * @return the estimate, or empty when the plan cannot tell
     */
    OptionalLong estimate();

    /**
     * What is known of output {@code column}'s values without reading them: a scan's from its table or
     * metadata, an operator's from its input's, its distinct count at most its estimated rows. Nothing by default.
     *
     * @param column the column's index in {@link #schema}
     * @return the profile
     */
    default Profile profile(final int column) {
        return Profile.NONE;
    }
}
