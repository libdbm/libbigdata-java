package com.libdbm.bigdata.core.internal;

import java.time.Duration;

/**
 * A caller's duration as nanoseconds, saturated: a timeout past {@link #LONGEST} (about 146 years, as
 * {@code Duration.ofSeconds(Long.MAX_VALUE)} is often given for "forever") waits that long instead of overflowing, and
 * {@code System.nanoTime() + nanos} compared by subtraction stays correct.
 */
public final class Durations {

    /**
     * The longest wait, in nanoseconds: half the range, so a deadline from now never wraps past a comparison.
     */
    public static final long LONGEST = Long.MAX_VALUE / 2;

    private Durations() {
    }

    /**
     * {@code duration} in nanoseconds, at most {@link #LONGEST}.
     *
     * @param duration the duration, zero or more
     * @return its nanoseconds, saturated
     */
    public static long nanos(final Duration duration) {
        return duration.compareTo(Duration.ofNanos(LONGEST)) > 0 ? LONGEST : duration.toNanos();
    }
}
