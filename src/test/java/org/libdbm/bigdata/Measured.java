package org.libdbm.bigdata;

import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.InvocationInterceptor;
import org.junit.jupiter.api.extension.ReflectiveInvocationContext;
import org.libdbm.bigdata.core.internal.Counters;

import java.lang.reflect.Method;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Runs each test of a class it extends as a measured run, with counters of its own ({@link Counters#measure}), so tests
 * that read the counters as deltas count apart from any other test run at the same time. A test reads them through
 * {@link Counters#current}.
 */
public final class Measured implements InvocationInterceptor {

    /**
     * {@code invocation} run inside a measurement, its failure thrown as it was.
     */
    private static void measure(final Invocation<Void> invocation) throws Throwable {
        final var failure = new AtomicReference<Throwable>();
        new Counters().measure(() -> {
            try {
                invocation.proceed();
            } catch (final Throwable error) {
                failure.set(error);
            }
            return null;
        });
        if (failure.get() != null) {
            throw failure.get();
        }
    }

    @Override
    public void interceptTestMethod(final Invocation<Void> invocation,
                                    final ReflectiveInvocationContext<Method> invocationContext, final ExtensionContext extensionContext)
            throws Throwable {
        measure(invocation);
    }

    @Override
    public void interceptTestTemplateMethod(final Invocation<Void> invocation,
                                            final ReflectiveInvocationContext<Method> invocationContext, final ExtensionContext extensionContext)
            throws Throwable {
        measure(invocation);
    }
}
