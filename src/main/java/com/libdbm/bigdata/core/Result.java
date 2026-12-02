package com.libdbm.bigdata.core;

import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * The outcome of an operation that can fail in an expected way: {@link Ok} with a value, or {@link Err} with an
 * error (in this library, an {@link ErrorDetails}). Every fallible method returns a {@code Result<T, ErrorDetails>}
 * for outcomes such as a parse error, a denied path or a commit conflict; only programming errors throw.
 *
 * <p>It is sealed, so a {@code switch} over it must handle both cases:
 *
 * <pre>{@code
 * switch (engine.execute(query)) {
 *   case Ok(var value) -> System.out.println(value);
 *   case Err(var error) -> System.out.println(error.kind() + ": " + error.message());
 * }
 * }</pre>
 *
 * @param <T> the value type
 * @param <E> the error type
 */
public sealed interface Result<T, E> permits Ok, Err {

    /**
     * A successful result holding {@code value}.
     *
     * @param <T>   the value type
     * @param <E>   the error type
     * @param value the Ok value; may be null, as for a {@code Result<Void, E>}
     * @return an {@link Ok} holding {@code value}
     */
    static <T, E> Result<T, E> ok(final T value) {
        return new Ok<>(value);
    }

    /**
     * A failed result holding {@code error}.
     *
     * @param <T>   the value type the result would have held
     * @param <E>   the error type
     * @param error the error the {@link Err} carries
     * @return an {@link Err} holding {@code error}
     */
    static <T, E> Result<T, E> err(final E error) {
        return new Err<>(error);
    }

    /**
     * A failed result of {@code kind} described by {@code message}.
     *
     * @param <T>     the value type the result would have held
     * @param kind    the category of failure the {@link ErrorDetails} carries
     * @param message a human-readable reason for the failure
     * @return an {@link Err} of {@code kind} with no cause
     */
    static <T> Result<T, ErrorDetails> fail(final Kind kind, final String message) {
        return new Err<>(new ErrorDetails(kind, message, null));
    }

    /**
     * A failed result of {@code kind} described by {@code message}, caused by {@code cause}.
     *
     * @param <T>     the value type the result would have held
     * @param kind    the category of failure the {@link ErrorDetails} carries
     * @param message a human-readable reason for the failure
     * @param cause   the underlying cause, typically a converted exception, or null
     * @return an {@link Err} of {@code kind} carrying {@code cause}
     */
    static <T> Result<T, ErrorDetails> fail(final Kind kind, final String message, final Object cause) {
        return new Err<>(new ErrorDetails(kind, message, cause));
    }

    /**
     * Run each step in turn and stop at the first {@link Err}; the {@link Ok} of the last step otherwise. For
     * sequencing side effects that each return {@code Result<?, E>}.
     *
     * @param <E>   the error type every step shares
     * @param steps the steps, run in order; those after the first {@link Err} are not run
     * @return an {@link Ok} of null when every step succeeds, or the first step's {@link Err}
     */
    @SafeVarargs
    static <E> Result<Void, E> all(final Supplier<? extends Result<?, E>>... steps) {
        for (final var step : steps) {
            if (step.get() instanceof Err<?, E>(var error)) {
                return new Err<>(error);
            }
        }
        return new Ok<>(null);
    }

    /**
     * This {@link Err} as a result of any value type: how a caller propagates a failure it does not handle, as in
     * {@code if (!(result instanceof Ok<T, E>(var value))) return result.cast();}. Throws
     * {@link IllegalStateException} for an {@link Ok}.
     *
     * @param <U> the value type of the returned result
     * @return an {@link Err} holding this result's error
     */
    <U> Result<U, E> cast();

    /**
     * Whether this is an {@link Ok}.
     *
     * @return true for an {@link Ok}, false for an {@link Err}
     */
    boolean ok();

    /**
     * This result with {@code transform} applied to an {@link Ok} value; an {@link Err} passes through.
     *
     * @param <U>       the value type after the transform
     * @param transform the function applied to the Ok value; not called for an {@link Err}
     * @return an {@link Ok} of the transformed value, or this result's {@link Err}
     */
    <U> Result<U, E> map(Function<? super T, ? extends U> transform);

    /**
     * This result's value fed to {@code next}; an {@link Err} passes through without calling it.
     *
     * @param <U>  the value type of the result {@code next} returns
     * @param next the fallible step to run on the Ok value
     * @return the result of {@code next}, or this result's {@link Err}
     */
    <U> Result<U, E> then(Function<? super T, Result<U, E>> next);

    /**
     * The {@link Ok} value, or {@code fallback} for an {@link Err}.
     *
     * @param fallback the value returned for an {@link Err}; may be null
     * @return the Ok value, or {@code fallback}
     */
    T or(T fallback);

    /**
     * The {@link Ok} value, or the value {@code fallback} computes for an {@link Err}.
     *
     * @param fallback the function from the error to a replacement value; not called for an {@link Ok}
     * @return the Ok value, or what {@code fallback} returns for the error
     */
    T orElse(Function<? super E, ? extends T> fallback);

    /**
     * Run {@code action} on an {@link Ok} value; return this result unchanged.
     *
     * @param action the side effect run on the Ok value; not called for an {@link Err}
     * @return this result
     */
    Result<T, E> peek(Consumer<? super T> action);

    /**
     * The {@link Ok} value. Throws {@link IllegalStateException} for an {@link Err}: only for tests and for code that
     * has already established the result is {@link Ok}.
     *
     * @return the Ok value
     */
    T value();

    /**
     * The {@link Err} error. Throws {@link IllegalStateException} for an {@link Ok}: only for tests and for code that
     * has already established the result is {@link Err}.
     *
     * @return the error the {@link Err} holds
     */
    E error();
}
