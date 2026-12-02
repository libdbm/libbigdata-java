package org.libdbm.bigdata.core;

import java.util.function.Consumer;
import java.util.function.Function;

/**
 * A failed {@link Result} holding {@code error}. Equal to another {@link Err} with an equal error.
 *
 * @param error the error
 * @param <T>   the value type
 * @param <E>   the error type
 */
public record Err<T, E>(E error) implements Result<T, E> {

    @Override
    @SuppressWarnings("unchecked")
    public <U> Result<U, E> cast() {
        return (Result<U, E>) this;
    }

    @Override
    public boolean ok() {
        return false;
    }

    @Override
    public <U> Result<U, E> map(final Function<? super T, ? extends U> transform) {
        return cast();
    }

    @Override
    public <U> Result<U, E> then(final Function<? super T, Result<U, E>> next) {
        return cast();
    }

    @Override
    public T or(final T fallback) {
        return fallback;
    }

    @Override
    public T orElse(final Function<? super E, ? extends T> fallback) {
        return fallback.apply(error);
    }

    @Override
    public Result<T, E> peek(final Consumer<? super T> action) {
        return this;
    }

    @Override
    public T value() {
        throw new IllegalStateException("Err has no value: " + this);
    }

    @Override
    public String toString() {
        return "Err(" + error + ")";
    }
}
