package com.libdbm.bigdata.core;

import java.util.function.Consumer;
import java.util.function.Function;

/**
 * A successful {@link Result} holding {@code value}. Equal to another {@link Ok} with an equal value.
 *
 * @param value the value
 * @param <T>   the value type
 * @param <E>   the error type
 */
public record Ok<T, E>(T value) implements Result<T, E> {

    @Override
    public <U> Result<U, E> cast() {
        throw new IllegalStateException("Ok cannot be cast to a failure: " + this);
    }

    @Override
    public boolean ok() {
        return true;
    }

    @Override
    public <U> Result<U, E> map(final Function<? super T, ? extends U> transform) {
        return new Ok<>(transform.apply(value));
    }

    @Override
    public <U> Result<U, E> then(final Function<? super T, Result<U, E>> next) {
        return next.apply(value);
    }

    @Override
    public T or(final T fallback) {
        return value;
    }

    @Override
    public T orElse(final Function<? super E, ? extends T> fallback) {
        return value;
    }

    @Override
    public Result<T, E> peek(final Consumer<? super T> action) {
        action.accept(value);
        return this;
    }

    @Override
    public E error() {
        throw new IllegalStateException("Ok has no error: " + this);
    }

    @Override
    public String toString() {
        return "Ok(" + value + ")";
    }
}
