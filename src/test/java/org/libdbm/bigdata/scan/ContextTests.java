package org.libdbm.bigdata.scan;

import org.junit.jupiter.api.Test;

import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Tests {@link Context}, the typed bag that carries format-specific arguments through the neutral layer.
 */
class ContextTests {

    @Test
    void testFindReturnsAValueByItsClass() {
        final var context = Context.of(new Backend("b"), new Fixed("c"));
        assertEquals(Optional.of(new Backend("b")), context.find(Backend.class));
        assertEquals(Optional.of(new Fixed("c")), context.find(Fixed.class));
    }

    @Test
    void testFindReturnsAValueByATypeItImplements() {
        final var context = Context.of(new Fixed("c"));
        assertEquals("c", context.find(Catalog.class).orElseThrow().name());
    }

    @Test
    void testFindIsEmptyForAnAbsentType() {
        assertEquals(Optional.empty(), Context.empty().find(Backend.class));
        assertEquals(Optional.empty(), Context.of(new Fixed("c")).find(Backend.class));
    }

    @Test
    void testWithReturnsANewContextAndLeavesTheOriginal() {
        final var original = Context.of(new Backend("one"));
        final var changed = original.with(new Backend("two")).with(new Fixed("c"));
        assertEquals(Optional.of(new Backend("one")), original.find(Backend.class));
        assertEquals(Optional.empty(), original.find(Fixed.class));
        assertEquals(Optional.of(new Backend("two")), changed.find(Backend.class));
        assertEquals(Optional.of(new Fixed("c")), changed.find(Fixed.class));
    }

    @Test
    void testAnExactClassIsPreferredToAnEarlierSubclass() {
        final var derived = new Derived();
        final var base = new Base();
        final var context = Context.of(derived, base);
        assertEquals(Optional.of(base), context.find(Base.class));
        assertEquals(Optional.of(derived), context.find(Derived.class));
        assertEquals(Optional.of(derived), Context.of(derived).find(Base.class));
    }

    @Test
    void testANullValueIsAPreconditionFailure() {
        assertThrows(NullPointerException.class, () -> Context.of((Object) null));
        assertThrows(NullPointerException.class, () -> Context.empty().with(null));
        assertThrows(NullPointerException.class, () -> Context.empty().find(null));
    }

    private interface Catalog {
        String name();
    }

    private record Fixed(String name) implements Catalog {
    }

    private record Backend(String name) {
    }

    private static class Base {
    }

    private static final class Derived extends Base {
    }
}
