package com.libdbm.bigdata.sql;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The one state a caller and the worker running its statement both move: each move succeeds for one side only.
 */
class HandoffTests {

    @Test
    void testACallerThatGaveUpFirstStopsTheDecision() {
        final var handoff = new Handoff();
        assertTrue(handoff.abandon());
        assertFalse(handoff.decide());
        assertFalse(handoff.finish());
        assertTrue(handoff.abandoned());
    }

    @Test
    void testADecisionStartedFirstCannotBeAbandoned() {
        final var handoff = new Handoff();
        assertTrue(handoff.decide());
        assertFalse(handoff.abandon());
        assertTrue(handoff.deciding());
        assertTrue(handoff.finish());
        assertFalse(handoff.expire());
        assertFalse(handoff.abandoned());
    }

    @Test
    void testADecisionPastItsGraceIsExpired() {
        final var handoff = new Handoff();
        assertTrue(handoff.decide());
        assertTrue(handoff.expire());
        assertFalse(handoff.finish());
        assertTrue(handoff.abandoned());
    }

    @Test
    void testAFinishedWorkerIsNeitherAbandonedNorExpired() {
        final var handoff = new Handoff();
        assertTrue(handoff.finish());
        assertFalse(handoff.abandon());
        assertFalse(handoff.decide());
        assertFalse(handoff.expire());
    }
}
