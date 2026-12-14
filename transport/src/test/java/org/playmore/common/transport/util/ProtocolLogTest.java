package org.playmore.common.transport.util;

import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class ProtocolLogTest {

    @Test
    public void lazyRendersWhenFormatted() {
        int[] calls = {0};
        Object lazy = ProtocolLog.lazy(() -> {
            calls[0]++;
            return "body";
        });
        assertEquals(0, calls[0]);
        assertEquals("body", lazy.toString());
        assertEquals("body", lazy.toString());
        assertEquals(1, calls[0]);
    }

    @Test
    public void lazyKeepsFormattingFailureOffTheCaller() {
        Object lazy = ProtocolLog.lazy(() -> {
            throw new IllegalStateException("boom");
        });
        assertTrue(lazy.toString().contains("boom"));
    }
}
