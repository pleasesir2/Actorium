package org.playmore.api.util;

import org.junit.After;
import org.junit.Test;
import org.playmore.api.verticle.eventbus.EventBusShardRegistry;
import org.playmore.api.verticle.eventbus.event.impl.EventBusEntry;
import org.playmore.api.verticle.eventbus.event.impl.PlayerEvent;

import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class PublishToShardedDomainThrowsTest {

    @After
    public void tearDown() {
        EventBusShardRegistry.unregister(EventBusEntry.PLAYER_INTERNAL_EVENT);
    }

    @Test
    public void publishToShardedPlayerDomainThrows() {
        EventBusShardRegistry.register(EventBusEntry.PLAYER_INTERNAL_EVENT, id -> "0");
        try {
            VertxUtil.publishEvent(PlayerEvent.ROLE_CONFIG_RELOAD, "v");
            fail("分片域 publish 必须失败");
        } catch (IllegalStateException expected) {
            assertTrue(expected.getMessage(), expected.getMessage().contains("broadcastToOnline"));
        }
    }
}
