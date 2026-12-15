package org.playmore.game.domain.logic.playerservice;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.impl.ContextInternal;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.playmore.api.verticle.ActorContext;
import org.playmore.api.verticle.DeployVerticleOptions;
import org.playmore.common.util.VertxHolder;
import org.playmore.game.domain.logic.shared.PlayerShardRouter;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class DuplicateActivationRetiresOldTest {

    private Vertx vertx;

    @Before
    public void setUp() {
        PlayerShardRouter.configureForTest(1);
        vertx = Vertx.vertx();
        VertxHolder.init(vertx);
    }

    @After
    public void tearDown() throws Exception {
        PlayerShardRouter.resetForTest();
        if (vertx != null) {
            CountDownLatch latch = new CountDownLatch(1);
            vertx.close().onComplete(ar -> latch.countDown());
            latch.await(5, TimeUnit.SECONDS);
        }
    }

    @Test
    @SuppressWarnings("deprecation")
    public void secondActivationStopsThePreviousActor() throws Exception {
        PlayerShardActor shard = new PlayerShardActor(0);
        await(vertx.deployVerticle(shard, new DeployVerticleOptions()));
        long roleId = 7L;
        AtomicInteger stops = new AtomicInteger();
        PlayerActor first = new PlayerActor(roleId) {
            @Override
            public void onStart() {
            }

            @Override
            public void onStop() {
                stops.incrementAndGet();
                super.onStop();
            }

            @Override
            public boolean saveNow() {
                return true;
            }
        };
        await(shard.activateActorInstance(first));
        ContextInternal oldCtx = first.ctx();

        PlayerActor second = new PlayerActor(roleId) {
            @Override
            public void onStart() {
            }

            @Override
            public boolean saveNow() {
                return true;
            }
        };
        await(shard.activateActorInstance(second));
        assertEquals(1, stops.get());
        assertEquals(1, shard.playerCount());

        CountDownLatch read = new CountDownLatch(1);
        AtomicReference<Object> seen = new AtomicReference<>("unset");
        oldCtx.runOnContext(v -> {
            seen.set(ActorContext.current());
            read.countDown();
        });
        assertTrue(read.await(5, TimeUnit.SECONDS));
        assertNull(seen.get());
    }

    private static <T> T await(Future<T> future) throws Exception {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<T> result = new AtomicReference<>();
        AtomicReference<Throwable> error = new AtomicReference<>();
        future.onComplete(ar -> {
            if (ar.succeeded()) {
                result.set(ar.result());
            } else {
                error.set(ar.cause());
            }
            latch.countDown();
        });
        assertTrue(latch.await(10, TimeUnit.SECONDS));
        if (error.get() != null) {
            throw new AssertionError(error.get());
        }
        return result.get();
    }
}
