package org.playmore.game.domain.logic.playerservice;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.playmore.api.verticle.DeployVerticleOptions;
import org.playmore.common.util.VertxHolder;
import org.playmore.game.domain.logic.shared.PlayerShardRouter;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class ShutdownFlushesResidualTest {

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
    public void stopFlushesPlayersThatWereNotDeactivated() throws Exception {
        PlayerShardActor shard = new PlayerShardActor(0);
        String deploymentId = await(vertx.deployVerticle(shard, new DeployVerticleOptions()));
        AtomicInteger stops = new AtomicInteger();
        AtomicInteger saves = new AtomicInteger();
        for (long roleId = 1; roleId <= 3; roleId++) {
            long id = roleId;
            PlayerActor actor = new PlayerActor(id) {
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
                    saves.incrementAndGet();
                    return true;
                }
            };
            await(shard.activateActorInstance(actor));
        }
        assertEquals(3, shard.playerCount());
        await(vertx.undeploy(deploymentId));
        assertEquals(3, stops.get());
        assertEquals(3, saves.get());
        assertFalse(PlayerShardActor.mailboxIndexed(1L));
        assertEquals(0, shard.playerCount());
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
