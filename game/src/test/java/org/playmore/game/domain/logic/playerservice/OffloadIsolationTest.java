package org.playmore.game.domain.logic.playerservice;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.playmore.api.util.VertxUtil;
import org.playmore.api.verticle.DeployVerticleOptions;
import org.playmore.api.verticle.PlayerCompute;
import org.playmore.api.verticle.codec.InJvmMessageCodec;
import org.playmore.api.verticle.eventbus.event.impl.PlayerEvent;
import org.playmore.common.internal.proto.PbActivateContext;
import org.playmore.common.util.VertxHolder;
import org.playmore.game.domain.logic.shared.PlayerShardRouter;

import java.util.Arrays;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class OffloadIsolationTest {

    private Vertx vertx;

    @Before
    public void setUp() {
        PlayerShardRouter.configureForTest(4);
        vertx = Vertx.vertx();
        VertxHolder.init(vertx);
        vertx.eventBus().registerCodec(new InJvmMessageCodec());
        PlayerActor$$SubscribeDispatcher.setPlayerLogicService(new PlayerLogicService());
    }

    @After
    public void tearDown() throws Exception {
        PlayerShardRouter.resetForTest();
        PlayerActor$$SubscribeDispatcher.setPlayerLogicService(null);
        if (vertx != null) {
            CountDownLatch latch = new CountDownLatch(1);
            vertx.close().onComplete(ar -> latch.countDown());
            latch.await(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void offloadedSlowPlayerDoesNotStallShardNeighbor() throws Exception {
        long slowRole = 4L;
        long neighborRole = 8L;
        assertEquals(0, PlayerShardRouter.shardOf(slowRole));
        assertEquals(0, PlayerShardRouter.shardOf(neighborRole));
        PlayerShardActor shard = new PlayerShardActor(0);
        await(vertx.deployVerticle(shard, new DeployVerticleOptions()));

        PlayerActor slow = new PlayerActor(slowRole) {
            @Override
            public Boolean applyActivateContext(PbActivateContext ctx) {
                PlayerCompute.offload(OffloadIsolationTest::sleepBriefly);
                return Boolean.TRUE;
            }
        };
        PlayerActor neighbor = new PlayerActor(neighborRole) {
            @Override
            public Boolean applyActivateContext(PbActivateContext ctx) {
                return Boolean.TRUE;
            }
        };
        await(shard.activateActorInstance(slow));
        await(shard.activateActorInstance(neighbor));

        Future<Boolean> slowCall = VertxUtil.futureRequestEvent(
                PlayerEvent.APPLY_ACTIVATE_CONTEXT, PbActivateContext.getDefaultInstance(), String.valueOf(slowRole));
        Thread.sleep(5);
        long[] samples = new long[20];
        for (int i = 0; i < samples.length; i++) {
            long start = System.nanoTime();
            Boolean ok = await(VertxUtil.futureRequestEvent(
                    PlayerEvent.APPLY_ACTIVATE_CONTEXT, PbActivateContext.getDefaultInstance(),
                    String.valueOf(neighborRole)));
            assertEquals(Boolean.TRUE, ok);
            samples[i] = System.nanoTime() - start;
        }
        Arrays.sort(samples);
        long p99 = samples[(int) Math.ceil(samples.length * 0.99) - 1];
        assertTrue("邻居不该被 40ms 重计算堵住, p99us=" + (p99 / 1_000L), p99 < TimeUnit.MILLISECONDS.toNanos(20));
        assertEquals(Boolean.TRUE, await(slowCall));
    }

    private static Integer sleepBriefly() {
        try {
            Thread.sleep(40);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        return 1;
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
