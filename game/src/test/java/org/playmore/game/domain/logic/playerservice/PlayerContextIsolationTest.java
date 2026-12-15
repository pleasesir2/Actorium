package org.playmore.game.domain.logic.playerservice;

import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.playmore.api.util.VertxUtil;
import org.playmore.api.verticle.DeployVerticleOptions;
import org.playmore.api.verticle.codec.InJvmMessageCodec;
import org.playmore.api.verticle.eventbus.event.impl.PlayerEvent;
import org.playmore.common.internal.proto.PbActivateContext;
import org.playmore.common.lock.CoroutineLineage;
import org.playmore.common.lock.CoroutineLineages;
import org.playmore.common.util.PmFuture;
import org.playmore.common.util.VertxHolder;
import org.playmore.game.domain.logic.shared.PlayerShardRouter;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

/**
 * 玩家 duplicate 上的 Actor 与锁 lineage 不会串到同分片的另一个玩家。
 */
public class PlayerContextIsolationTest {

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
    public void awaitAndSiblingDoNotCrossBindActorOrLineage() throws Exception {
        PlayerShardActor shard = deploy();
        long roleA = 4L;
        long roleB = 8L;
        assertEquals(PlayerShardRouter.shardOf(roleA), PlayerShardRouter.shardOf(roleB));

        Promise<Void> gate = Promise.promise();
        CountDownLatch entered = new CountDownLatch(1);
        AtomicReference<CoroutineLineage> aLineage = new AtomicReference<>();
        AtomicReference<CoroutineLineage> bSeen = new AtomicReference<>();
        AtomicReference<PlayerActor> bActor = new AtomicReference<>();
        AtomicInteger actorMiss = new AtomicInteger();

        PlayerActor actorA = new PlayerActor(roleA) {
            @Override
            public Boolean applyActivateContext(PbActivateContext ctx) {
                if (VertxUtil.actor() != this) {
                    actorMiss.incrementAndGet();
                }
                aLineage.set(CoroutineLineages.current());
                entered.countDown();
                PmFuture.await(gate.future());
                if (VertxUtil.actor() != this || CoroutineLineages.current() != aLineage.get()) {
                    actorMiss.incrementAndGet();
                }
                return Boolean.TRUE;
            }
        };
        PlayerActor actorB = new PlayerActor(roleB) {
            @Override
            public Boolean applyActivateContext(PbActivateContext ctx) {
                bActor.set(VertxUtil.actor());
                bSeen.set(CoroutineLineages.currentOrNull());
                return Boolean.TRUE;
            }
        };
        await(shard.activateActorInstance(actorA));
        await(shard.activateActorInstance(actorB));

        Future<Boolean> reqA = VertxUtil.futureRequestEvent(
                PlayerEvent.APPLY_ACTIVATE_CONTEXT, PbActivateContext.getDefaultInstance(), String.valueOf(roleA));
        assertTrue(entered.await(5, TimeUnit.SECONDS));
        Boolean resB = await(VertxUtil.futureRequestEvent(
                PlayerEvent.APPLY_ACTIVATE_CONTEXT, PbActivateContext.getDefaultInstance(), String.valueOf(roleB)));
        assertEquals(Boolean.TRUE, resB);
        assertSame(actorB, bActor.get());
        if (bSeen.get() != null) {
            assertNotSame(aLineage.get(), bSeen.get());
        }
        gate.complete();
        assertEquals(Boolean.TRUE, await(reqA));
        assertEquals(0, actorMiss.get());
    }

    private PlayerShardActor deploy() throws Exception {
        PlayerShardActor shard = new PlayerShardActor(0);
        await(vertx.deployVerticle(shard, new DeployVerticleOptions()));
        return shard;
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
