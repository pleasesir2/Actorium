package org.playmore.game.domain.logic.playerservice;

import io.vertx.core.Context;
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

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

public class OffloadCallbackContextTest {

    private Vertx vertx;

    @Before
    public void setUp() {
        PlayerShardRouter.configureForTest(1);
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
    public void offloadReturnsOnTheSamePlayerDuplicate() throws Exception {
        PlayerShardActor shard = new PlayerShardActor(0);
        await(vertx.deployVerticle(shard, new DeployVerticleOptions()));
        AtomicReference<Context> before = new AtomicReference<>();
        AtomicReference<Context> after = new AtomicReference<>();
        AtomicReference<PlayerActor> seen = new AtomicReference<>();
        PlayerActor actor = new PlayerActor(11L) {
            @Override
            public Boolean applyActivateContext(PbActivateContext ctx) {
                before.set(Vertx.currentContext());
                Integer value = PlayerCompute.offload(OffloadCallbackContextTest::one);
                assertEquals(Integer.valueOf(1), value);
                after.set(Vertx.currentContext());
                seen.set(VertxUtil.actor());
                return Boolean.TRUE;
            }
        };
        await(shard.activateActorInstance(actor));
        Boolean ok = await(VertxUtil.futureRequestEvent(
                PlayerEvent.APPLY_ACTIVATE_CONTEXT, PbActivateContext.getDefaultInstance(), "11"));
        assertEquals(Boolean.TRUE, ok);
        assertSame(actor, seen.get());
        assertSame(before.get(), after.get());
        assertSame(actor.ctx(), after.get());
    }

    private static Integer one() {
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
