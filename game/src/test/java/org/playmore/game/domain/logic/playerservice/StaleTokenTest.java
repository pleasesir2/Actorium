package org.playmore.game.domain.logic.playerservice;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Metrics;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.impl.ContextInternal;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.playmore.api.verticle.DeployVerticleOptions;
import org.playmore.api.verticle.eventbus.InternalEventEnvelope;
import org.playmore.api.verticle.eventbus.event.impl.PlayerEvent;
import org.playmore.common.metrics.impl.ActorMetric;
import org.playmore.common.transport.grpc.tracing.ContextSnapshot;
import org.playmore.common.util.VertxHolder;
import org.playmore.game.domain.logic.shared.PlayerShardRouter;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class StaleTokenTest {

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
    public void retiredDuplicateDropsMessagesAndDoesNotTouchTheNewActor() throws Exception {
        PlayerShardActor shard = new PlayerShardActor(0);
        await(vertx.deployVerticle(shard, new DeployVerticleOptions()));
        long roleId = 42L;
        PlayerActor first = new PlayerActor(roleId) {
            @Override
            public void onStart() {
            }

            @Override
            public boolean saveNow() {
                return true;
            }
        };
        long token = await(shard.activateActorInstance(first));
        ContextInternal oldCtx = first.ctx();
        PlayerMailbox oldMailbox = first.mailbox();
        await(shard.deactivatePlayer(roleId, token));

        AtomicInteger hits = new AtomicInteger();
        PlayerActor second = new PlayerActor(roleId) {
            @Override
            public void onStart() {
            }

            @Override
            public Boolean applyActivateContext(org.playmore.common.internal.proto.PbActivateContext ctx) {
                hits.incrementAndGet();
                return Boolean.TRUE;
            }

            @Override
            public boolean saveNow() {
                return true;
            }
        };
        await(shard.activateActorInstance(second));
        double before = counter(ActorMetric.MAILBOX_STALE_DROP);
        CountDownLatch dropped = new CountDownLatch(100);
        InternalEventEnvelope envelope = new InternalEventEnvelope(
                PlayerEvent.SAVE_AND_ACK, "", String.valueOf(roleId), ContextSnapshot.noop(), null);
        for (int i = 0; i < 100; i++) {
            oldCtx.runOnContext(v -> {
                shard.executeItem(oldMailbox, new PlayerMailbox.Item(envelope, null, System.nanoTime()));
                dropped.countDown();
            });
        }
        assertTrue(dropped.await(5, TimeUnit.SECONDS));
        assertEquals(100.0, counter(ActorMetric.MAILBOX_STALE_DROP) - before, 0.1);
        assertEquals(0, hits.get());
    }

    private static double counter(ActorMetric metric) {
        Counter found = Metrics.globalRegistry.find(metric.metricName()).counter();
        return found == null ? 0.0 : found.count();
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
