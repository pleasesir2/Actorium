package org.playmore.api.verticle;

import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.impl.ContextInternal;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.playmore.api.util.VertxUtil;
import org.playmore.api.verticle.DeployVerticleOptions;
import org.playmore.api.verticle.eventbus.ActorMapKey;
import org.playmore.common.util.PmFuture;
import org.playmore.common.util.VertxHolder;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

/**
 * duplicated Context 会把定时器、跨线程回调和 await 恢复都投回原来的那份 Context。
 */
public class ContextPropagationTest {

    private Vertx vertx;
    private ContextInternal root;

    @Before
    public void setUp() throws Exception {
        vertx = Vertx.vertx();
        VertxHolder.init(vertx);
        AtomicReference<io.vertx.core.Context> captured = new AtomicReference<>();
        CountDownLatch started = new CountDownLatch(1);
        vertx.deployVerticle(new io.vertx.core.AbstractVerticle() {
            @Override
            public void start() {
                captured.set(context);
                started.countDown();
            }
        }, new DeployVerticleOptions());
        assertTrue(started.await(5, TimeUnit.SECONDS));
        root = (ContextInternal) captured.get();
    }

    @After
    public void tearDown() throws Exception {
        if (vertx != null) {
            CountDownLatch latch = new CountDownLatch(1);
            vertx.close().onComplete(ar -> latch.countDown());
            latch.await(5, TimeUnit.SECONDS);
        }
    }

    @Test
    @SuppressWarnings("deprecation")
    public void timerOnCompleteAndAwaitStayOnTheSameDuplicate() throws Exception {
        ContextInternal dup = root.duplicate();
        Object actor = new Object();
        dup.putLocal(ActorContext.SLOT_KEY, new ActorSlot(actor, 7L));
        AtomicReference<Object> afterAwait = new AtomicReference<>();
        AtomicReference<Object> inTimer = new AtomicReference<>();
        AtomicReference<Object> inCallback = new AtomicReference<>();
        AtomicReference<io.vertx.core.Context> timerCtx = new AtomicReference<>();
        AtomicReference<io.vertx.core.Context> callbackCtx = new AtomicReference<>();
        CountDownLatch done = new CountDownLatch(1);
        AtomicReference<Throwable> error = new AtomicReference<>();

        dup.runOnContext(v -> {
            try {
                assertSame(actor, ActorContext.current());
                assertSame(dup, io.vertx.core.Vertx.currentContext());
                Promise<Void> timer = dup.promise();
                vertx.setTimer(20, id -> {
                    timerCtx.set(io.vertx.core.Vertx.currentContext());
                    inTimer.set(ActorContext.current());
                    timer.complete();
                });
                Promise<Void> external = dup.promise();
                external.future().onComplete(ar -> {
                    callbackCtx.set(io.vertx.core.Vertx.currentContext());
                    inCallback.set(ActorContext.current());
                });
                Thread starter = new Thread(external::complete);
                starter.start();
                PmFuture.await(timer.future());
                PmFuture.await(external.future());
                afterAwait.set(ActorContext.current());
                done.countDown();
            } catch (Throwable t) {
                error.set(t);
                done.countDown();
            }
        });

        assertTrue(done.await(5, TimeUnit.SECONDS));
        if (error.get() != null) {
            throw new AssertionError(error.get());
        }
        assertSame(actor, afterAwait.get());
        assertSame(actor, inTimer.get());
        assertSame(actor, inCallback.get());
        assertSame(dup, timerCtx.get());
        assertSame(dup, callbackCtx.get());
    }

    @Test
    @SuppressWarnings("deprecation")
    public void duplicatesDoNotShareLocalSlots() throws Exception {
        ContextInternal a = root.duplicate();
        ContextInternal b = root.duplicate();
        Object actorA = new Object();
        Object actorB = new Object();
        a.putLocal(ActorContext.SLOT_KEY, new ActorSlot(actorA, 1L));
        b.putLocal(ActorContext.SLOT_KEY, new ActorSlot(actorB, 2L));
        CountDownLatch entered = new CountDownLatch(1);
        Promise<Void> release = Promise.promise();
        AtomicReference<Object> seenByB = new AtomicReference<>();
        AtomicReference<Object> seenByA = new AtomicReference<>();
        CountDownLatch done = new CountDownLatch(2);

        a.runOnContext(v -> {
            entered.countDown();
            PmFuture.await(release.future());
            seenByA.set(ActorContext.current());
            done.countDown();
        });
        assertTrue(entered.await(5, TimeUnit.SECONDS));
        b.runOnContext(v -> {
            seenByB.set(ActorContext.current());
            release.complete();
            done.countDown();
        });
        assertTrue(done.await(5, TimeUnit.SECONDS));
        assertSame(actorB, seenByB.get());
        assertSame(actorA, seenByA.get());
        assertEquals(null, root.getLocal(ActorContext.SLOT_KEY));
    }

    /**
     * EventBus 对每条消息 {@code context.duplicate()} 后再派发。
     * 单实体 Verticle 写在 root 上的 {@code put} 必须仍能被 {@link VertxUtil#actor()} 读到；
     * 同一 root 上的 {@code putLocal} 对这份 duplicate 不可见。
     */
    @Test
    @SuppressWarnings("deprecation")
    public void sharedPutIsVisibleOnEventBusDuplicate() throws Exception {
        Object shared = new Object();
        Object localOnly = new Object();
        Object localKey = new Object();
        root.put(ActorMapKey.ACTOR_KEY, shared);
        root.putLocal(localKey, localOnly);

        ContextInternal dup = root.duplicate();
        AtomicReference<Object> seen = new AtomicReference<>();
        AtomicReference<Object> localSeen = new AtomicReference<>();
        AtomicReference<Throwable> error = new AtomicReference<>();
        CountDownLatch done = new CountDownLatch(1);
        dup.runOnContext(v -> {
            try {
                seen.set(VertxUtil.actor());
                localSeen.set(Vertx.currentContext().getLocal(localKey));
            } catch (Throwable t) {
                error.set(t);
            } finally {
                done.countDown();
            }
        });

        assertTrue(done.await(5, TimeUnit.SECONDS));
        if (error.get() != null) {
            throw new AssertionError(error.get());
        }
        assertSame(shared, seen.get());
        assertEquals(null, localSeen.get());
    }
}
