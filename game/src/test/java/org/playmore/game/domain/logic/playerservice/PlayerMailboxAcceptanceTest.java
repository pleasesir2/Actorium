package org.playmore.game.domain.logic.playerservice;

import io.vertx.core.AbstractVerticle;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.impl.ContextInternal;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.playmore.api.verticle.ActorContext;
import org.playmore.api.verticle.ActorSlot;
import org.playmore.api.verticle.DeployVerticleOptions;
import org.playmore.api.verticle.eventbus.InternalEventEnvelope;
import org.playmore.api.verticle.eventbus.LocalDeliveryRegistry;
import org.playmore.common.transport.grpc.tracing.ContextSnapshot;
import org.playmore.common.util.PmFuture;
import org.playmore.common.util.VertxHolder;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * 单玩家邮箱：有界、开始序 FIFO、挂起时让出下一条、两个玩家互等不死锁。
 */
public class PlayerMailboxAcceptanceTest {

    private Vertx vertx;
    private ContextInternal root;

    @Before
    public void setUp() throws Exception {
        vertx = Vertx.vertx();
        VertxHolder.init(vertx);
        AtomicReference<io.vertx.core.Context> captured = new AtomicReference<>();
        CountDownLatch started = new CountDownLatch(1);
        vertx.deployVerticle(new AbstractVerticle() {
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
    public void overflowIsRejectedNotQueued() throws Exception {
        int capacity = 8;
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger processed = new AtomicInteger();
        PlayerMailbox mailbox = new PlayerMailbox(root.duplicate(), null, capacity, (mb, item) -> {
            if (processed.incrementAndGet() == 1) {
                entered.countDown();
                while (release.getCount() > 0) {
                    Thread.onSpinWait();
                }
            }
        });
        assertEquals(LocalDeliveryRegistry.Result.ACCEPTED, mailbox.offer(env(0), null));
        assertTrue(entered.await(5, TimeUnit.SECONDS));
        int accepted = 1;
        int overflow = 0;
        for (int i = 1; i < 100; i++) {
            LocalDeliveryRegistry.Result result = mailbox.offer(env(i), null);
            if (result == LocalDeliveryRegistry.Result.OVERFLOW) {
                overflow++;
            } else if (result == LocalDeliveryRegistry.Result.ACCEPTED) {
                accepted++;
            }
        }
        release.countDown();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (processed.get() < accepted && System.nanoTime() < deadline) {
            Thread.sleep(5);
        }
        assertTrue("处理数应被容量卡住, processed=" + processed.get(), processed.get() <= capacity + 1);
        assertTrue(processed.get() < 50);
        assertEquals(100, processed.get() + overflow);
    }

    @Test
    public void fifoOrderPreserved() throws Exception {
        int total = 10_000;
        AtomicInteger next = new AtomicInteger();
        AtomicInteger inversions = new AtomicInteger();
        CountDownLatch done = new CountDownLatch(total);
        PlayerMailbox mailbox = new PlayerMailbox(root.duplicate(), null, total, (mb, item) -> {
            int seq = (Integer) item.envelope().payload();
            if (next.getAndIncrement() != seq) {
                inversions.incrementAndGet();
            }
            done.countDown();
        });
        for (int i = 0; i < total; i++) {
            LocalDeliveryRegistry.Result result = mailbox.offer(env(i), null);
            assertEquals(LocalDeliveryRegistry.Result.ACCEPTED, result);
        }
        assertTrue(done.await(20, TimeUnit.SECONDS));
        assertEquals(0, inversions.get());
    }

    @Test
    public void singleScheduledPerPlayer() throws Exception {
        AtomicInteger maxConcurrent = new AtomicInteger();
        AtomicInteger concurrent = new AtomicInteger();
        AtomicInteger badScheduled = new AtomicInteger();
        CountDownLatch done = new CountDownLatch(500);
        PlayerMailbox mailbox = new PlayerMailbox(root.duplicate(), null, 1024, (mb, item) -> {
            int running = concurrent.incrementAndGet();
            maxConcurrent.accumulateAndGet(running, Math::max);
            int flag = mb.scheduledFlag();
            if (flag != 0 && flag != 1) {
                badScheduled.incrementAndGet();
            }
            concurrent.decrementAndGet();
            done.countDown();
        });
        for (int i = 0; i < 500; i++) {
            assertEquals(LocalDeliveryRegistry.Result.ACCEPTED, mailbox.offer(env(i), null));
        }
        assertTrue(done.await(10, TimeUnit.SECONDS));
        assertEquals(1, maxConcurrent.get());
        assertEquals(0, badScheduled.get());
    }

    @Test
    public void awaitYieldAllowsNext() throws Exception {
        Promise<String> second = Promise.promise();
        CountDownLatch firstEntered = new CountDownLatch(1);
        CountDownLatch finished = new CountDownLatch(2);
        AtomicReference<String> resumed = new AtomicReference<>();
        PlayerMailbox mailbox = new PlayerMailbox(root.duplicate(), null, 32, (mb, item) -> {
            int seq = (Integer) item.envelope().payload();
            if (seq == 1) {
                firstEntered.countDown();
                resumed.set(PmFuture.await(second.future()));
            } else {
                second.complete("next");
            }
            finished.countDown();
        });
        assertEquals(LocalDeliveryRegistry.Result.ACCEPTED, mailbox.offer(env(1), null));
        assertTrue(firstEntered.await(5, TimeUnit.SECONDS));
        assertEquals(LocalDeliveryRegistry.Result.ACCEPTED, mailbox.offer(env(2), null));
        assertTrue(finished.await(5, TimeUnit.SECONDS));
        assertEquals("next", resumed.get());
    }

    @Test
    public void mutualAwaitNoDeadlock() throws Exception {
        PlayerMailbox[] boxes = new PlayerMailbox[2];
        int pairs = 100;
        CountDownLatch done = new CountDownLatch(pairs);
        boxes[0] = new PlayerMailbox(root.duplicate(), null, 1024, (mb, item) -> mutual(boxes, 0, item, done));
        boxes[1] = new PlayerMailbox(root.duplicate(), null, 1024, (mb, item) -> mutual(boxes, 1, item, done));
        for (int i = 0; i < pairs; i++) {
            Promise<Object> reply = Promise.promise();
            assertEquals(LocalDeliveryRegistry.Result.ACCEPTED, boxes[0].offer(env("start"), reply));
        }
        assertTrue("互等应该在让出后完成", done.await(10, TimeUnit.SECONDS));
    }

    @Test
    public void closeDrainsThenRetires() throws Exception {
        CountDownLatch done = new CountDownLatch(3);
        PlayerMailbox mailbox = new PlayerMailbox(root.duplicate(), null, 16, (mb, item) -> done.countDown());
        for (int i = 0; i < 3; i++) {
            assertEquals(LocalDeliveryRegistry.Result.ACCEPTED, mailbox.offer(env(i), null));
        }
        mailbox.close();
        assertEquals(LocalDeliveryRegistry.Result.NOT_ACTIVE, mailbox.offer(env(99), null));
        assertTrue(done.await(5, TimeUnit.SECONDS));
        mailbox.markRetired();
        assertEquals(LocalDeliveryRegistry.Result.NOT_ACTIVE, mailbox.offer(env(100), null));
    }

    @Test
    @SuppressWarnings("deprecation")
    public void actorContextIsolationAndWrapper() throws Exception {
        int players = 200;
        Object[] actors = new Object[players];
        AtomicInteger mismatches = new AtomicInteger();
        CountDownLatch done = new CountDownLatch(players);
        for (int i = 0; i < players; i++) {
            actors[i] = new Object();
            ContextInternal dup = root.duplicate();
            dup.putLocal(ActorContext.SLOT_KEY, new ActorSlot(actors[i], i + 1L));
            int index = i;
            dup.runOnContext(v -> {
                Promise<Void> gate = dup.promise();
                dup.runOnContext(ignored -> gate.complete());
                PmFuture.await(gate.future());
                if (ActorContext.current() != actors[index]) {
                    mismatches.incrementAndGet();
                }
                done.countDown();
            });
        }
        assertTrue(done.await(15, TimeUnit.SECONDS));
        assertEquals(0, mismatches.get());
    }

    private static void mutual(PlayerMailbox[] boxes, int self, PlayerMailbox.Item item, CountDownLatch done) {
        String kind = (String) item.envelope().payload();
        int peer = 1 - self;
        if ("start".equals(kind)) {
            Promise<Object> reply = Promise.promise();
            boxes[peer].offer(env("ask"), reply);
            PmFuture.await(reply.future());
            if (item.reply() != null) {
                item.reply().tryComplete("ok");
            }
            done.countDown();
            return;
        }
        if ("ask".equals(kind)) {
            Promise<Object> reply = Promise.promise();
            boxes[peer].offer(env("answer"), reply);
            PmFuture.await(reply.future());
            item.reply().tryComplete("asked");
            return;
        }
        item.reply().tryComplete("answer");
    }

    private static InternalEventEnvelope env(Object payload) {
        return new InternalEventEnvelope(null, payload, "1", ContextSnapshot.noop(), null);
    }
}
