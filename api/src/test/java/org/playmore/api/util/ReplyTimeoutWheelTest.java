package org.playmore.api.util;

import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.eventbus.ReplyException;
import io.vertx.core.eventbus.ReplyFailure;
import io.vertx.core.impl.ContextInternal;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.playmore.common.util.VertxHolder;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class ReplyTimeoutWheelTest {

    private Vertx vertx;

    @Before
    public void setUp() {
        vertx = Vertx.vertx();
        VertxHolder.init(vertx);
    }

    @After
    public void tearDown() throws Exception {
        if (vertx != null) {
            CountDownLatch closed = new CountDownLatch(1);
            vertx.close().onComplete(ar -> closed.countDown());
            closed.await(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void unansweredLocalReplyFailsWithEventBusTimeoutText() throws Exception {
        Promise<Object> promise = ((ContextInternal) vertx.getOrCreateContext()).promise();
        AtomicReference<Throwable> cause = new AtomicReference<>();
        CountDownLatch done = new CountDownLatch(1);
        promise.future().onComplete(ar -> {
            if (ar.failed()) {
                cause.set(ar.cause());
            }
            done.countDown();
        });
        ReplyTimeoutWheel.schedule(vertx, promise, 200L);
        assertTrue(done.await(3, TimeUnit.SECONDS));
        assertTrue(cause.get() instanceof ReplyException);
        ReplyException reply = (ReplyException) cause.get();
        assertEquals(ReplyFailure.TIMEOUT, reply.failureType());
        assertTrue(reply.getMessage(), reply.getMessage().contains("Timed out after waiting 200(ms) for a reply"));
    }

    @Test
    public void completedReplyIsNotFailedWhenItsBucketExpires() throws Exception {
        Promise<Object> promise = ((ContextInternal) vertx.getOrCreateContext()).promise();
        ReplyTimeoutWheel.schedule(vertx, promise, 200L);
        promise.complete("ok");
        Thread.sleep(500L);
        assertTrue(promise.future().succeeded());
        assertEquals("ok", promise.future().result());
        assertFalse(promise.future().failed());
    }
}
