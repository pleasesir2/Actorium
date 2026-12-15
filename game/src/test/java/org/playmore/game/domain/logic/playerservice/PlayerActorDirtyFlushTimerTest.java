package org.playmore.game.domain.logic.playerservice;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.json.JsonObject;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.playmore.api.verticle.DeployVerticleOptions;
import org.playmore.api.verticle.codec.InJvmMessageCodec;
import org.playmore.common.util.VertxHolder;
import org.playmore.game.domain.logic.shared.PlayerShardRouter;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * 验证分片托管模型下 {@link PlayerActor} 的按需一次性 DB 刷盘定时器：
 * <ul>
 *   <li>空闲激活后零常驻周期定时器；</li>
 *   <li>多次 {@code markDbDirty()} 在单个节流窗口内合并为一次刷盘，刷完自动卸下定时器不再空转；</li>
 *   <li>退役 {@code deactivatePlayer()} 时正确取消挂起定时器。</li>
 * </ul>
 */
public class PlayerActorDirtyFlushTimerTest {

    private Vertx vertx;

    @Before
    public void setUp() {
        PlayerShardRouter.configureForTest(1);
        vertx = Vertx.vertx();
        VertxHolder.init(vertx);
        vertx.eventBus().registerCodec(new InJvmMessageCodec());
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
    public void idleActorHasNoPeriodicTimerAndCoalescesDirtyFlush() throws Exception {
        AtomicInteger flushCalls = new AtomicInteger();
        CountDownLatch flushed = new CountDownLatch(1);

        PlayerShardActor shard = new PlayerShardActor(0);
        String shardDeploymentId = await(vertx.deployVerticle(shard, new DeployVerticleOptions()));

        TestDirtyPlayerActor actor = new TestDirtyPlayerActor(90001L, 40L, () -> {
            flushCalls.incrementAndGet();
            flushed.countDown();
        });

        long token = await(shard.activateActorInstance(actor));

        // 1) 空闲玩家不挂任何定时器
        assertFalse("空闲 PlayerActor 激活后不应注册常驻周期定时器", actor.hasScheduledFlushTimer());
        Thread.sleep(100);
        assertEquals("空闲期间不应触发任何刷盘回调", 0, flushCalls.get());

        // 2) 同一窗口内连续两次标脏，应合并为一次延迟触发
        await(shard.runOnPlayer(90001L, p -> {
            actor.markDbDirty();
            assertTrue("标脏后应按需挂载一次性延迟定时器", actor.hasScheduledFlushTimer());
            actor.markDbDirty();
        }));

        assertTrue("应在延迟窗口到达后触发一次刷盘", flushed.await(3, TimeUnit.SECONDS));
        // 等待超过一个窗口，确认不会周期性重复触发
        Thread.sleep(120);
        assertEquals("同一窗口多次标脏应合并为 1 次刷盘，且刷完不再空转", 1, flushCalls.get());
        assertFalse("落盘干净后不应残留定时器", actor.hasScheduledFlushTimer());

        await(shard.deactivatePlayer(90001L, token));
        assertFalse(actor.hasScheduledFlushTimer());
        assertEquals(0, shard.playerCount());

        await(vertx.undeploy(shardDeploymentId));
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
        assertTrue("等待 Future 超时", latch.await(10, TimeUnit.SECONDS));
        if (error.get() != null) {
            throw new AssertionError(error.get());
        }
        return result.get();
    }

    private static final class TestDirtyPlayerActor extends PlayerActor {
        private final long tickMs;
        private final Runnable onIncrementalFlush;

        TestDirtyPlayerActor(long roleId, long tickMs, Runnable onIncrementalFlush) {
            super(roleId);
            this.tickMs = tickMs;
            this.onIncrementalFlush = onIncrementalFlush;
        }

        @Override
        protected long syncTickIntervalMs() {
            return tickMs;
        }

        @Override
        public JsonObject saveDataIncremental() {
            onIncrementalFlush.run();
            // 委托基类清空 dbDirty 并返回 null（不触发真实 Mongo 发送）
            return super.saveDataIncremental();
        }
    }
}
