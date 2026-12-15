package org.playmore.game.domain.logic.playerservice;

import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.eventbus.ReplyException;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.playmore.api.util.VertxUtil;
import org.playmore.api.verticle.DeployVerticleOptions;
import org.playmore.api.verticle.codec.InJvmMessageCodec;
import org.playmore.api.verticle.eventbus.EventBusShardRegistry;
import org.playmore.api.verticle.eventbus.event.impl.EventBusEntry;
import org.playmore.api.verticle.eventbus.event.impl.PlayerEvent;
import org.playmore.common.internal.proto.PbActivateContext;
import org.playmore.common.util.PmFuture;
import org.playmore.common.util.VertxHolder;
import org.playmore.game.domain.logic.shared.PlayerManagerComponent;
import org.playmore.game.domain.logic.shared.PlayerShardRouter;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * 验证 Hash 分片 {@link PlayerShardActor} 核心语义：
 * <ul>
 *   <li>多玩家按 {@code roleId} 哈希路由到固定 N 个分片 Verticle，业务侧透传 roleId 零感知；</li>
 *   <li>同分片内玩家 A 在 {@code PmFuture.await()} 挂起时，玩家 B 无阻塞并行执行，
 *       且两者通过 {@link VertxUtil#actor()} 拿到的实例绝不串号；</li>
 *   <li>玩家退役 {@code deactivatePlayer()} 等待本玩家在途消息排空后再 {@code onStop()} 移除；</li>
 *   <li>非活跃玩家 request 返回 {@link ReplyException}（NO_HANDLERS 等价语义）；</li>
 *   <li>全服玩家通知走 {@link PlayerManagerComponent} 遍历点对点扇出，无 {@code ShareEvent}/{@code publish}。</li>
 * </ul>
 */
public class PlayerShardActorTest {

    private Vertx vertx;

    @Before
    public void setUp() {
        PlayerShardRouter.configureForTest(4);
        vertx = Vertx.vertx();
        VertxHolder.init(vertx);
        vertx.eventBus().registerCodec(new InJvmMessageCodec());
        EventBusShardRegistry.register(EventBusEntry.PLAYER_INTERNAL_EVENT, PlayerShardRouter::shardSuffix);
        // 测试无 Guice 容器，直接向生成分发器注入默认 PlayerLogicService
        PlayerActor$$SubscribeDispatcher.setPlayerLogicService(new PlayerLogicService());
    }

    @After
    public void tearDown() throws Exception {
        EventBusShardRegistry.unregister(EventBusEntry.PLAYER_INTERNAL_EVENT);
        PlayerShardRouter.resetForTest();
        PlayerActor$$SubscribeDispatcher.setPlayerLogicService(null);
        if (vertx != null) {
            CountDownLatch latch = new CountDownLatch(1);
            vertx.close().onComplete(ar -> latch.countDown());
            latch.await(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void shardedRoutingDispatchesToExactPlayerAndRejectsAbsentPlayer() throws Exception {
        PlayerShardActor[] shards = deployShards(4);

        // 激活 8 个覆盖全部 4 个分片的玩家
        PlayerActor[] actors = new PlayerActor[8];
        for (int i = 0; i < 8; i++) {
            long roleId = 1000L + i;
            actors[i] = new PlayerActor(roleId);
            await(shards[PlayerShardRouter.shardOf(roleId)].activateActorInstance(actors[i]));
        }

        // 业务发送侧仍按 roleId 投递，底层自动哈希路由到对应分片并补齐各自激活上下文
        for (int i = 0; i < 8; i++) {
            long roleId = 1000L + i;
            PbActivateContext ctx = PbActivateContext.newBuilder()
                    .setChannelId("ch-" + roleId)
                    .setGatewayServerId(10 + i)
                    .build();
            Boolean ok = await(VertxUtil.<Boolean>futureRequestEvent(
                    PlayerEvent.APPLY_ACTIVATE_CONTEXT, ctx, String.valueOf(roleId)));
            assertEquals(Boolean.TRUE, ok);
            assertNotNull("应精准命中目标玩家实例", actors[i].getChannelId());
            assertEquals("ch-" + roleId, actors[i].getChannelId().channelId());
            assertEquals(10 + i, actors[i].getGatewayServerId());
        }

        // 未激活玩家 request 应返回 ReplyException（与原 EventBus NO_HANDLERS 一致）
        try {
            await(VertxUtil.<Boolean>futureRequestEvent(
                    PlayerEvent.SAVE_AND_ACK, "", "999999"));
            fail("未激活玩家 request 必须失败");
        } catch (AssertionError expected) {
            assertTrue("失败原因应为 ReplyException，实际: " + expected.getCause(),
                    expected.getCause() instanceof ReplyException);
        }
    }

    @Test
    public void sameShardConcurrentAwaitDoesNotBlockSiblingOrCrossBindActorContext() throws Exception {
        PlayerShardActor[] shards = deployShards(4);

        // roleId=4 与 roleId=8 在 4 分片下同落分片 0
        long roleA = 4L;
        long roleB = 8L;
        assertEquals(PlayerShardRouter.shardOf(roleA), PlayerShardRouter.shardOf(roleB));
        PlayerShardActor shard0 = shards[PlayerShardRouter.shardOf(roleA)];

        Promise<Void> gateA = Promise.promise();
        CountDownLatch aEntered = new CountDownLatch(1);
        AtomicReference<PlayerActor> aBefore = new AtomicReference<>();
        AtomicReference<PlayerActor> aAfter = new AtomicReference<>();
        AtomicReference<PlayerActor> bObserved = new AtomicReference<>();
        AtomicBoolean aVirtual = new AtomicBoolean();
        AtomicBoolean bVirtual = new AtomicBoolean();

        PlayerActor actorA = new PlayerActor(roleA) {
            @Override
            public Boolean applyActivateContext(PbActivateContext ctx) {
                aVirtual.set(Thread.currentThread().isVirtual());
                aBefore.set(VertxUtil.actor());
                aEntered.countDown();
                // 挂起等待：期间同分片的玩家 B 必须无阻塞并行完成
                PmFuture.await(gateA.future());
                aAfter.set(VertxUtil.actor());
                return Boolean.TRUE;
            }
        };
        PlayerActor actorB = new PlayerActor(roleB) {
            @Override
            public Boolean applyActivateContext(PbActivateContext ctx) {
                bVirtual.set(Thread.currentThread().isVirtual());
                bObserved.set(VertxUtil.actor());
                return Boolean.TRUE;
            }
        };

        await(shard0.activateActorInstance(actorA));
        await(shard0.activateActorInstance(actorB));

        // 1) 玩家 A 发起会挂起的请求
        Future<Boolean> reqA = VertxUtil.futureRequestEvent(
                PlayerEvent.APPLY_ACTIVATE_CONTEXT, PbActivateContext.getDefaultInstance(), String.valueOf(roleA));
        assertTrue("玩家 A 应进入挂起点", aEntered.await(5, TimeUnit.SECONDS));

        // 2) 玩家 A 挂起期间，同分片的玩家 B 立即处理并完成（零队头阻塞）
        Boolean resB = await(VertxUtil.<Boolean>futureRequestEvent(
                PlayerEvent.APPLY_ACTIVATE_CONTEXT, PbActivateContext.getDefaultInstance(), String.valueOf(roleB)));
        assertEquals(Boolean.TRUE, resB);
        assertSame("玩家 B 上下文必须精确绑定为 actorB", actorB, bObserved.get());
        assertTrue("玩家 B 必须运行在虚拟线程", bVirtual.get());

        // 3) 唤醒玩家 A：恢复后 VertxUtil.actor() 依然是 actorA（绝不被同分片玩家 B 串号）
        gateA.complete();
        assertEquals(Boolean.TRUE, await(reqA));
        assertSame("玩家 A 挂起前上下文必须为 actorA", actorA, aBefore.get());
        assertSame("玩家 A 挂起恢复后上下文必须仍为 actorA", actorA, aAfter.get());
        assertTrue("玩家 A 必须运行在虚拟线程", aVirtual.get());
    }

    @Test
    public void deactivationDrainsInFlightBeforeOnStopAndRejectsNewRequests() throws Exception {
        PlayerShardActor[] shards = deployShards(4);
        long roleId = 12L;
        PlayerShardActor shard = shards[PlayerShardRouter.shardOf(roleId)];

        Promise<Void> inFlightGate = Promise.promise();
        CountDownLatch entered = new CountDownLatch(1);
        AtomicBoolean stopped = new AtomicBoolean(false);

        PlayerActor actor = new PlayerActor(roleId) {
            @Override
            public Boolean applyActivateContext(PbActivateContext ctx) {
                entered.countDown();
                PmFuture.await(inFlightGate.future());
                return Boolean.TRUE;
            }

            @Override
            public void onStop() {
                assertEquals("onStop 时该玩家在途消息必须已归零", 0, inFlightCount());
                stopped.set(true);
            }
        };
        long token = await(shard.activateActorInstance(actor));

        Future<Boolean> inFlightReq = VertxUtil.futureRequestEvent(
                PlayerEvent.APPLY_ACTIVATE_CONTEXT, PbActivateContext.getDefaultInstance(), String.valueOf(roleId));
        assertTrue(entered.await(5, TimeUnit.SECONDS));

        // 发起退役：在途消息未结束前不应完成 onStop
        Future<Void> deactivateFuture = shard.deactivatePlayer(roleId, token);
        Thread.sleep(60);
        assertFalse("在途消息未排空前不应提前退役完成", deactivateFuture.isComplete());
        assertFalse("在途消息未排空前不应执行 onStop", stopped.get());

        // 退役期间的新请求必须被拒绝（NO_HANDLERS）
        try {
            await(VertxUtil.<Boolean>futureRequestEvent(
                    PlayerEvent.SAVE_AND_ACK, "", String.valueOf(roleId)));
            fail("退役中的玩家必须拒绝新请求");
        } catch (AssertionError expected) {
            assertTrue(expected.getCause() instanceof ReplyException);
        }

        // 放行在途消息 → 退役自动排空并完成 onStop 移除
        inFlightGate.complete();
        assertEquals(Boolean.TRUE, await(inFlightReq));
        await(deactivateFuture);
        assertTrue("排空后必须执行 onStop", stopped.get());
        assertEquals("退役完成后分片应移除玩家", 0, shard.playerCount());
    }

    @Test
    public void fanoutThroughPlayerManagerBroadcastDeliversToAllPlayersWithoutEventBusPublish() throws Exception {
        org.playmore.common.config.AppConfig.init();
        org.playmore.api.lock.config.LockConfig.initialize();
        PlayerManagerComponent manager = new PlayerManagerComponent();
        manager.start();
        try {
            Set<Long> received = ConcurrentHashMap.newKeySet();
            CountDownLatch allReceived = new CountDownLatch(6);
            PlayerActor$$SubscribeDispatcher.setPlayerLogicService(new PlayerLogicService() {
                @Override
                public void configReload(String empty) {
                    PlayerActor current = VertxUtil.actor();
                    if (received.add(current.getRoleId())) {
                        allReceived.countDown();
                    }
                }
            });

            // 激活 6 名玩家（带 channelId + seedDoc 走真实 activate 路径，跳过 Mongo）并标记在线
            for (long roleId = 2001L; roleId <= 2006L; roleId++) {
                org.playmore.common.transport.proto.PbChannelId ch =
                        org.playmore.common.transport.proto.PbChannelId.newBuilder()
                                .setChannelId("ch-" + roleId)
                                .setGatewayServerId(1)
                                .build();
                Boolean ok = await(manager.activate(roleId, ch, false, new io.vertx.core.json.JsonObject()));
                assertEquals(Boolean.TRUE, ok);
                assertTrue(manager.markOnline(roleId));
            }
            assertEquals(6, manager.onlineCount());

            // 走 PlayerManagerComponent.broadcastToOnline 遍历扇出（不走 EventBus.publish 共享广播地址）
            int sent = manager.broadcastToOnline(PlayerEvent.ROLE_CONFIG_RELOAD, "v2");
            assertEquals(6, sent);
            assertTrue("6 名在线玩家应全部经分片路由收到事件", allReceived.await(5, TimeUnit.SECONDS));
            assertEquals(6, received.size());
        } finally {
            manager.stop();
        }
    }

    private PlayerShardActor[] deployShards(int count) throws Exception {
        PlayerShardActor[] shards = new PlayerShardActor[count];
        for (int i = 0; i < count; i++) {
            shards[i] = new PlayerShardActor(i);
            await(vertx.deployVerticle(shards[i], new DeployVerticleOptions()));
        }
        return shards;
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
}
