package org.playmore.api.verticle.eventbus;

import io.vertx.core.Future;
import io.vertx.core.MultiMap;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.eventbus.Message;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.playmore.api.actor.ActorActivatorRegistry;
import org.playmore.api.util.VertxUtil;
import org.playmore.api.verticle.BaseVerticle;
import org.playmore.api.verticle.DeployVerticleOptions;
import org.playmore.api.verticle.codec.InJvmMessageCodec;
import org.playmore.api.verticle.eventbus.event.Address;
import org.playmore.api.verticle.eventbus.event.impl.EventBusEntry;
import org.playmore.api.verticle.eventbus.event.impl.PlayerEvent;
import org.playmore.common.lock.LockContexts;
import org.playmore.common.lock.LockKeyDigest;
import org.playmore.common.lock.LockPropagation;
import org.playmore.common.lock.LockScopeId;
import org.playmore.common.lock.LockScopeSnapshot;
import org.playmore.common.util.MdcUtil;
import org.playmore.common.util.VertxHolder;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * 验证进程内归并事件热路径优化：
 * <ul>
 *   <li>{@link InternalEventEnvelope} 零 {@code MultiMap} 投递、零字符串反查、traceId 与锁上下文正确传播；</li>
 *   <li>旧 header 路径 {@code buildInternalEventOptions} 兜底兼容；</li>
 *   <li>必达激活直调发送侧（不挂全局 OutboundInterceptor）的同步快路径与异步冷启动路径；</li>
 *   <li>{@link VertxUtil#buildAddress(Address, String)} 单参快路径地址语义不变。</li>
 * </ul>
 */
public class InternalEventEnvelopeDispatchTest {

    private Vertx vertx;

    @Before
    public void setUp() {
        vertx = Vertx.vertx();
        VertxHolder.init(vertx);
        vertx.eventBus().registerCodec(new InJvmMessageCodec());
    }

    @After
    public void tearDown() throws Exception {
        ActorActivatorRegistry.unregister(EventBusEntry.PLAYER_INTERNAL_EVENT);
        LockContexts.clear();
        MdcUtil.clear();
        if (vertx != null) {
            CountDownLatch latch = new CountDownLatch(1);
            vertx.close().onComplete(ar -> latch.countDown());
            latch.await(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void envelopeDispatchesWithEmptyHeadersAndPropagatesTraceAndLock() throws Exception {
        AtomicBoolean headersEmpty = new AtomicBoolean(false);
        AtomicBoolean sawEnvelopeBody = new AtomicBoolean(false);
        AtomicReference<String> observedTrace = new AtomicReference<>();
        AtomicReference<LockPropagation> observedLock = new AtomicReference<>();
        AtomicReference<CountDownLatch> sendLatch = new AtomicReference<>(new CountDownLatch(1));

        ProbePlayerActor actor = new ProbePlayerActor("10001", (msg, addr, payload) -> {
            headersEmpty.set(msg.headers().isEmpty());
            sawEnvelopeBody.set(msg.body() instanceof InternalEventEnvelope);
            observedTrace.set(MdcUtil.currentTraceId());
            observedLock.set(LockContexts.current());
            if (addr == PlayerEvent.ROLE_CONFIG_RELOAD) {
                sendLatch.get().countDown();
            }
            return "reply:" + payload;
        });
        await(vertx.deployVerticle(actor, new DeployVerticleOptions()));

        // 1) request/reply：应零 MultiMap headers、透传 traceId 与 LockPropagation
        LockPropagation lock = sampleLock();
        MdcUtil.putTraceId("trace-req-001");
        LockContexts.activate(lock);
        try {
            String resp = await(VertxUtil.<String>futureRequestEvent(
                    PlayerEvent.SAVE_AND_ACK, "payload-1", "10001"));
            assertEquals("reply:payload-1", resp);
            assertTrue("热路径不应分配 EventBus headers", headersEmpty.get());
            assertTrue("应走 InternalEventEnvelope 快路径", sawEnvelopeBody.get());
            assertEquals("trace-req-001", observedTrace.get());
            assertNotNull("request 应传播 LockPropagation", observedLock.get());
            assertEquals(lock.scopeId(), observedLock.get().scopeId());
        } finally {
            LockContexts.clear();
            MdcUtil.clear();
        }

        // 2) fire-and-forget send：不应传播 LockPropagation，且无残留上次 MDC
        LockContexts.activate(lock);
        try {
            VertxUtil.sendEvent(PlayerEvent.ROLE_CONFIG_RELOAD, "reload", "10001");
            assertTrue(sendLatch.get().await(5, TimeUnit.SECONDS));
            assertTrue("send 热路径不应分配 EventBus headers", headersEmpty.get());
            assertNull("send 不应传播 LockPropagation", observedLock.get());
            assertNull("前一条消息的 MDC 不应串扰到下一条消息", observedTrace.get());
        } finally {
            LockContexts.clear();
        }
    }

    @Test
    public void legacyHeaderBasedInternalEventRemainsCompatible() throws Exception {
        AtomicBoolean sawEnvelopeBody = new AtomicBoolean(true);
        ProbePlayerActor actor = new ProbePlayerActor("10002", (msg, addr, payload) -> {
            sawEnvelopeBody.set(msg.body() instanceof InternalEventEnvelope);
            return "legacy:" + addr.name() + ":" + payload;
        });
        await(vertx.deployVerticle(actor, new DeployVerticleOptions()));

        String realAddress = VertxUtil.buildAddress(EventBusEntry.PLAYER_INTERNAL_EVENT, "10002");
        String reply = await(vertx.eventBus()
                .<String>request(realAddress, "old-body",
                        VertxUtil.buildInternalEventOptions(PlayerEvent.SAVE_AND_ACK, 3000))
                .map(Message::body));
        assertEquals("legacy:SAVE_AND_ACK:old-body", reply);
        assertFalse("旧 header 路径不经 InternalEventEnvelope 仍应兼容", sawEnvelopeBody.get());
    }

    @Test
    public void mustDeliverDirectActivationWorksWithoutGlobalInterceptor() throws Exception {
        // 注意：本测试刻意不调用 ActorActivationInterceptor.register(vertx)
        AtomicInteger activateCalls = new AtomicInteger();
        AtomicReference<String> observedTrace = new AtomicReference<>();
        AtomicReference<LockPropagation> observedLock = new AtomicReference<>();
        Promise<Boolean> coldActivation = Promise.promise();

        ProbePlayerActor actor = new ProbePlayerActor("10003", (msg, addr, payload) -> {
            observedTrace.set(MdcUtil.currentTraceId());
            observedLock.set(LockContexts.current());
            return "activated:" + payload;
        });

        ActorActivatorRegistry.register(EventBusEntry.PLAYER_INTERNAL_EVENT, (targetId, hints) -> {
            int n = activateCalls.incrementAndGet();
            if (n == 1) {
                // 冷启动异步激活：部署完成后再 resolve
                vertx.deployVerticle(actor, new DeployVerticleOptions())
                        .onSuccess(id -> coldActivation.complete(Boolean.TRUE))
                        .onFailure(coldActivation::fail);
                return coldActivation.future();
            }
            // 热命中同步返回
            return Future.succeededFuture(Boolean.TRUE);
        });

        // 1) 冷启动异步激活：调用方线程的 trace 与 lock 必须在激活前捕获并跨异步边界保留
        LockPropagation lock = sampleLock();
        MdcUtil.putTraceId("trace-cold-003");
        LockContexts.activate(lock);
        Future<String> coldFuture;
        try {
            coldFuture = VertxUtil.futureRequestEventMustDeliver(
                    PlayerEvent.SAVE_AND_ACK, "10003", "hello-cold", MultiMap.caseInsensitiveMultiMap());
        } finally {
            // 立即清理调用方 ThreadLocal，证明上下文在异步激活之前已被快照捕获
            LockContexts.clear();
            MdcUtil.clear();
        }
        assertEquals("activated:hello-cold", await(coldFuture));
        assertEquals(1, activateCalls.get());
        assertEquals("trace-cold-003", observedTrace.get());
        assertNotNull(observedLock.get());
        assertEquals(lock.scopeId(), observedLock.get().scopeId());

        // 2) 热命中同步直投
        String hotReply = await(VertxUtil.<String>futureRequestEventMustDeliver(
                PlayerEvent.SAVE_AND_ACK, "10003", "hello-hot", null));
        assertEquals("activated:hello-hot", hotReply);
        assertEquals(2, activateCalls.get());
    }

    @Test
    public void buildAddressSingleParamFastPathMatchesSemantics() {
        assertEquals("eventbusentry_player_internal_event_100001",
                VertxUtil.buildAddress(EventBusEntry.PLAYER_INTERNAL_EVENT, "100001"));
        assertEquals("eventbusentry_player_internal_event_abc_1",
                VertxUtil.buildAddress(EventBusEntry.PLAYER_INTERNAL_EVENT, "ABC_1"));
        assertEquals("eventbusentry_player_internal_event",
                VertxUtil.buildAddress(EventBusEntry.PLAYER_INTERNAL_EVENT, ""));
        assertEquals("eventbusentry_player_internal_event",
                VertxUtil.buildAddress(EventBusEntry.PLAYER_INTERNAL_EVENT, (String) null));
    }

    private static LockPropagation sampleLock() {
        LockScopeId id = new LockScopeId(7L, 2L, 9L);
        return new LockPropagation(new LockScopeSnapshot(
                id, new byte[0], "player.test", LockKeyDigest.of("k"),
                LockScopeSnapshot.Mode.HINT_ONLY), 1L, 0);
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

    @FunctionalInterface
    private interface ProbeHandler {
        Object handle(Message<Object> rawMessage, Address eventAddress, Object payload);
    }

    /**
     * 测试专用 Actor：显式提供 SubscribeDispatcher 绑定到 PLAYER_INTERNAL_EVENT 归并入口。
     */
    private static final class ProbePlayerActor extends BaseVerticle {
        private final String uid;
        private final ProbeHandler handler;
        private volatile Message<Object> currentRawMessage;

        private final SubscribeDispatcher stubDispatcher = new SubscribeDispatcher() {
            @Override
            public Object dispatch(Object self, Address address, Object payload) {
                return handler.handle(currentRawMessage, address, payload);
            }

            @Override
            public void registerBroadcast(Object self) {
            }

            @Override
            public Address internalEventAddress() {
                return EventBusEntry.PLAYER_INTERNAL_EVENT;
            }

            @Override
            public List<Address> handledAddresses() {
                return List.of(PlayerEvent.SAVE_AND_ACK, PlayerEvent.ROLE_CONFIG_RELOAD);
            }
        };

        ProbePlayerActor(String uid, ProbeHandler handler) {
            this.uid = uid;
            this.handler = handler;
        }

        @Override
        protected String uniqueAddress() {
            return uid;
        }

        @Override
        protected SubscribeDispatcher dispatcher() {
            return stubDispatcher;
        }

        @Override
        protected Object generatedDispatch(Address eventAddress, Object payload) {
            return stubDispatcher.dispatch(this, eventAddress, payload);
        }

        @Override
        protected Object dispatchInternalEvent(Message<Object> message) throws Throwable {
            this.currentRawMessage = message;
            return super.dispatchInternalEvent(message);
        }
    }
}
