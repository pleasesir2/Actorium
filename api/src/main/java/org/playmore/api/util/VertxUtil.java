package org.playmore.api.util;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.context.Context;
import io.vertx.core.Future;
import io.vertx.core.MultiMap;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.core.eventbus.ReplyException;
import io.vertx.core.eventbus.ReplyFailure;
import io.vertx.core.impl.ContextInternal;
import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.api.exception.GameError;
import org.playmore.api.exception.GameException;
import org.playmore.api.lock.LockHeaderCodec;
import org.playmore.api.verticle.ActorContext;
import org.playmore.api.verticle.codec.InJvmMessageCodec;
import org.playmore.api.verticle.eventbus.ActorMapKey;
import org.playmore.api.verticle.eventbus.EventBusShardRegistry;
import org.playmore.api.verticle.eventbus.InternalEventEnvelope;
import org.playmore.api.verticle.eventbus.LocalDeliveryRegistry;
import org.playmore.api.verticle.eventbus.event.Address;
import org.playmore.api.verticle.eventbus.event.InternalAddress;
import org.playmore.api.verticle.eventbus.interceptor.ActorActivationInterceptor;
import org.playmore.common.lock.LockContexts;
import org.playmore.common.lock.LockPropagation;
import org.playmore.common.transport.grpc.provider.ProviderFutureProxyFactory;
import org.playmore.common.transport.grpc.tracing.ContextSnapshot;
import org.playmore.common.transport.grpc.tracing.OTelInitializer;
import org.playmore.common.util.MdcUtil;
import org.playmore.common.util.PmFuture;

import java.util.Locale;
import java.util.concurrent.TimeUnit;

import static org.playmore.common.util.VertxHolder.vertx;


/**
 * vertx工具类
 *
 * @Author: zhangpeng
 * @Date: 2025/02/18/15:28
 * @Description:
 */
public class VertxUtil {

    private static final Logger log = LogManager.getLogger(VertxUtil.class);


    /**
     * 获取当前协程绑定的 Actor 实例（无类型检查版本）
     * <p>
     * 仅可在 Verticle 的虚拟线程/协程上下文中调用。
     * 典型场景：{@code @ExternalSubscribe} 标注的 Service 方法中，
     * 需要获取当前正在处理消息的 PlayerActor 实例。
     * <p>
     * 使用示例：
     * <pre>{@code
     * PlayerActor actor = VertxUtil.actor();
     * }</pre>
     *
     * @param <T> Actor 类型（调用方负责确保类型正确）
     * @return 当前上下文中的 Actor 实例，如果不在 Actor 上下文中则返回 null
     */
    /**
     * 获取当前上下文绑定的 Actor 实例，未绑定返回 {@code null}。
     * <p>
     * 优先读 {@link ActorContext}（分片玩家 duplicate 上的实体 Actor）。
     * 未绑定时回退 Vert.x Context：先 {@code getLocal}，再 {@code get}。
     * 单实体 Verticle 必须用 {@code context.put} 写入；EventBus 在 duplicate 上投递，看不见 root 的 {@code putLocal}。
     */
    @SuppressWarnings({"unchecked", "deprecation"})
    public static <T> T actorOrNull() {
        Object bound = ActorContext.current();
        if (bound != null) {
            return (T) bound;
        }
        var ctx = Vertx.currentContext();
        if (ctx == null) {
            return null;
        }
        Object legacy = ctx.getLocal(ActorMapKey.ACTOR_KEY);
        if (legacy == null) {
            legacy = ctx.get(ActorMapKey.ACTOR_KEY);
        }
        return (T) legacy;
    }

    public static <T> T actor() {
        T actor = actorOrNull();
        if (actor == null) {
            var ctx = Vertx.currentContext();
            throw new GameException(GameError.ACTOR_NOT_FOUND, ctx == null ? "null-context" : ctx.deploymentID());
        }
        return actor;
    }

    public static void sleep(long delay) {
        PmFuture.await(vertx.timer(delay));
    }

    public static void sleep(long delay, TimeUnit unit) {
        PmFuture.await(vertx.timer(delay, unit));
    }

    /**
     * vertx事件总线发送消息, 并等待事件结果
     * 调用此方法必须在虚拟线程中
     * <p>
     * <b>自动路由</b>：根据 Address.uniqueAddress() 自动决策走事件归并路径还是直接发送。
     * 业务方无需关心底层实现，统一使用此方法即可。
     *
     * @param address eventbus地址
     * @param message 请求消息体
     * @param <T>     请求返回结果类型
     * @return 返回 T 结果
     */
    @SuppressWarnings("unchecked")
    public static <T> T requestEvent(Address address, Object message, String uniqueAddress) {
        if (address instanceof InternalAddress ia) {
            // 事件归并路径：通过所属域归并入口统一 consumer 接收，内部路由分发
            return requestInternalEvent(ia.internalEventAddress(), address, message, uniqueAddress);
        }

        checkInternalAddress(address, null, uniqueAddress);

        Object rs = PmFuture.await(vertx.eventBus().request(address.getAddress(), message, buildRequestOptionsWithTrace())).body();
        VertxUtil.handleInThrowable(rs);
        return (T) rs;
    }

    /**
     * vertx事件总线发送消息, 并等待事件结果
     * 调用此方法必须在虚拟线程中
     * <p>
     * <b>自动路由</b>：根据 Address.uniqueAddress() 自动决策走事件归并路径还是直接发送。
     *
     * @param address eventbus地址
     * @param message 请求消息体
     * @param <T>     请求返回结果类型
     * @return 返回 T 结果
     */
    @SuppressWarnings("unchecked")
    public static <T> T requestEvent(Address address, Object message) {
        if (address instanceof InternalAddress ia) {
            // 事件归并路径：通过所属域归并入口统一 consumer 接收，内部路由分发
            return requestInternalEvent(ia.internalEventAddress(), address, message, null);
        }

        checkInternalAddress(address, null, null);

        Object rs = PmFuture.await(vertx.eventBus().request(address.getAddress(), message, buildRequestOptionsWithTrace())).body();
        VertxUtil.handleInThrowable(rs);
        return (T) rs;
    }

    /**
     * 处理请求异常
     *
     * @param rs 请求结果
     */
    public static void handleInThrowable(Object rs) {
        if (!(rs instanceof Throwable ext)) {
            return;
        }
        // 获取异常的根本原因，如果没有则使用当前异常
        Throwable throwable;
        Throwable ex = (throwable = ext.getCause()) == null ? ext : throwable;

        // 如果异常是 GameException 类型，直接重新抛出
        switch (ex) {
            case GameException ge -> {
                log.warn("{}{}", ex.toString(), ex);
                throw ge;
            }
            case io.vertx.core.eventbus.ReplyException replyEx -> {
                // 集群 EventBus 通信异常
                log.error("EventBus通信异常: {}", replyEx.getMessage(), replyEx);
                GameError error = switch (replyEx.failureType()) {
                    case TIMEOUT -> GameError.EVENTBUS_TIMEOUT;
                    case NO_HANDLERS -> GameError.EVENTBUS_NO_HANDLERS;
                    default -> GameError.EVENTBUS_SEND_FAIL;
                };
                throw new GameException(error);
            }
            default -> {
                // 对于未处理的其他类型异常，记录错误日志并返回未知错误代码
                log.error("未处理异常: {}", ex.getMessage(), ex);
                throw new GameException(GameError.UNKNOWN_ERROR);
            }
        }
    }

    /**
     * 订阅发布消息无返回结果
     * <p>
     * <b>自动路由</b>：根据 Address.uniqueAddress() 自动决策。
     * uniqueAddress=true 的事件通过事件归并路径广播，
     * uniqueAddress=false 的事件直接广播。
     *
     * @param address eventbus请求地址
     * @param message eventbus请求消息体
     */
    public static void publishEvent(Address address, Object message, String... params) {
        if (address instanceof InternalAddress ia) {
            rejectShardedPublish(ia.internalEventAddress(), address);
            publishInternalEvent(ia.internalEventAddress(), address, message);
            return;
        }
        DeliveryOptions options = VertxUtil.buildOptionsWithTrace();
        String adExt = VertxUtil.buildAddress(address.getAddress(), params);
        vertx.eventBus().publish(adExt, message, options);
    }

    /**
     * 订阅发布消息无返回结果
     *
     * @param address eventbus请求地址
     * @param message eventbus请求消息体
     */
    public static void publishEvent(String address, Object message) {
        DeliveryOptions options = VertxUtil.buildOptionsWithTrace();
        vertx.eventBus().publish(address, message, options);
    }

    /**
     * 点对点发送到裸字符串地址，无返回结果。
     * <p>
     * 用于不属于任何 {@link Address} 枚举域的框架内部地址（如微批存档聚合地址）。
     * <b>必须用 send 而非 publish</b>：publish 会投递给<b>所有</b>该地址的 consumer，
     * 目标 Verticle 配成多实例时同一次写操作会被重复执行。
     *
     * @param address eventbus请求地址
     * @param message eventbus请求消息体
     */
    public static void sendEvent(String address, Object message) {
        vertx.eventBus().send(address, message, buildOptionsWithTrace());
    }

    /**
     * 非阻塞点对点请求到裸字符串地址，返回应答 body 的 Future。
     */
    public static <T> Future<T> futureRequestEvent(String address, Object message) {
        return vertx.eventBus().<T>request(address, message, buildRequestOptionsWithTrace())
                .map(io.vertx.core.eventbus.Message::body);
    }

    /**
     * 点对点发送无返回结果
     * <p>
     * <b>自动路由</b>：根据 Address.uniqueAddress() 自动决策。
     *
     * @param address eventbus请求地址
     * @param message eventbus请求消息体
     */
    public static void sendEvent(Address address, Object message) {
        if (address instanceof InternalAddress ia) {
            sendInternalEvent(ia.internalEventAddress(), address, message, null);
            return;
        }

        checkInternalAddress(address, null, null);
        DeliveryOptions options = buildOptionsWithTrace();
        vertx.eventBus().send(address.getAddress(), message, options);
    }

    /**
     * 点对点发送无返回结果
     * <p>
     * <b>自动路由</b>：根据 Address.uniqueAddress() 自动决策。
     * 带 targetIds 版本用于点对点发送给特定 Verticle 实例。
     *
     * @param address eventbus请求地址
     * @param message eventbus请求消息体
     */
    public static void sendEvent(Address address, Object message, String params) {
        if (address instanceof InternalAddress ia) {
            sendInternalEvent(ia.internalEventAddress(), address, message, params);
            return;
        }

        checkInternalAddress(address, null, params);
        String realAddress = VertxUtil.buildAddress(address.getAddress(), params);
        DeliveryOptions options = buildOptionsWithTrace();
        vertx.eventBus().send(realAddress, message, options);
    }

    /**
     * 非阻塞 request（自动路由 + 直接返回 body 的 Future），用于在 EventLoop / 任意线程发起请求-应答。
     * <p>
     * 与 {@link #requestEvent(Address, Object, String)} 的区别：后者基于 {@code await()}（必须在虚拟线程中），
     * 本方法返回 {@link Future} 不阻塞，适合在 Future 编排（{@code compose}）中调用。
     * <p>
     * <b>自动路由</b>：
     * <ul>
     *   <li>{@code uniqueAddress=true}（如 {@code @Subscribe} 事件）→ 走 INTERNAL_EVENT 归并地址，
     *       eventAddress 写入 Headers，与 {@link #requestInternalEvent} 路由一致；</li>
     *   <li>{@code uniqueAddress=false} → 直接请求 {@code {address}_{params}}。</li>
     * </ul>
     * 异常仍封装在 reply body 中（{@link Throwable}），调用方需用 {@link #handleInThrowable(Object)} 处理。
     *
     * @param address       事件地址
     * @param message       请求消息体
     * @param uniqueAddress 目标 Verticle 唯一标识（如 roleId）
     * @param <T>           返回结果类型
     * @return 结果 body 的 Future
     */
    @SuppressWarnings("unchecked")
    public static <T> Future<T> futureRequestEvent(Address address, Object message, String uniqueAddress) {
        if (address instanceof InternalAddress ia) {
            return futureInternalEvent(ia.internalEventAddress(), address, message, uniqueAddress);
        }

        checkInternalAddress(address, null, uniqueAddress);

        String realAddress = VertxUtil.buildAddress(address.getAddress(), uniqueAddress);
        return vertx.eventBus().request(realAddress, message, buildRequestOptionsWithTrace())
                .map(msg -> (T) msg.body());
    }

    @SuppressWarnings("unchecked")
    public static <T> Future<T> futureRequestEvent(Address address, Object message) {
        if (address instanceof InternalAddress ia) {
            return futureInternalEvent(ia.internalEventAddress(), address, message, null);
        }

        checkInternalAddress(address, null, null);

        String realAddress = VertxUtil.buildAddress(address.getAddress());
        return vertx.eventBus().request(realAddress, message, buildRequestOptionsWithTrace())
                .map(msg -> (T) msg.body());
    }

    /**
     * request/reply 专用：仅在存在链路或锁上下文时才分配 headers，否则直接复用共享 {@link #buildOptions()}。
     */
    private static DeliveryOptions buildRequestOptionsWithTrace() {
        return buildRequestOptionsWithTrace(DEFAULT_SEND_TIMEOUT_MS);
    }

    private static DeliveryOptions buildRequestOptionsWithTrace(long sendTimeoutMs) {
        boolean hasLock = hasOutgoingLockContext();
        MultiMap headers = createTraceHeadersIfPresent();
        if (headers == null && !hasLock) {
            return sendTimeoutMs == DEFAULT_SEND_TIMEOUT_MS ? buildOptions() : buildMustDeliverOptions(sendTimeoutMs);
        }
        MultiMap effectiveHeaders = headers != null ? headers : MultiMap.caseInsensitiveMultiMap();
        DeliveryOptions options = buildOptions(effectiveHeaders, sendTimeoutMs);
        if (hasLock) {
            LockHeaderCodec.inject(options);
        }
        return options;
    }

    /**
     * 构建携带 traceId 的 DeliveryOptions（无活跃链路时直接复用共享 {@link #buildOptions()}，零分配）。
     *
     * @return 携带 traceId headers 的 DeliveryOptions
     */
    private static DeliveryOptions buildOptionsWithTrace() {
        MultiMap headers = createTraceHeadersIfPresent();
        return headers == null ? buildOptions() : buildOptions(headers);
    }

    /**
     * 仅当存在活跃 MDC traceId 或有效 OTel Span 时才创建并填充 headers；否则返回 null（零 MultiMap 分配）。
     */
    private static MultiMap createTraceHeadersIfPresent() {
        String traceId = MdcUtil.currentTraceId();
        boolean hasTraceId = traceId != null && !traceId.isEmpty();
        Context otelCtx = resolveActiveOtelContext();
        if (!hasTraceId && otelCtx == null) {
            return null;
        }
        MultiMap headers = MultiMap.caseInsensitiveMultiMap();
        if (hasTraceId) {
            headers.add(HEADER_TRACE_ID, traceId);
        }
        if (otelCtx != null) {
            OTelInitializer.propagator().inject(otelCtx, headers, (h, key, values) -> {
                if (h != null) {
                    h.add(key, values);
                }
            });
        }
        return headers;
    }

    private static Context resolveActiveOtelContext() {
        if (!OTelInitializer.isEnabled()) {
            return null;
        }
        Context ctx = Context.current();
        if (!Span.fromContext(ctx).getSpanContext().isValid()) {
            // gRPC 入站 event-loop：OTel Context 未激活到 ThreadLocal，从 Vert.x context local 恢复
            Context grpcCtx = ProviderFutureProxyFactory.currentOtelContext();
            if (grpcCtx != null) {
                ctx = grpcCtx;
            }
        }
        return Span.fromContext(ctx).getSpanContext().isValid() ? ctx : null;
    }

    private static boolean hasOutgoingLockContext() {
        return LockContexts.current() != null || LockContexts.hintFromCurrentLineage() != null;
    }

    /**
     * 捕获进程内归并事件信封（零 MultiMap / 零 W3C 编码 / 零 LockHeaderCodec 表写入）。
     */
    private static InternalEventEnvelope wrapInternal(Address eventAddress, Object payload,
                                                      String targetId, boolean propagateLock) {
        ContextSnapshot snapshot = ContextSnapshot.capture();
        if (snapshot.hasLock()) {
            snapshot = snapshot.withLock(null);
        }
        LockPropagation lockProp = null;
        if (propagateLock) {
            lockProp = LockContexts.current();
            if (lockProp == null) {
                lockProp = LockContexts.hintFromCurrentLineage();
            }
        }
        return new InternalEventEnvelope(eventAddress, payload, targetId, snapshot, lockProp);
    }

    /**
     * 向 EventBus headers 注入链路追踪上下文（traceId + W3C traceparent）
     * <p>
     * 供需要保留 header 协议的兼容路径（如 {@link #buildInternalEventOptions}）使用。
     *
     * @param headers 本次投递私有的 headers（就地追加）
     */
    private static void injectTraceContext(MultiMap headers) {
        String traceId = MdcUtil.currentTraceId();
        if (traceId != null && !traceId.isEmpty()) {
            headers.add(HEADER_TRACE_ID, traceId);
        }
        Context ctx = resolveActiveOtelContext();
        if (ctx != null) {
            // 统一走全局 Propagator（Agent 可统一扩展 baggage 等传播器，勿直接 new W3C 实例）
            OTelInitializer.propagator().inject(ctx, headers, (h, key, values) -> {
                if (h != null) {
                    h.add(key, values);
                }
            });
        }
    }

    // ==================== 必达投递（mustDeliver：发送侧显式确保目标 Actor 驻留） ====================

    /**
     * 点对点发送（必达，泛化主签名）：投递前确保目标 Actor 驻留。
     * <p>
     * 「确保驻留」在发送入口直接经 {@link ActorActivationInterceptor#activateAndRun}
     * 按需触发（不挂载全局 EventBus OutboundInterceptor，避免普通消息承受拦截开销）：
     * 命中活跃缓存时同步零分配直投；未命中时先加载部署目标 Actor 再投递。
     * <p>
     * <b>域自动推导</b>：{@code address} 是 {@link InternalAddress} 时，
     * 激活域 = {@code internalEventAddress()}（Actor 家族归并入口，正好当注册表 key），
     * 业务方无需指定域名；非归并地址退化为以事件地址自身为域。
     * <p>
     * <b>行为</b>：命中活跃缓存则刷新 TTL 后立即投递；未命中则先按存档加载并部署目标 Actor
     * （并发去重）再投递；目标不存在（存档缺失）时记录指标与告警并照常投递 ——
     * 此时目标地址无 consumer，{@code send} 被丢弃，故本方法的语义是「尽最大努力必达」。
     * 需要明确失败信号时请用 {@link #futureRequestEventMustDeliver}。
     *
     * @param address  事件地址（{@code @Subscribe} 事件自动走 INTERNAL_EVENT 归并）
     * @param targetId 目标实例 id（如 roleId 数字串）
     * @param message  消息体
     * @param hints    激活上下文（如 channelId / gatewayServerId），可为 null
     */
    public static void sendEventMustDeliver(Address address, String targetId, Object message, MultiMap hints) {
        if (address instanceof InternalAddress ia) {
            Address domain = ia.internalEventAddress();
            checkInternalAddress(domain, address, targetId);
            String routeSuffix = EventBusShardRegistry.resolveSuffix(domain, targetId);
            String realAddress = buildAddress(domain.getAddress(), routeSuffix);
            // 必须在调用线程同步捕获链路上下文（激活走异步回调时会脱离当前 ThreadLocal）
            InternalEventEnvelope envelope = wrapInternal(address, message, targetId, false);
            ActorActivationInterceptor.activateAndRun(domain, targetId, hints, realAddress, () -> {
                if (!tryLocalSend(domain, envelope)) {
                    vertx.eventBus().send(realAddress, envelope, buildOptions());
                }
            });
            return;
        }
        checkInternalAddress(address, null, targetId);
        String realAddress = buildAddress(address.getAddress(), targetId);
        DeliveryOptions options = buildOptionsWithTrace();
        ActorActivationInterceptor.activateAndRun(address, targetId, hints, realAddress,
                () -> vertx.eventBus().send(realAddress, message, options));
    }

    // ==================== 内部事件 Headers 常量 ====================

    /**
     * 非阻塞请求-应答（必达，泛化主签名），适合在 Future 编排 / EventLoop 中调用。
     *
     * @param address  事件地址
     * @param targetId 目标实例 id
     * @param message  请求消息体
     * @param hints    激活上下文；可为 null
     * @param <T>      返回结果类型
     * @return 应答 body 的 Future
     */
    @SuppressWarnings("unchecked")
    public static <T> Future<T> futureRequestEventMustDeliver(Address address, String targetId, Object message,
                                                              MultiMap hints) {
        if (address instanceof InternalAddress ia) {
            Address domain = ia.internalEventAddress();
            checkInternalAddress(domain, address, targetId);
            String routeSuffix = EventBusShardRegistry.resolveSuffix(domain, targetId);
            String realAddress = buildAddress(domain.getAddress(), routeSuffix);
            // 在调用线程同步捕获链路与锁上下文，跨异步激活边界不丢失
            InternalEventEnvelope envelope = wrapInternal(address, message, targetId, true);
            return ActorActivationInterceptor.activateAndSupply(domain, targetId, hints, realAddress,
                    () -> deliverInternal(domain, envelope, MUST_DELIVER_TIMEOUT_MS));
        }
        checkInternalAddress(address, null, targetId);
        String realAddress = buildAddress(address.getAddress(), targetId);
        DeliveryOptions options = buildRequestOptionsWithTrace(MUST_DELIVER_TIMEOUT_MS);
        return ActorActivationInterceptor.activateAndSupply(address, targetId, hints, realAddress,
                () -> vertx.eventBus().request(realAddress, message, options)
                        .map(msg -> (T) msg.body()));
    }

    // ==================== 内部事件 Headers 常量 ====================

    /**
     * EventBus Headers 中传递事件地址的 Key
     */
    public static final String HEADER_EVENT_ADDRESS = "eventAddress";
    /**
     * EventBus Headers 中传递 traceId 的 Key
     */
    public static final String HEADER_TRACE_ID = "traceId";

    /**
     * EventBus Headers 中声明「必达投递」的 Key。
     * <p>
     * 值为 {@link #MUST_DELIVER_ON} 时，
     * {@link org.playmore.api.verticle.eventbus.interceptor.ActorActivationInterceptor}
     * 会在投递前按 {@link #HEADER_ACTIVATION_DOMAIN} 查激活注册表并
     * ensureActive {@link #HEADER_ACTIVATION_TARGET} 指定的目标 Actor。
     */
    public static final String HEADER_MUST_DELIVER = "mustDeliver";

    /**
     * EventBus Headers 中声明「激活域」的 Key。
     * <p>
     * 值为 Actor 家族归并入口地址的 {@code name()}（如 "PLAYER_INTERNAL_EVENT"），
     * 由发送端从 {@code InternalAddress.internalEventAddress()} 自动推导。
     */
    public static final String HEADER_ACTIVATION_DOMAIN = "activationDomain";

    /**
     * EventBus Headers 中声明「激活目标」的 Key（目标 Actor 实例 id，如 roleId 数字串）。
     */
    public static final String HEADER_ACTIVATION_TARGET = "activationTarget";

    /**
     * 必达标记的开启值。用定长字面量而非 "true"，避免大小写/别名判定歧义。
     */
    public static final String MUST_DELIVER_ON = "1";

    /**
     * EventBus Headers 中传递客户端连接 id 的 Key（必达激活时回填 Account.channelId）。
     */
    public static final String HEADER_CHANNEL_ID = "channelId";

    /**
     * EventBus Headers 中传递网关服务器 id 的 Key。
     */
    public static final String HEADER_GATEWAY_SERVER_ID = "gatewayServerId";

    /**
     * 普通 EventBus 发送超时（毫秒）。
     */
    private static final long DEFAULT_SEND_TIMEOUT_MS = 3000;

    /**
     * 必达 request 的发送超时（毫秒）。
     * <p>
     * 比普通超时更宽松：未命中活跃缓存时要先查存档 + 部署 Verticle，这段耗时会占用同一个
     * 超时预算。若沿用 3s，冷启动玩家的第一条必达请求容易被误判为超时。
     */
    private static final long MUST_DELIVER_TIMEOUT_MS = 8000;

    /**
     * 默认的 DeliveryOptions（不可变，复用以减少 GC 压力）
     * 在 Vert.x 集群初始化完成后首次调用时懒加载
     */
    private static volatile DeliveryOptions CACHED_OPTIONS;

    /**
     * 必达 request 专用的 DeliveryOptions（8s 超时，不可变复用，零分配）
     */
    private static volatile DeliveryOptions CACHED_MUST_DELIVER_OPTIONS;

    /**
     * 构建发布eventbus事件选项
     * <p>
     * 使用缓存的不可变实例，避免高频场景下反复创建 DeliveryOptions 对象
     *
     * @return DeliveryOptions
     */
    public static DeliveryOptions buildOptions() {
        DeliveryOptions options = CACHED_OPTIONS;
        if (options == null) {
            synchronized (VertxUtil.class) {
                options = CACHED_OPTIONS;
                if (options == null) {
                    options = new DeliveryOptions().setSendTimeout(DEFAULT_SEND_TIMEOUT_MS);
                    // 本地模式：直接使用内存引用，零拷贝
                    options.setCodecName(InJvmMessageCodec.CODEC_NAME);
                    CACHED_OPTIONS = options;
                }
            }
        }
        return options;
    }

    private static DeliveryOptions buildMustDeliverOptions() {
        DeliveryOptions options = CACHED_MUST_DELIVER_OPTIONS;
        if (options == null) {
            synchronized (VertxUtil.class) {
                options = CACHED_MUST_DELIVER_OPTIONS;
                if (options == null) {
                    options = new DeliveryOptions().setSendTimeout(MUST_DELIVER_TIMEOUT_MS);
                    options.setCodecName(InJvmMessageCodec.CODEC_NAME);
                    CACHED_MUST_DELIVER_OPTIONS = options;
                }
            }
        }
        return options;
    }

    private static DeliveryOptions buildMustDeliverOptions(long sendTimeoutMs) {
        if (sendTimeoutMs == MUST_DELIVER_TIMEOUT_MS) {
            return buildMustDeliverOptions();
        }
        return new DeliveryOptions()
                .setSendTimeout(sendTimeoutMs)
                .setCodecName(InJvmMessageCodec.CODEC_NAME);
    }

    /**
     * 添加消息头的DeliveryOptions
     *
     * @param headers 消息头
     * @return DeliveryOptions
     */
    public static DeliveryOptions buildOptions(MultiMap headers) {
        DeliveryOptions options = new DeliveryOptions().setSendTimeout(3000).setHeaders(headers);
        // 本地模式：直接使用内存引用，零拷贝
        options.setCodecName(InJvmMessageCodec.CODEC_NAME);
        return options;
    }

    /**
     * 添加消息头且自定义发送超时的 DeliveryOptions
     *
     * @param headers       消息头
     * @param sendTimeoutMs 发送超时（毫秒）
     * @return DeliveryOptions
     */
    public static DeliveryOptions buildOptions(MultiMap headers, long sendTimeoutMs) {
        DeliveryOptions options = new DeliveryOptions().setSendTimeout(sendTimeoutMs).setHeaders(headers);
        // 本地模式：直接使用内存引用，零拷贝
        options.setCodecName(InJvmMessageCodec.CODEC_NAME);
        return options;
    }

    // ==================== 内部事件发送（traceId 通过 Headers 传播） ====================

    /**
     * 构建内部事件的 DeliveryOptions（携带 traceId 和 eventAddress 到 Headers）
     * <p>
     * traceId 从当前 MDC 自动捕获，eventAddress 用于消费端路由分发。
     * 每次调用都会创建新的 DeliveryOptions（因为 headers 每次不同），
     * 但 MultiMap 是轻量级对象，GC 压力可忽略。
     *
     * @param eventAddress 原始事件地址（如 GameEvent.ROLE_ACROSS_DAY）
     * @return 携带 headers 的 DeliveryOptions
     */
    private static DeliveryOptions buildInternalEventOptions(Address eventAddress) {
        return buildInternalEventOptions(eventAddress, 3000);
    }

    /**
     * 构建内部事件的 DeliveryOptions（自定义发送超时）。
     *
     * @param eventAddress  原始事件地址（用于消费端路由）
     * @param sendTimeoutMs 发送超时（毫秒）
     * @return 携带 headers 的 DeliveryOptions
     */
    public static DeliveryOptions buildInternalEventOptions(Address eventAddress, long sendTimeoutMs) {
        MultiMap headers = MultiMap.caseInsensitiveMultiMap();
        headers.add(HEADER_EVENT_ADDRESS, eventAddress.name());
        injectTraceContext(headers);
        DeliveryOptions options = new DeliveryOptions().setSendTimeout(sendTimeoutMs).setHeaders(headers);
        // 本地模式：直接使用内存引用，零拷贝
        options.setCodecName(InJvmMessageCodec.CODEC_NAME);
        return options;
    }

    /**
     * 发送内部事件（点对点，fire-and-forget）
     * <p>
     * payload 直接作为 EventBus 消息体，traceId 和 eventAddress 通过 Headers 传播。
     * 此方法为框架内部使用，业务方应使用 {@link #sendEvent(Address, Object, String)}。
     *
     * @param internalAddress 统一内部事件地址（GameEvent.INTERNAL_EVENT）
     * @param eventAddress    原始事件地址（用于消费端路由）
     * @param payload         事件消息体
     * @param targetIds       目标 Verticle 的唯一标识
     */
    static void sendInternalEvent(Address internalAddress, Address eventAddress, Object payload, String targetIds) {
        checkInternalAddress(internalAddress, eventAddress, targetIds);
        InternalEventEnvelope envelope = wrapInternal(eventAddress, payload, targetIds, false);
        if (tryLocalSend(internalAddress, envelope)) {
            return;
        }
        String routeSuffix = EventBusShardRegistry.resolveSuffix(internalAddress, targetIds);
        String realAddress = buildAddress(internalAddress.getAddress(), routeSuffix);
        vertx.eventBus().send(realAddress, envelope, buildOptions());
    }

    @SuppressWarnings("unchecked")
    static <T> Future<T> futureInternalEvent(Address internalAddress, Address eventAddress, Object payload, String targetIds) {
        checkInternalAddress(internalAddress, eventAddress, targetIds);
        InternalEventEnvelope envelope = wrapInternal(eventAddress, payload, targetIds, true);
        return deliverInternal(internalAddress, envelope, DEFAULT_SEND_TIMEOUT_MS);
    }

    /**
     * 先按域直投到本进程邮箱。应答 Promise 绑在调用方 Context 上，
     * 后续 {@code map}/{@code onSuccess} 不会跑到目标玩家的线程。
     * 直投未命中时回退 EventBus，超时文案与 EventBus 对齐。
     */
    @SuppressWarnings("unchecked")
    private static <T> Future<T> deliverInternal(Address domain, InternalEventEnvelope envelope, long timeoutMs) {
        Future<T> local = tryLocalRequest(domain, envelope, timeoutMs);
        if (local != null) {
            return local;
        }
        String routeSuffix = EventBusShardRegistry.resolveSuffix(domain, envelope.targetId());
        String realAddress = buildAddress(domain.getAddress(), routeSuffix);
        DeliveryOptions options = timeoutMs == DEFAULT_SEND_TIMEOUT_MS
                ? buildOptions()
                : buildMustDeliverOptions(timeoutMs);
        return vertx.eventBus().request(realAddress, envelope, options)
                .map(r -> (T) r.body());
    }

    @SuppressWarnings("unchecked")
    private static <T> Future<T> tryLocalRequest(Address domain, InternalEventEnvelope envelope, long timeoutMs) {
        LocalDeliveryRegistry.LocalDeliverer deliverer = LocalDeliveryRegistry.lookup(domain);
        if (deliverer == null) {
            return null;
        }
        ContextInternal caller = (ContextInternal) vertx.getOrCreateContext();
        Promise<Object> promise = caller.promise();
        LocalDeliveryRegistry.Result result = deliverer.deliver(envelope.targetId(), envelope, promise);
        if (result == LocalDeliveryRegistry.Result.FALLBACK) {
            return null;
        }
        if (result == LocalDeliveryRegistry.Result.ACCEPTED) {
            armReplyTimeout(promise, timeoutMs);
            return promise.future().map(body -> (T) body);
        }
        promise.tryFail(toDeliveryException(result, envelope));
        return promise.future().map(body -> (T) body);
    }

    /**
     * @return {@code true} 表示本进程已经处理（含拒绝），不能再发到 EventBus
     */
    private static boolean tryLocalSend(Address domain, InternalEventEnvelope envelope) {
        LocalDeliveryRegistry.LocalDeliverer deliverer = LocalDeliveryRegistry.lookup(domain);
        if (deliverer == null) {
            return false;
        }
        return deliverer.deliver(envelope.targetId(), envelope, null) != LocalDeliveryRegistry.Result.FALLBACK;
    }

    private static ReplyException toDeliveryException(LocalDeliveryRegistry.Result result, InternalEventEnvelope envelope) {
        if (result == LocalDeliveryRegistry.Result.OVERFLOW) {
            return new ReplyException(ReplyFailure.RECIPIENT_FAILURE, 503,
                    "player mailbox overflow: target=" + envelope.targetId());
        }
        return new ReplyException(ReplyFailure.NO_HANDLERS,
                "PlayerActor not active: target=" + envelope.targetId());
    }

    /**
     * 本地直投的应答超时。不走 EventBus，因此没有 {@code DeliveryOptions.sendTimeout}，
     * 由 {@link ReplyTimeoutWheel} 用一条 100ms 时间轮代替逐次 {@code setTimer}。
     */
    private static void armReplyTimeout(Promise<Object> promise, long timeoutMs) {
        ReplyTimeoutWheel.schedule(vertx, promise, timeoutMs);
    }

    private static void rejectShardedPublish(Address domain, Address address) {
        if (EventBusShardRegistry.isSharded(domain) || LocalDeliveryRegistry.lookup(domain) != null) {
            throw new IllegalStateException("分片托管域禁止 publish（没有 consumer 会静默丢失），"
                    + "请改用 PlayerManagerComponent.broadcastToOnline/broadcastToOnlinePaced: " + address);
        }
    }

    /**
     * 发送内部事件并等待结果（同步阻塞，必须在虚拟线程中调用）
     * 此方法为框架内部使用，业务方应使用 {@link #requestEvent(Address, Object, String)}。
     *
     * @param internalAddress 统一内部事件地址（GameEvent.INTERNAL_EVENT）
     * @param eventAddress    原始事件地址（用于消费端路由）
     * @param payload         事件消息体
     * @param targetIds       目标 Verticle 的唯一标识
     * @param <T>             返回值类型
     * @return 目标方法的执行结果
     */
    @SuppressWarnings("unchecked")
    static <T> T requestInternalEvent(Address internalAddress, Address eventAddress, Object payload, String targetIds) {
        Object rs = PmFuture.await(futureInternalEvent(internalAddress, eventAddress, payload, targetIds));
        handleInThrowable(rs);
        return (T) rs;
    }

    static void checkInternalAddress(Address internalAddress, Address eventAddress, String targetIds) {
        // 语义以事件枚举自身的声明为准（GroovyEvent/HttpEvent/LoginEvent 等无后缀域
        // 显式 hasUniqueAddress()=false），不能看归并入口 EventBusEntry
        // （其实现 Address 接口默认 hasUniqueAddress()=true，不代表事件语义）。
        // 调用方直接传事件地址时（eventAddress=null）退回检查该地址自身。
        Address semanticsSource = eventAddress != null ? eventAddress : internalAddress;
        if (semanticsSource.hasUniqueAddress()) {
            if (StringUtils.isBlank(targetIds)) {
                throw new GameException(GameError.SERVER_EXCEPTION, "目标 Verticle 的唯一标识不能为空", internalAddress, eventAddress);
            }
        } else {
            if (StringUtils.isNotBlank(targetIds)) {
                throw new GameException(GameError.SERVER_EXCEPTION, "目标 Verticle 的没有唯一标识", internalAddress, eventAddress);
            }
        }
    }

    /**
     * 广播内部事件（点对面，发送给所有订阅者）
     * 此方法为框架内部使用，业务方应使用 {@link #publishEvent(Address, Object, String...)}。
     *
     * @param internalAddress 统一内部事件地址（GameEvent.INTERNAL_EVENT）
     * @param eventAddress    原始事件地址（用于消费端路由）
     * @param payload         事件消息体
     */
    static void publishInternalEvent(Address internalAddress, Address eventAddress, Object payload) {
        rejectShardedPublish(internalAddress, eventAddress);
        InternalEventEnvelope envelope = wrapInternal(eventAddress, payload, null, false);
        vertx.eventBus().publish(internalAddress.getAddress(), envelope, buildOptions());
    }

    /**
     * 构建eventbus地址（long 参数版本，避免 String.valueOf 临时字符串）
     * <p>
     * 典型场景：{@code buildAddress(GameEvent.EXC_PLAYER_EVENT, roleId)}
     *
     * @param address 地址枚举
     * @param id      唯一标识（如 roleId）
     * @return eventbus地址，如 "gameevent_exc_player_event_100001"
     */
    public static String buildAddress(Address address, long id) {
        String base = address.getAddress();
        // Long.toString 内部优化：小数字走查表，大数字走除法，比 String.valueOf 少一层调用
        return base + '_' + id;
    }

    /**
     * 单参数热路径（避免 varargs 数组分配，纯数字/小写字符串免 {@code toLowerCase} 分配）。
     */
    public static String buildAddress(Address address, String param) {
        return buildAddress(address.getAddress(), param);
    }

    /**
     * 单参数热路径（避免 varargs 数组分配，纯数字/小写字符串免 {@code toLowerCase} 分配）。
     */
    public static String buildAddress(String address, String param) {
        if (param == null || param.isEmpty()) {
            return address;
        }
        String normalized = lowerCaseIfNeeded(param);
        StringBuilder sb = new StringBuilder(address.length() + 1 + normalized.length());
        return sb.append(address).append('_').append(normalized).toString();
    }

    /**
     * 构建eventbus地址
     *
     * @param address 地址
     * @param params  额外参数
     * @return eventbus地址
     */
    public static String buildAddress(Address address, String... params) {
        if (params == null || params.length == 0) {
            return address.getAddress();
        }
        if (params.length == 1) {
            return buildAddress(address.getAddress(), params[0]);
        }

        String base = address.getAddress();
        // 预估容量：基础地址 + 每个参数平均 20 字符 + 分隔符
        StringBuilder sb = new StringBuilder(base.length() + params.length * 20);
        sb.append(base);
        for (String param : params) {
            sb.append('_').append(lowerCaseIfNeeded(param));
        }
        return sb.toString();
    }


    /**
     * 拼接eventbus地址
     *
     * @param address 请求地址
     * @param params  请求参数
     * @return 返回拼接地址
     */
    public static String buildAddress(String address, String... params) {
        if (params == null || params.length == 0) {
            return address;
        }
        if (params.length == 1) {
            return buildAddress(address, params[0]);
        }

        // 预估容量：基础地址 + 每个参数平均 20 字符 + 分隔符
        StringBuilder sb = new StringBuilder(address.length() + params.length * 20);
        sb.append(address);
        for (String param : params) {
            sb.append('_').append(lowerCaseIfNeeded(param));
        }
        return sb.toString();
    }

    /**
     * 仅在包含大写字母或非 ASCII 字符时才调用 {@code toLowerCase(Locale.ROOT)}，
     * 对 roleId 数字串等常见热路径零额外字符串分配。
     */
    private static String lowerCaseIfNeeded(String value) {
        for (int i = 0, len = value.length(); i < len; i++) {
            char c = value.charAt(i);
            if ((c >= 'A' && c <= 'Z') || c > 0x7F) {
                return value.toLowerCase(Locale.ROOT);
            }
        }
        return value;
    }


}
