package org.playmore.api.verticle.eventbus;

import org.playmore.api.verticle.eventbus.event.Address;
import org.playmore.common.lock.LockPropagation;
import org.playmore.common.transport.grpc.tracing.ContextSnapshot;

/**
 * 进程内 EventBus 归并事件传输信封（零 {@code MultiMap} / 零 {@code DeliveryOptions} 分配热路径）。
 * <p>
 * 本项目 Vert.x 仅跑纯本地模式（跨进程通信统一走 gRPC），EventBus 通过
 * {@link org.playmore.api.verticle.codec.InJvmMessageCodec} 直接零拷贝传递对象引用。
 * 将事件枚举、目标实体标识、链路快照与锁传播直接打包在本不可变 record 中，可以彻底省去：
 * <ul>
 *   <li>发送侧每消息新建 {@code MultiMap} 与 {@code DeliveryOptions}；</li>
 *   <li>W3C {@code traceparent} 字符串格式化与消费侧十六进制反向解析；</li>
 *   <li>{@code LockHeaderCodec} 本地令牌表的 {@code ConcurrentHashMap} 写入/移除/扫表；</li>
 *   <li>消费侧从 header 字符串反查 {@code CLASS_ADDRESS_NAME_CACHE} 还原 {@link Address} 枚举；</li>
 *   <li>分片 Actor 域中把原始 {@code targetId}（如 {@code roleId}）无损透传给分片 Verticle。</li>
 * </ul>
 * 本类型仅为框架内部传输包装，在 {@link org.playmore.api.verticle.BaseVerticle#dispatchInternalEvent}
 * 解包后即交出原始 {@code payload} 给 {@code @Subscribe} 方法，业务侧无感知。
 *
 * @param eventAddress    目标事件枚举（直接引用，零反查）
 * @param payload         业务消息体
 * @param targetId        原始目标实体标识（如 {@code roleId}；无后缀域或广播可为 {@code null}）
 * @param traceSnapshot   捕获时刻的链路快照（无有效链路时为 {@link ContextSnapshot#noop()}）
 * @param lockPropagation request/reply 携带的锁传播上下文（send/publish 恒为 null）
 */
public record InternalEventEnvelope(
        Address eventAddress,
        Object payload,
        String targetId,
        ContextSnapshot traceSnapshot,
        LockPropagation lockPropagation) {
}
