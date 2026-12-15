package org.playmore.api.verticle.eventbus;

import io.vertx.core.Promise;
import org.playmore.api.verticle.eventbus.event.Address;

import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 进程内按域直投注册表。
 * <p>
 * 分片玩家的热路径不再绕 EventBus：调用线程按域找到 {@link LocalDeliverer}，
 * 由它把消息放进目标玩家的有界邮箱。返回 {@link Result#FALLBACK} 表示本进程没有这个目标，
 * 调用方再走 EventBus（跨进程 / 尚未激活）。
 * <p>
 * key 只用 {@link Address} 枚举常量，不做字符串拼接。{@code deliver} 允许在任意线程调用。
 */
public final class LocalDeliveryRegistry {

    public enum Result {
        /** 已进入目标邮箱。 */
        ACCEPTED,
        /** 目标已退役或正在退役，调用方不得再回退 EventBus。 */
        NOT_ACTIVE,
        /** 单目标邮箱已满，消息被拒绝并计入指标。 */
        OVERFLOW,
        /** 本进程没有该目标，调用方回退 EventBus。 */
        FALLBACK
    }

    @FunctionalInterface
    public interface LocalDeliverer {
        Result deliver(String targetId, InternalEventEnvelope env, Promise<Object> reply);
    }

    private static final ConcurrentHashMap<Address, LocalDeliverer> REGISTRY = new ConcurrentHashMap<>();

    private LocalDeliveryRegistry() {
    }

    public static void register(Address domain, LocalDeliverer deliverer) {
        Objects.requireNonNull(domain, "domain");
        Objects.requireNonNull(deliverer, "deliverer");
        REGISTRY.put(domain, deliverer);
    }

    public static void unregister(Address domain, LocalDeliverer deliverer) {
        if (domain == null || deliverer == null) {
            return;
        }
        REGISTRY.remove(domain, deliverer);
    }

    public static LocalDeliverer lookup(Address domain) {
        return domain == null ? null : REGISTRY.get(domain);
    }
}
