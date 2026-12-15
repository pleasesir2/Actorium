package org.playmore.api.verticle.eventbus;

import org.playmore.api.verticle.eventbus.event.Address;

import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 进程内 EventBus 归并域的分片路由注册表。
 * <p>
 * 当某高基数 Actor 域（如 {@code EventBusEntry.PLAYER_INTERNAL_EVENT}）采用「固定 N 个分片 Verticle」
 * 部署模式时，组件启动期在此登记 {@code targetId -> shardSuffix} 映射函数：
 * <ul>
 *   <li>发送侧（{@link org.playmore.api.util.VertxUtil}）继续接收业务级 {@code targetId}（如 {@code roleId}），
 *       底层自动把 EventBus 地址路由到 {@code entry_shardIndex}，并把原始 {@code targetId} 装入
 *       {@link InternalEventEnvelope#targetId()}；</li>
 *   <li>必达激活仍以原始 {@code targetId} 触发（如按 {@code roleId} 查缓存加载玩家），业务零改动；</li>
 *   <li>未注册分片路由的域原样使用 {@code targetId} 作为地址后缀，热路径仅一次 volatile 读判断。</li>
 * </ul>
 */
public final class EventBusShardRegistry {

    @FunctionalInterface
    public interface ShardResolver {
        /**
         * 将业务实体标识（如 roleId 字符串）映射为分片 Verticle 的地址后缀（如 {@code "0"}..{@code "63"}）。
         */
        String resolveShardSuffix(String targetId);
    }

    private static final ConcurrentHashMap<Address, ShardResolver> REGISTRY = new ConcurrentHashMap<>();
    private static volatile boolean hasShards;

    private EventBusShardRegistry() {
    }

    public static void register(Address domainEntry, ShardResolver resolver) {
        Objects.requireNonNull(domainEntry, "domainEntry");
        Objects.requireNonNull(resolver, "resolver");
        REGISTRY.put(domainEntry, resolver);
        hasShards = true;
    }

    public static void unregister(Address domainEntry) {
        if (domainEntry == null) {
            return;
        }
        REGISTRY.remove(domainEntry);
        hasShards = !REGISTRY.isEmpty();
    }

    /**
     * 该域是否已经按分片路由注册。分片域没有无后缀 consumer，{@code publish} 会静默丢失。
     */
    public static boolean isSharded(Address domain) {
        return hasShards && domain != null && REGISTRY.containsKey(domain);
    }

    /**
     * 解析实际 EventBus 投递后缀：已注册分片路由的域返回分片后缀，否则原样返回 {@code targetId}。
     */
    public static String resolveSuffix(Address domainEntry, String targetId) {
        if (!hasShards || domainEntry == null || targetId == null || targetId.isEmpty()) {
            return targetId;
        }
        ShardResolver resolver = REGISTRY.get(domainEntry);
        return resolver == null ? targetId : resolver.resolveShardSuffix(targetId);
    }
}
