package org.playmore.game.domain.logic.shared;

import org.playmore.common.config.AppConfig;

import java.util.concurrent.atomic.AtomicReference;

/**
 * 玩家分片路由器 —— 把 {@code roleId} 哈希映射到固定 N 个 {@code PlayerShardActor} 分片 Verticle。
 * <p>
 * 对标 {@link org.playmore.api.verticle.db.MongoShardRouter}：
 * <ul>
 *   <li>全进程仅部署固定 N 个常驻 {@code PlayerShardActor}（默认 {@value #DEFAULT_SHARD_COUNT}），
 *       替代「每玩家一个 Verticle + Deployment + EventBus Consumer」的重壳模型；</li>
 *   <li>同一 {@code roleId} 恒定路由到同一个分片 Verticle，且分片后缀字符串数组启动期预构建，
 *       热路径零 {@code Integer.toString} 分配；</li>
 *   <li>通过 {@link org.playmore.api.verticle.eventbus.EventBusShardRegistry} 透明接入
 *       {@code VertxUtil}，全仓既有业务调用点无需感知分片存在。</li>
 * </ul>
 */
public final class PlayerShardRouter {

    /**
     * 玩家分片数配置键（启动后不可变；变更会改变所有 roleId 的分片归属）。
     */
    public static final String CONFIG_SHARD_COUNT = "player.shard-count";

    /** 默认分片数：64 个常驻虚拟线程 Verticle，单分片承接 300~500 活跃玩家。 */
    public static final int DEFAULT_SHARD_COUNT = 64;

    /** 不可变后缀数组快照（{@code suffixes.length == shardCount}），final + AtomicReference 满足 shared 作用域线程安全约束。 */
    private static final AtomicReference<String[]> SHARD_SUFFIXES = new AtomicReference<>();

    private PlayerShardRouter() {
    }

    /**
     * 当前玩家分片总数。
     */
    public static int shardCount() {
        return ensureSuffixes().length;
    }

    private static String[] ensureSuffixes() {
        String[] existing = SHARD_SUFFIXES.get();
        if (existing != null) {
            return existing;
        }
        int count = Math.max(1, AppConfig.getInt(CONFIG_SHARD_COUNT, DEFAULT_SHARD_COUNT));
        String[] created = buildSuffixes(count);
        if (SHARD_SUFFIXES.compareAndSet(null, created)) {
            return created;
        }
        return SHARD_SUFFIXES.get();
    }

    private static String[] buildSuffixes(int count) {
        String[] suffixes = new String[count];
        for (int i = 0; i < count; i++) {
            suffixes[i] = Integer.toString(i);
        }
        return suffixes;
    }

    /**
     * 计算指定 {@code roleId} 归属的分片下标 {@code [0, shardCount)}。
     */
    public static int shardOf(long roleId) {
        int count = ensureSuffixes().length;
        if (count == 1) {
            return 0;
        }
        return Math.floorMod(Long.hashCode(roleId), count);
    }

    /**
     * 返回指定分片下标对应的预缓存地址后缀字符串（零分配）。
     */
    public static String suffixOfShard(int shardIndex) {
        return ensureSuffixes()[shardIndex];
    }

    /**
     * 将业务侧传入的 {@code targetId}（roleId 数字串）解析为分片后缀字符串。
     * 供 {@link org.playmore.api.verticle.eventbus.EventBusShardRegistry} 注册使用。
     */
    public static String shardSuffix(String targetId) {
        String[] suffixes = ensureSuffixes();
        int count = suffixes.length;
        if (count == 1 || targetId == null || targetId.isEmpty()) {
            return suffixes[0];
        }
        int shardIndex;
        try {
            shardIndex = Math.floorMod(Long.hashCode(Long.parseLong(targetId)), count);
        } catch (NumberFormatException e) {
            shardIndex = Math.floorMod(targetId.hashCode(), count);
        }
        return suffixes[shardIndex];
    }

    /** 仅供单测在启动前设置分片数。 */
    public static void configureForTest(int count) {
        SHARD_SUFFIXES.set(buildSuffixes(Math.max(1, count)));
    }

    /** 仅供单测清理静态缓存。 */
    public static void resetForTest() {
        SHARD_SUFFIXES.set(null);
    }
}
