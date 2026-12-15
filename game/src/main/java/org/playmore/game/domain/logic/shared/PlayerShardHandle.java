package org.playmore.game.domain.logic.shared;

import io.vertx.core.Future;
import io.vertx.core.json.JsonObject;
import org.playmore.common.transport.proto.PbChannelId;

/**
 * 玩家分片 Verticle 的跨作用域安全句柄（驻留 {@code shared}，实现驻留 {@code playerservice}）。
 * <p>
 * 保证 {@code PlayerManagerComponent}（{@code shared} 作用域）绝不持有 {@code PlayerActor}
 * 对象引用，从编译期彻底阻断跨线程误改玩家内存状态；所有玩家实例的创建、激活与退役均严格在
 * 分片 Verticle 自身虚拟线程上下文内完成。
 */
public interface PlayerShardHandle {

    /** 分片下标 {@code [0, shardCount)}。 */
    int shardIndex();

    /**
     * 在本分片 Context 内创建并激活玩家实体，返回单调递增的激活代际令牌（防 ABA 误退役）。
     */
    Future<Long> activatePlayer(long roleId, JsonObject snapshot, PbChannelId channelId, boolean newRole);

    /**
     * 在本分片 Context 内安全退役指定令牌对应的玩家实体（等待在途消息排空 → {@code onStop()} 落盘 → 移除）。
     */
    Future<Void> deactivatePlayer(long roleId, long activationToken);
}
