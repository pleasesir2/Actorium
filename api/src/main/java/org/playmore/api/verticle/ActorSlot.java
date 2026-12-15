package org.playmore.api.verticle;

import java.util.concurrent.atomic.AtomicReference;

/**
 * 玩家 duplicated Context 上的身份槽。
 * <p>
 * 退役时原子置空：之后从这个 Context 派生的定时器、回调读到 {@code null}，
 * 而不是一个正在 {@code onStop} 的半死对象。令牌用于丢掉上一代实例残留的任务。
 */
public final class ActorSlot {

    private final AtomicReference<Object> ref;
    private final long token;

    public ActorSlot(Object actor, long token) {
        this.ref = new AtomicReference<>(actor);
        this.token = token;
    }

    public Object actor() {
        return ref.get();
    }

    public long token() {
        return token;
    }

    public void retire() {
        ref.set(null);
    }
}
