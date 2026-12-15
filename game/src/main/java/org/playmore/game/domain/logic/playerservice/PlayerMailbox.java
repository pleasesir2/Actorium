package org.playmore.game.domain.logic.playerservice;

import io.vertx.core.Context;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.core.impl.ContextInternal;
import org.playmore.api.verticle.eventbus.InternalEventEnvelope;
import org.playmore.api.verticle.eventbus.LocalDeliveryRegistry;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.ActorMetric;

import java.time.Duration;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 单个玩家的有界邮箱。
 * <p>
 * 三个不变量：
 * <ul>
 *   <li>有界：排队 + 执行中 + {@code await} 挂起中的条数不超过 capacity，超出立即 {@code OVERFLOW}；</li>
 *   <li>公平：任一时刻本玩家在 TaskQueue 里尚未开始的任务最多 1 个，邻居不会被连续的同玩家消息堵住；</li>
 *   <li>可重入：执行本条之前先把下一条排到队尾，本条 {@code await} 挂起时同玩家的下一条能跑。</li>
 * </ul>
 * 全部 {@code runOnContext} 都打在该玩家的 duplicate 上，派生回调才能带回这个玩家。
 */
public final class PlayerMailbox implements Handler<Void> {

    /**
     * 在玩家 duplicate 上执行一条已出队的消息。
     */
    @FunctionalInterface
    public interface Executor {
        void execute(PlayerMailbox mailbox, Item item);
    }

    /**
     * 邮箱里的一条消息。{@code reply} 为 {@code null} 表示不需要应答。
     */
    public record Item(InternalEventEnvelope envelope, Promise<Object> reply, long enqueueNanos) {
    }

    private final ContextInternal context;
    private final PlayerActor actor;
    private final int capacity;
    private final Executor executor;
    private final ConcurrentLinkedQueue<Item> queue = new ConcurrentLinkedQueue<>();
    private final AtomicInteger size = new AtomicInteger();
    private final AtomicInteger scheduled = new AtomicInteger();
    private volatile boolean closed;
    private volatile boolean retired;
    private final AtomicReference<Promise<Void>> idlePromise = new AtomicReference<>();

    public PlayerMailbox(ContextInternal context, PlayerActor actor, int capacity, Executor executor) {
        if (context == null || executor == null) {
            throw new IllegalArgumentException("context/executor 不能为空");
        }
        if (capacity < 1) {
            throw new IllegalArgumentException("capacity 必须 >= 1");
        }
        this.context = context;
        this.actor = actor;
        this.capacity = capacity;
        this.executor = executor;
    }

    public PlayerActor actor() {
        return actor;
    }

    public Context context() {
        return context;
    }

    public boolean isClosed() {
        return closed;
    }

    public boolean isRetired() {
        return retired;
    }

    int scheduledFlag() {
        return scheduled.get();
    }

    int size() {
        return size.get();
    }

    /**
     * 任意线程可调用。已关闭返回 {@code NOT_ACTIVE}；超过容量返回 {@code OVERFLOW} 并计指标。
     */
    public LocalDeliveryRegistry.Result offer(InternalEventEnvelope envelope, Promise<Object> reply) {
        if (closed || retired) {
            return LocalDeliveryRegistry.Result.NOT_ACTIVE;
        }
        if (size.incrementAndGet() > capacity) {
            releaseSlot();
            MetricsManager.increment(ActorMetric.MAILBOX_DISCARDED, "reason", "overflow");
            MetricsManager.increment(ActorMetric.MAILBOX_OVERFLOW_TOTAL);
            return LocalDeliveryRegistry.Result.OVERFLOW;
        }
        if (closed || retired) {
            releaseSlot();
            return LocalDeliveryRegistry.Result.NOT_ACTIVE;
        }
        queue.offer(new Item(envelope, reply, System.nanoTime()));
        if (scheduled.compareAndSet(0, 1)) {
            context.runOnContext(this);
        }
        return LocalDeliveryRegistry.Result.ACCEPTED;
    }

    public void close() {
        closed = true;
    }

    /**
     * 退役回滚：只在还没 {@link #markRetired()} 时重新接收消息。
     */
    public void reopen() {
        if (!retired) {
            closed = false;
        }
    }

    public void markRetired() {
        retired = true;
        closed = true;
    }

    /**
     * 已入队和执行中的消息归零后完成。当前已经是 0 则返回 {@code null}。
     */
    public io.vertx.core.Future<Void> idleFutureOrNull() {
        if (size.get() == 0) {
            return null;
        }
        Promise<Void> created = Promise.promise();
        idlePromise.set(created);
        if (size.get() == 0) {
            created.tryComplete();
        }
        return created.future();
    }

    @Override
    public void handle(Void event) {
        Item item = queue.poll();
        if (item == null) {
            scheduled.set(0);
            if (!queue.isEmpty() && scheduled.compareAndSet(0, 1)) {
                context.runOnContext(this);
            }
            return;
        }
        if (!queue.isEmpty()) {
            context.runOnContext(this);
        } else {
            scheduled.set(0);
        }
        try {
            executor.execute(this, item);
        } finally {
            releaseSlot();
            MetricsManager.record(ActorMetric.MAILBOX_SIZE, size.get());
        }
    }

    private void releaseSlot() {
        if (size.decrementAndGet() == 0) {
            Promise<Void> idle = idlePromise.get();
            if (idle != null) {
                idle.tryComplete();
            }
        }
    }

    static Duration queueDelay(Item item) {
        long nanos = System.nanoTime() - item.enqueueNanos();
        return Duration.ofNanos(Math.max(0L, nanos));
    }
}
