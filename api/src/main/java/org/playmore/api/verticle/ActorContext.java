package org.playmore.api.verticle;

import io.vertx.core.Context;
import io.vertx.core.Handler;
import io.vertx.core.Vertx;
import io.vertx.core.impl.ContextInternal;

/**
 * 当前任务绑定的 Actor。
 * <p>
 * 玩家热路径把身份放在该玩家 duplicated {@link Context} 的 {@link #SLOT_KEY} 上
 * （{@code putLocal} / {@code getLocal}，duplicate 私有）。Vert.x 会把
 * {@code setTimer}、{@code onComplete}、{@code executeBlocking}、EventBus reply 和
 * {@code await} 恢复都投回这个 duplicate，业务不用逐个包一层。
 * <p>
 * {@code ThreadLocal} 只覆盖同一条调用栈：{@code await} 恢复后还在，定时器和别的线程
 * complete 的回调上没有。它留下来给单测显式 {@link #bind(Object)}，以及还没有 duplicate 的旧路径。
 * <p>
 * 不用 {@code ContextLocal.registerLocal}：它必须在任何 Vertx 实例创建之前完成，
 * 测试和启动顺序保证不了。{@code getLocal}/{@code putLocal} 在 4.5 上功能相同。
 */
@SuppressWarnings("deprecation")
public final class ActorContext {

    /** duplicate 私有槽位。{@code get}/{@code put} 在 duplicate 与 root 之间是共享的，不能用。 */
    public static final Object SLOT_KEY = new Object();

    private static final ThreadLocal<Object> TL = new ThreadLocal<>();

    private ActorContext() {
    }

    /**
     * 当前任务的 Actor。duplicate 槽位优先；槽位在但主人已退役时返回 {@code null}，
     * 不再落到可能属于别的任务的 {@code ThreadLocal}。
     */
    public static Object current() {
        Context ctx = Vertx.currentContext();
        if (ctx != null) {
            Object slot = ctx.getLocal(SLOT_KEY);
            if (slot instanceof ActorSlot actorSlot) {
                return actorSlot.actor();
            }
        }
        return TL.get();
    }

    /**
     * 槽位还在，但主人已经 {@link ActorSlot#retire()}。
     */
    public static boolean isRetired() {
        Context ctx = Vertx.currentContext();
        if (ctx == null) {
            return false;
        }
        Object slot = ctx.getLocal(SLOT_KEY);
        return slot instanceof ActorSlot actorSlot && actorSlot.actor() == null;
    }

    /**
     * 把 {@code actor} 绑到当前线程，返回先前的值供 {@link #restore(Object)} 还原。
     * 玩家 duplicate 路径不需要它；单测和非 Vert.x 线程仍用这组方法。
     */
    public static Object bind(Object actor) {
        Object previous = TL.get();
        if (actor == null) {
            TL.remove();
        } else {
            TL.set(actor);
        }
        return previous;
    }

    public static void restore(Object previous) {
        if (previous == null) {
            TL.remove();
        } else {
            TL.set(previous);
        }
    }

    /**
     * 兜底包装：duplicate 传播不到的回调（别的 Vertx 实例、自建线程池、没有 Context 的单测）
     * 在执行前把捕获到的槽位写回去。没有玩家身份时原样返回。
     */
    public static <T> Handler<T> wrap(Handler<T> handler) {
        if (handler == null) {
            return null;
        }
        Context current = Vertx.currentContext();
        if (!(current instanceof ContextInternal ctx)) {
            return handler;
        }
        Object slot = ctx.getLocal(SLOT_KEY);
        if (!(slot instanceof ActorSlot)) {
            return handler;
        }
        return event -> {
            Object prev = ctx.getLocal(SLOT_KEY);
            ctx.putLocal(SLOT_KEY, slot);
            try {
                handler.handle(event);
            } finally {
                if (prev == null) {
                    ctx.removeLocal(SLOT_KEY);
                } else {
                    ctx.putLocal(SLOT_KEY, prev);
                }
            }
        };
    }
}
