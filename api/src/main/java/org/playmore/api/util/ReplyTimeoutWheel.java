package org.playmore.api.util;

import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.eventbus.ReplyException;
import io.vertx.core.eventbus.ReplyFailure;
import io.vertx.core.impl.ContextInternal;
import io.vertx.core.impl.VertxInternal;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;

/**
 * 本地直投 request 的应答超时。
 * <p>
 * 一条 100ms 周期任务扫到期格，代替每次 request 的 {@code setTimer}/{@code cancelTimer}。
 * 应答完成时从格子里 O(1) 摘掉，已完成的 Promise 不会被挂满整个超时窗口。
 * 周期任务钉在独立的 event-loop 上，不落在发起请求的玩家 Context 里。
 * <p>
 * 只服务绕过 EventBus 的那条 Promise。EventBus {@code request} 仍用 {@code DeliveryOptions.sendTimeout}。
 * 超时长于一轮（12.7 秒）时退回单次 {@code setTimer}，避免两轮到期撞进同一格。
 */
final class ReplyTimeoutWheel {

    static final long TICK_MS = 100L;
    private static final int WHEEL_SIZE = 128;
    private static final long MAX_WHEEL_MS = (WHEEL_SIZE - 1) * TICK_MS;

    private static final ReplyTimeoutWheel INSTANCE = new ReplyTimeoutWheel();

    private final Bucket[] buckets = new Bucket[WHEEL_SIZE];
    private final ConcurrentLinkedQueue<Node> pending = new ConcurrentLinkedQueue<>();
    private final Object startLock = new Object();

    private volatile Vertx bound;
    /** 已经扫过的绝对格号。只由周期任务写入。 */
    private long cursorSlot;

    private ReplyTimeoutWheel() {
        for (int i = 0; i < buckets.length; i++) {
            buckets[i] = new Bucket();
        }
    }

    static void schedule(Vertx vertx, Promise<Object> promise, long timeoutMs) {
        if (promise == null) {
            return;
        }
        if (timeoutMs <= 0L || vertx == null) {
            promise.tryFail(timeoutFailure(timeoutMs));
            return;
        }
        if (timeoutMs > MAX_WHEEL_MS) {
            armOneShot(vertx, promise, timeoutMs);
            return;
        }
        INSTANCE.ensureStarted(vertx);
        long deadline = System.currentTimeMillis() + timeoutMs;
        Node node = new Node(promise, deadline, timeoutMs);
        INSTANCE.pending.offer(node);
        promise.future().onComplete(ar -> {
            node.cancelled = true;
            INSTANCE.unlinkIfLinked(node);
        });
    }

    private void ensureStarted(Vertx vertx) {
        if (bound == vertx) {
            return;
        }
        synchronized (startLock) {
            if (bound == vertx) {
                return;
            }
            discardPending(timeoutFailure(0L));
            bound = vertx;
            cursorSlot = System.currentTimeMillis() / TICK_MS;
            ContextInternal loop = ((VertxInternal) vertx).createEventLoopContext();
            loop.runOnContext(v -> {
                if (bound != vertx) {
                    return;
                }
                vertx.setPeriodic(TICK_MS, id -> {
                    if (bound != vertx) {
                        try {
                            vertx.cancelTimer(id);
                        } catch (Throwable ignored) {
                            // 旧 Vertx 关闭后定时器不再触发
                        }
                        return;
                    }
                    onTick(System.currentTimeMillis());
                });
            });
        }
    }

    private void onTick(long now) {
        List<Node> dueNow = null;
        Node node;
        while ((node = pending.poll()) != null) {
            if (node.cancelled) {
                continue;
            }
            long slot = (node.deadlineMs + TICK_MS - 1L) / TICK_MS;
            if (slot <= cursorSlot) {
                if (node.deadlineMs <= now) {
                    if (dueNow == null) {
                        dueNow = new ArrayList<>(4);
                    }
                    dueNow.add(node);
                    continue;
                }
                slot = cursorSlot + 1L;
            }
            if (slot - cursorSlot >= WHEEL_SIZE) {
                if (dueNow == null) {
                    dueNow = new ArrayList<>(4);
                }
                dueNow.add(node);
                continue;
            }
            node.bucket = (int) (slot & (WHEEL_SIZE - 1));
            link(node);
            if (node.cancelled) {
                unlinkIfLinked(node);
            }
        }
        long current = now / TICK_MS;
        long from = cursorSlot + 1L;
        if (current >= from) {
            if (current - from >= WHEEL_SIZE) {
                from = current - WHEEL_SIZE + 1L;
            }
            for (long slot = from; slot <= current; slot++) {
                expire(buckets[(int) (slot & (WHEEL_SIZE - 1))], now);
            }
            cursorSlot = current;
        }
        fail(dueNow);
    }

    private void expire(Bucket bucket, long now) {
        List<Node> due = null;
        synchronized (bucket.lock) {
            Node node = bucket.head.next;
            while (node != bucket.head) {
                Node next = node.next;
                if (node.deadlineMs <= now) {
                    unlinkLocked(node);
                    if (due == null) {
                        due = new ArrayList<>(4);
                    }
                    due.add(node);
                }
                node = next;
            }
        }
        fail(due);
    }

    private static void fail(List<Node> due) {
        if (due == null) {
            return;
        }
        for (int i = 0; i < due.size(); i++) {
            Node node = due.get(i);
            node.promise.tryFail(timeoutFailure(node.timeoutMs));
        }
    }

    private void link(Node node) {
        Bucket bucket = buckets[node.bucket];
        synchronized (bucket.lock) {
            if (node.linked || node.cancelled) {
                return;
            }
            Node tail = bucket.head.prev;
            node.next = bucket.head;
            node.prev = tail;
            tail.next = node;
            bucket.head.prev = node;
            node.linked = true;
        }
    }

    private void unlinkIfLinked(Node node) {
        int bucketIndex = node.bucket;
        if (bucketIndex < 0) {
            return;
        }
        Bucket bucket = buckets[bucketIndex];
        synchronized (bucket.lock) {
            unlinkLocked(node);
        }
    }

    private static void unlinkLocked(Node node) {
        if (!node.linked) {
            return;
        }
        node.prev.next = node.next;
        node.next.prev = node.prev;
        node.prev = null;
        node.next = null;
        node.linked = false;
    }

    private void discardPending(Throwable cause) {
        Node node;
        while ((node = pending.poll()) != null) {
            node.cancelled = true;
            node.promise.tryFail(cause);
        }
        for (Bucket bucket : buckets) {
            List<Node> left = null;
            synchronized (bucket.lock) {
                Node current = bucket.head.next;
                while (current != bucket.head) {
                    Node next = current.next;
                    unlinkLocked(current);
                    current.cancelled = true;
                    if (left == null) {
                        left = new ArrayList<>(4);
                    }
                    left.add(current);
                    current = next;
                }
            }
            fail(left);
        }
    }

    private static void armOneShot(Vertx vertx, Promise<Object> promise, long timeoutMs) {
        if (vertx == null) {
            promise.tryFail(timeoutFailure(timeoutMs));
            return;
        }
        long timerId = vertx.setTimer(timeoutMs, id -> promise.tryFail(timeoutFailure(timeoutMs)));
        promise.future().onComplete(ar -> vertx.cancelTimer(timerId));
    }

    static ReplyException timeoutFailure(long timeoutMs) {
        return new ReplyException(ReplyFailure.TIMEOUT,
                "Timed out after waiting " + timeoutMs + "(ms) for a reply");
    }

    private static final class Bucket {
        final Object lock = new Object();
        final Node head = Node.sentinel();

        Bucket() {
            head.next = head;
            head.prev = head;
        }
    }

    private static final class Node {
        final Promise<Object> promise;
        final long deadlineMs;
        final long timeoutMs;
        volatile boolean cancelled;
        int bucket = -1;
        Node prev;
        Node next;
        boolean linked;

        Node(Promise<Object> promise, long deadlineMs, long timeoutMs) {
            this.promise = promise;
            this.deadlineMs = deadlineMs;
            this.timeoutMs = timeoutMs;
        }

        static Node sentinel() {
            return new Node(null, 0L, 0L);
        }
    }
}
