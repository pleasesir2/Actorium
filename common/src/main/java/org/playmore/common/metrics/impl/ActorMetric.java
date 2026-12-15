package org.playmore.common.metrics.impl;

import org.playmore.common.metrics.Metric;

/**
 * Actor 消息处理相关指标名称。
 *
 * @author playmore
 */
public enum ActorMetric implements Metric {
    /** Actor 消息处理耗时（业务层，区别于 Vert.x 内核的 eventbus 指标） */
    MESSAGE_DURATION("actor.message.duration"),
    /** Actor 消息慢处理计数（超过阈值） */
    MESSAGE_SLOW("actor.message.slow"),
    /** 玩家邮箱溢出或 EventBus 邮箱被丢弃的消息数 */
    MAILBOX_DISCARDED("actor.mailbox.discarded"),
    /** 单玩家邮箱拒绝的次数（容量已满） */
    MAILBOX_OVERFLOW_TOTAL("actor.mailbox.overflow.total"),
    /** 消息从入队到开始执行的等待 */
    MAILBOX_QUEUE_DELAY("actor.mailbox.queue.delay"),
    /** 玩家邮箱排队 + 执行中的条数采样 */
    MAILBOX_SIZE("actor.mailbox.size"),
    /** 旧代玩家 Context 上残留任务被丢弃 */
    MAILBOX_STALE_DROP("actor.mailbox.stale.drop"),
    /** 同一 roleId 在分片内被重复激活，旧实例已强制退役 */
    DUPLICATE_ACTIVATION("actor.duplicate.activation"),
    /** 停服兜底 onStop 失败 */
    SHUTDOWN_FLUSH_FAILED("actor.shutdown.flush.failed"),
    /** @Subscribe/@ExternalSubscribe 方法违规返回 Future 被运行期拦截（doc/54 §5.6） */
    SUBSCRIBE_INVALID_ASYNC_RETURN("actor.subscribe.invalid.async.return");

    private final String name;

    ActorMetric(String name) {
        this.name = name;
    }

    @Override
    public String toString() {
        return name;
    }
}
