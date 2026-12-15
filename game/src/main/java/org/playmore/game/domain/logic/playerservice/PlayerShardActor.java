package org.playmore.game.domain.logic.playerservice;

import io.vertx.core.Context;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.eventbus.Message;
import io.vertx.core.eventbus.ReplyException;
import io.vertx.core.eventbus.ReplyFailure;
import io.vertx.core.impl.ContextInternal;
import io.vertx.core.json.JsonObject;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.api.config.AppContext;
import org.playmore.api.util.VertxUtil;
import org.playmore.api.verticle.ActorContext;
import org.playmore.api.verticle.ActorSlot;
import org.playmore.api.verticle.BaseVerticle;
import org.playmore.api.verticle.eventbus.InternalEventEnvelope;
import org.playmore.api.verticle.eventbus.LocalDeliveryRegistry;
import org.playmore.api.verticle.eventbus.SubscribeDispatcher;
import org.playmore.api.verticle.eventbus.event.Address;
import org.playmore.api.verticle.eventbus.event.impl.EventBusEntry;
import org.playmore.api.verticle.manager.ExternalEventManager;
import org.playmore.common.config.AppConfig;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.ActorMetric;
import org.playmore.common.msg.ChannelId;
import org.playmore.common.transport.grpc.tracing.ContextSnapshot;
import org.playmore.common.transport.proto.PbChannelId;
import org.playmore.common.util.PmFuture;
import org.playmore.game.domain.logic.playerservice.role.Account;
import org.playmore.game.domain.logic.shared.PlayerShardHandle;
import org.playmore.game.domain.logic.shared.PlayerShardRouter;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * 玩家分片 Verticle —— 固定 N 个常驻 Verticle 按 {@code roleId} 哈希托管全服 {@link PlayerActor}。
 * <p>
 * 驻留 {@code playerservice} 作用域：所有 {@link PlayerActor} 实例的构造、激活、业务处理与退役均严格在
 * 所属分片 Verticle 的虚拟线程上下文中完成，{@code shared} 作用域只持有 {@link PlayerShardHandle}，
 * 编译期即隔绝跨线程直碰玩家状态。
 */
public class PlayerShardActor extends BaseVerticle implements PlayerShardHandle {

    private static final Logger log = LogManager.getLogger(PlayerShardActor.class);

    /** 分片级 EventBus consumer 邮箱默认上限。只限制回退路径，热路径走玩家邮箱。 */
    private static final int DEFAULT_SHARD_MAILBOX_SIZE = 8192;

    /**
     * EventBus 回退路径上的单玩家在途上限。热路径的隔离由 {@code player.shard.mailbox.capacity} 负责，
     * 分片内同一时刻真正占着 TaskQueue 的通常只有正在执行的那一条。
     */
    private static final int DEFAULT_MAX_IN_FLIGHT_PER_PLAYER = 256;

    private static final int DEFAULT_MAILBOX_CAPACITY = 1024;

    /** 全局单调递增的玩家激活代际令牌（防 ABA 误退役）。 */
    private static final AtomicLong ACTIVATION_TOKEN_SEQ = new AtomicLong(1L);

    private static final Object DELIVERER_LOCK = new Object();
    private static int delivererRefs;

    /**
     * 本进程 roleId → 邮箱。直投发生在调用方线程，不能读分片线程独占的 HashMap。
     */
    private static final ConcurrentHashMap<Long, PlayerMailbox> MAILBOX_INDEX = new ConcurrentHashMap<>();

    private static final LocalDeliveryRegistry.LocalDeliverer PLAYER_DELIVERER = PlayerShardActor::deliverLocal;

    private final int shardIndex;
    private final int maxInFlightPerPlayer;
    private final int mailboxCapacity;
    private final SubscribeDispatcher playerDispatcher;

    /**
     * 本分片托管的活跃玩家表（仅在本分片 Vert.x Context 上同步读写）。
     */
    private final Map<Long, PlayerActor> players = new HashMap<>(512);

    /** 与 {@link #players} 同生命周期，供本分片在自己的线程上按 roleId 找到邮箱。 */
    private final Map<Long, PlayerMailbox> mailboxes = new HashMap<>(512);

    public PlayerShardActor(int shardIndex) {
        this.shardIndex = shardIndex;
        this.maxInFlightPerPlayer = Math.max(1,
                AppConfig.getInt("player.shard.max-in-flight-per-player", DEFAULT_MAX_IN_FLIGHT_PER_PLAYER));
        this.mailboxCapacity = Math.max(1,
                AppConfig.getInt("player.shard.mailbox.capacity", DEFAULT_MAILBOX_CAPACITY));
        this.playerDispatcher = BaseVerticle.loadDispatcherFor(PlayerActor.class);
    }

    static boolean mailboxIndexed(long roleId) {
        return MAILBOX_INDEX.containsKey(roleId);
    }

    private static LocalDeliveryRegistry.Result deliverLocal(String targetId, InternalEventEnvelope env,
                                                             Promise<Object> reply) {
        if (targetId == null || targetId.isEmpty()) {
            return LocalDeliveryRegistry.Result.FALLBACK;
        }
        final long roleId;
        try {
            roleId = Long.parseLong(targetId);
        } catch (NumberFormatException e) {
            return LocalDeliveryRegistry.Result.NOT_ACTIVE;
        }
        PlayerMailbox mailbox = MAILBOX_INDEX.get(roleId);
        if (mailbox == null) {
            return LocalDeliveryRegistry.Result.FALLBACK;
        }
        return mailbox.offer(env, reply);
    }

    @Override
    public int shardIndex() {
        return shardIndex;
    }

    public boolean isRunning() {
        return context != null && vertx != null;
    }

    public int playerCount() {
        return players.size();
    }

    @Override
    protected String uniqueAddress() {
        return PlayerShardRouter.suffixOfShard(shardIndex);
    }

    @Override
    protected Address internalEventEntry() {
        return EventBusEntry.PLAYER_INTERNAL_EVENT;
    }

    @Override
    protected boolean enableMgmtBroadcastConsumer() {
        // PlayerActor 域仅走归并路由（热更新增方法走 CLASS_EXTERNAL_ROUTE_REGISTRY），不挂共享广播地址
        return false;
    }

    @Override
    protected void registerExternal() {
        if (!AppContext.isInitialized()) {
            return;
        }
        ExternalEventManager manager = AppContext.getBean(ExternalEventManager.class);
        // 幂等登记 PlayerActor$$SubscribeDispatcher 的热更 static setter（跨 64 分片仅首次生效）
        playerDispatcher.registerExternal(null, manager);
    }

    @Override
    public void start() throws Exception {
        super.start();
        synchronized (DELIVERER_LOCK) {
            if (delivererRefs++ == 0) {
                LocalDeliveryRegistry.register(EventBusEntry.PLAYER_INTERNAL_EVENT, PLAYER_DELIVERER);
            }
        }
    }

    @Override
    public void stop(Promise<Void> stopPromise) {
        synchronized (DELIVERER_LOCK) {
            if (delivererRefs > 0 && --delivererRefs == 0) {
                LocalDeliveryRegistry.unregister(EventBusEntry.PLAYER_INTERNAL_EVENT, PLAYER_DELIVERER);
            }
        }

        long timeoutMs = AppConfig.getLong("player.shard.stop-drain-timeout-ms", 10_000L);
        List<Future<Void>> futures = new ArrayList<>(players.size());
        for (PlayerActor player : new ArrayList<>(players.values())) {
            futures.add(drainAndStop(player, timeoutMs));
        }

        Future.join(futures).onComplete(ar -> {
            players.clear();
            mailboxes.clear();
            try {
                super.stop();
                stopPromise.complete();
            } catch (Exception e) {
                stopPromise.fail(e);
            }
        });
    }

    private Future<Void> drainAndStop(PlayerActor p, long timeoutMs) {
        Promise<Void> done = ((ContextInternal) context).promise();
        context.runOnContext(v -> {
            p.beginDeactivate();
            PlayerMailbox mb = p.mailbox();
            if (mb != null) {
                mb.close();
            }

            try {
                Future<Void> idle = mb == null ? null : mb.idleFutureOrNull();
                if (idle != null && !idle.isComplete()) {
                    PmFuture.await(idle, timeoutMs, TimeUnit.MILLISECONDS);
                }
                Future<Void> drain = p.drainFutureOrNull();
                if (drain != null && !drain.isComplete()) {
                    PmFuture.await(drain, timeoutMs, TimeUnit.MILLISECONDS);
                }
            } catch (Throwable t) {
                log.error("停服排空时, 强制 onStop, roleId: {}", p.getRoleId(), t);
                MetricsManager.increment(ActorMetric.SHUTDOWN_FLUSH_FAILED);
            }

            runOnPlayerCtx(p, p::onStop).onComplete(ar -> {
                if (ar.failed()) {
                    log.error("停服兜底 onStop 失败, roleId: {}", p.getRoleId(), ar.cause());
                    MetricsManager.increment(ActorMetric.SHUTDOWN_FLUSH_FAILED);
                }
                MAILBOX_INDEX.remove(p.getRoleId(), mb);
                if (mb != null) {
                    mb.markRetired();
                }
                p.unbindShard();
                done.complete();
            });
        });
        return done.future();
    }

    private Future<Void> runOnPlayerCtx(PlayerActor p, Runnable r) {
        ContextInternal dup = p.ctx();
        if (dup == null) {
            try {
                r.run();
                return Future.succeededFuture();
            } catch (Throwable t) {
                return Future.failedFuture(t);
            }
        }

        Promise<Void> pr = Promise.promise();
        dup.runOnContext(v -> {
            try {
                r.run();
                pr.complete();
            } catch (Throwable t) {
                pr.fail(t);
            }
        });
        return pr.future();
    }

    @Override
    protected boolean allowAsyncTakeover() {
        return true;
    }

    @Override
    protected int maxBufferedMessages() {
        return AppConfig.getInt("vertx.mailbox." + PlayerShardActor.class.getSimpleName(),
                DEFAULT_SHARD_MAILBOX_SIZE);
    }

    // ======================== PlayerShardHandle（分片本地生命周期，零 deployVerticle） ========================

    @Override
    public Future<Long> activatePlayer(long roleId, JsonObject snapshot, PbChannelId channelId, boolean newRole) {
        Account account = new Account();
        if (channelId != null && !channelId.getChannelId().isEmpty()) {
            account.setChannelId(new ChannelId(channelId.getChannelId(), channelId.getGatewayServerId()));
        }
        PlayerActor actor = new PlayerActor(roleId, account);
        actor.setInitDoc(snapshot);
        actor.setNewRole(newRole);
        if (newRole || account.getChannelId() != null) {
            log.info("PlayerActor 激活前直写上下文, roleId: {}, shard: {}, channelId: {}, newRole: {}",
                    roleId, shardIndex, account.getChannelId(), newRole);
        }
        return activateActorInstance(actor);
    }

    /**
     * 在该玩家的 duplicated Context 上激活并登记。返回激活令牌。
     * {@code onStart} 必须跑在 duplicate 上，否则它挂的定时器会落回分片 root。
     */
    public Future<Long> activateActorInstance(PlayerActor actor) {
        Context ctx = this.context;
        if (ctx == null) {
            return Future.failedFuture(new IllegalStateException(
                    "PlayerShardActor 尚未就绪, shard=" + shardIndex));
        }
        Promise<Long> promise = ((ContextInternal) ctx).promise();
        long token = ACTIVATION_TOKEN_SEQ.getAndIncrement();
        ctx.runOnContext(v -> {
            long roleId = actor.getRoleId();
            PlayerActor previous = players.put(roleId, actor);
            if (previous != null && previous != actor) {
                retirePrevious(roleId, previous, token);
            }
            ContextInternal dup = ((ContextInternal) ctx).duplicate();
            PlayerMailbox mailbox = new PlayerMailbox(dup, actor, mailboxCapacity, this::executeItem);
            actor.bindShard(this, token, dup, mailbox);
            dup.runOnContext(ignored -> {
                try {
                    actor.onStart();
                    promise.complete(token);
                } catch (Throwable t) {
                    players.remove(roleId, actor);
                    mailboxes.remove(roleId, mailbox);
                    MAILBOX_INDEX.remove(roleId, mailbox);
                    mailbox.markRetired();
                    actor.unbindShard();
                    promise.fail(t);
                }
            });
            mailboxes.put(roleId, mailbox);
            MAILBOX_INDEX.put(roleId, mailbox);
        });
        return promise.future();
    }

    private void retirePrevious(long roleId, PlayerActor previous, long newToken) {
        log.error("分片内出现重复激活，旧实例强制退役, roleId: {}, shard: {}, oldToken: {}, newToken: {}",
                roleId, shardIndex, previous.activationToken(), newToken);
        MetricsManager.increment(ActorMetric.DUPLICATE_ACTIVATION);
        previous.beginDeactivate();
        PlayerMailbox previousMailbox = previous.mailbox();
        if (previousMailbox != null) {
            previousMailbox.close();
            mailboxes.remove(roleId, previousMailbox);
            MAILBOX_INDEX.remove(roleId, previousMailbox);
        }
        ContextInternal previousCtx = previous.ctx();
        if (previousCtx != null) {
            previousCtx.runOnContext(ignored -> finishRetire(roleId, previous));
        } else {
            finishRetire(roleId, previous);
        }
    }

    private void finishRetire(long roleId, PlayerActor previous) {
        try {
            previous.onStop();
        } catch (Throwable t) {
            log.error("旧实例退役失败, roleId: {}", roleId, t);
        } finally {
            PlayerMailbox previousMailbox = previous.mailbox();
            if (previousMailbox != null) {
                previousMailbox.markRetired();
            }
            previous.unbindShard();
        }
    }

    @Override
    public Future<Void> deactivatePlayer(long roleId, long activationToken) {
        Context ctx = this.context;
        if (ctx == null) {
            return Future.succeededFuture();
        }
        Promise<Void> promise = ((ContextInternal) ctx).promise();
        ctx.runOnContext(v -> {
            PlayerActor current = players.get(roleId);
            if (current == null || (activationToken > 0L && current.activationToken() != activationToken)) {
                promise.complete();
                return;
            }
            current.beginDeactivate();
            PlayerMailbox mailbox = current.mailbox();
            if (mailbox != null) {
                mailbox.close();
            }
            try {
                Future<Void> idle = mailbox == null ? null : mailbox.idleFutureOrNull();
                if (idle != null && !idle.isComplete()) {
                    PmFuture.await(idle);
                }
                Future<Void> drain = current.drainFutureOrNull();
                if (drain != null && !drain.isComplete()) {
                    PmFuture.await(drain);
                }
                ContextInternal dup = current.ctx();
                if (dup != null) {
                    Promise<Void> stopped = Promise.promise();
                    dup.runOnContext(ignored -> {
                        try {
                            current.onStop();
                            stopped.complete();
                        } catch (Throwable t) {
                            stopped.fail(t);
                        }
                    });
                    PmFuture.await(stopped.future());
                } else {
                    current.onStop();
                }
                players.remove(roleId, current);
                if (mailbox != null) {
                    mailboxes.remove(roleId, mailbox);
                    MAILBOX_INDEX.remove(roleId, mailbox);
                    mailbox.markRetired();
                }
                current.unbindShard();
                promise.complete();
            } catch (Throwable t) {
                // 存档与本地 WAL 均未收下数据：保留在分片表内并解除 deactivating，供退役屏障重试
                current.abortDeactivate();
                if (mailbox != null) {
                    mailbox.reopen();
                }
                promise.fail(t);
            }
        });
        return promise.future();
    }

    /**
     * 在本分片 Context 中对指定玩家执行回调（供同包测试与诊断使用）。
     */
    public Future<Void> runOnPlayer(long roleId, Consumer<PlayerActor> action) {
        Context ctx = this.context;
        if (ctx == null) {
            return Future.failedFuture(new IllegalStateException(
                    "PlayerShardActor 尚未就绪, shard=" + shardIndex));
        }
        Promise<Void> promise = ((ContextInternal) ctx).promise();
        ctx.runOnContext(v -> {
            PlayerActor player = players.get(roleId);
            if (player == null || player.ctx() == null) {
                promise.fail(new IllegalStateException("PlayerActor 不在分片内, roleId=" + roleId));
                return;
            }
            player.ctx().runOnContext(ignored -> {
                player.enterMessage();
                try {
                    action.accept(player);
                    promise.tryComplete();
                } catch (Throwable t) {
                    promise.tryFail(t);
                } finally {
                    player.exitMessage();
                }
            });
        });
        return promise.future();
    }

    // ======================== 归并消息分发热路径 ========================

    @Override
    protected Object dispatchEvent(Message<Object> message, Address eventAddress,
                                   Object payload, String targetId) throws Throwable {
        if (targetId == null || targetId.isEmpty()) {
            log.warn("PlayerShardActor 收到缺少 roleId 的消息, shard: {}, address: {}", shardIndex, eventAddress);
            if (message.replyAddress() != null) {
                throw new ReplyException(ReplyFailure.NO_HANDLERS, "missing roleId for " + eventAddress);
            }
            return null;
        }

        final long roleId;
        try {
            roleId = Long.parseLong(targetId);
        } catch (NumberFormatException e) {
            log.warn("PlayerShardActor 收到非法 roleId: {}, shard: {}, address: {}", targetId, shardIndex, eventAddress);
            if (message.replyAddress() != null) {
                throw new ReplyException(ReplyFailure.NO_HANDLERS, "invalid roleId: " + targetId);
            }
            return null;
        }

        PlayerActor player = players.get(roleId);
        if (player == null || player.isDeactivating()) {
            if (message.replyAddress() != null) {
                throw new ReplyException(ReplyFailure.NO_HANDLERS,
                        "PlayerActor not active: roleId=" + roleId + ", shard=" + shardIndex);
            }
            if (log.isDebugEnabled()) {
                log.debug("忽略非活跃玩家的 fire-and-forget 消息, roleId: {}, shard: {}, address: {}",
                        roleId, shardIndex, eventAddress);
            }
            return null;
        }

        PlayerMailbox mailbox = mailboxes.get(roleId);
        if (mailbox == null || mailbox.isClosed()) {
            if (message.replyAddress() != null) {
                throw new ReplyException(ReplyFailure.NO_HANDLERS,
                        "PlayerActor not active: roleId=" + roleId + ", shard=" + shardIndex);
            }
            return null;
        }
        if (player.inFlightCount() >= maxInFlightPerPlayer) {
            MetricsManager.increment(ActorMetric.MAILBOX_DISCARDED,
                    "address", EventBusEntry.PLAYER_INTERNAL_EVENT.getAddress());
            log.warn("单玩家在途消息超限，丢弃消息以隔离同分片邻居, roleId: {}, shard: {}, inFlight: {}, address: {}",
                    roleId, shardIndex, player.inFlightCount(), eventAddress);
            if (message.replyAddress() != null) {
                throw new ReplyException(ReplyFailure.RECIPIENT_FAILURE, 503,
                        "player in-flight limit reached: roleId=" + roleId);
            }
            return null;
        }

        Object body = message.body();
        InternalEventEnvelope envelope = body instanceof InternalEventEnvelope existing
                ? existing
                : new InternalEventEnvelope(eventAddress, payload, targetId, ContextSnapshot.noop(), null);
        Promise<Object> bridge = null;
        if (message.replyAddress() != null) {
            bridge = ((ContextInternal) context).promise();
            bridge.future().onComplete(ar -> {
                if (ar.succeeded()) {
                    message.reply(ar.result(), VertxUtil.buildOptions());
                } else {
                    Throwable cause = ar.cause();
                    if (cause instanceof ReplyException replyEx) {
                        message.fail(replyEx.failureCode(), replyEx.getMessage());
                    } else {
                        message.reply(cause);
                    }
                }
            });
        }
        LocalDeliveryRegistry.Result result = mailbox.offer(envelope, bridge);
        if (result != LocalDeliveryRegistry.Result.ACCEPTED) {
            if (message.replyAddress() != null) {
                throw result == LocalDeliveryRegistry.Result.OVERFLOW
                        ? new ReplyException(ReplyFailure.RECIPIENT_FAILURE, 503,
                        "player mailbox overflow: roleId=" + roleId)
                        : new ReplyException(ReplyFailure.NO_HANDLERS,
                        "PlayerActor not active: roleId=" + roleId + ", shard=" + shardIndex);
            }
            return null;
        }
        return ASYNC_TAKEOVER;
    }

    /**
     * 在玩家 duplicate 上执行一条邮箱消息。调用时 {@code Vertx.currentContext()} 已经是该玩家的 Context。
     */
    void executeItem(PlayerMailbox mailbox, PlayerMailbox.Item item) {
        PlayerActor player = mailbox.actor();
        InternalEventEnvelope envelope = item.envelope();
        MetricsManager.record(ActorMetric.MAILBOX_QUEUE_DELAY, PlayerMailbox.queueDelay(item));
        if (!sameGeneration(player)) {
            MetricsManager.increment(ActorMetric.MAILBOX_STALE_DROP);
            failReply(item.reply(), new ReplyException(ReplyFailure.NO_HANDLERS,
                    "stale player activation roleId=" + (player == null ? "null" : player.getRoleId())));
            return;
        }
        player.enterMessage();
        try {
            runWithEnvelope(envelope, () -> {
                Object rs = dispatchPlayer(player, envelope.eventAddress(), envelope.payload());
                if (item.reply() != null) {
                    item.reply().tryComplete(rs);
                }
            });
        } catch (Throwable t) {
            if (item.reply() != null) {
                item.reply().tryFail(t);
            } else if (player != null) {
                log.error("玩家邮箱消息失败, roleId: {}, shard: {}, address: {}",
                        player.getRoleId(), shardIndex, envelope.eventAddress(), t);
            }
        } finally {
            player.exitMessage();
        }
    }

    @SuppressWarnings("deprecation")
    private boolean sameGeneration(PlayerActor player) {
        if (player == null) {
            return false;
        }
        Context ctx = Vertx.currentContext();
        if (ctx == null) {
            return false;
        }
        Object slot = ctx.getLocal(ActorContext.SLOT_KEY);
        if (!(slot instanceof ActorSlot actorSlot)) {
            return false;
        }
        return actorSlot.actor() != null && actorSlot.token() == player.activationToken();
    }

    private Object dispatchPlayer(PlayerActor player, Address eventAddress, Object payload) {
        Object result = playerDispatcher.dispatch(player, eventAddress, payload);
        if (result != BaseVerticle.RouteMiss.MISSING) {
            return result;
        }
        result = BaseVerticle.dispatchExternalRouteFor(PlayerActor.class, eventAddress, payload);
        if (result != BaseVerticle.RouteMiss.MISSING) {
            return result;
        }
        log.warn("PlayerActor 内部事件路由未找到, roleId: {}, shard: {}, address: {}",
                player.getRoleId(), shardIndex, eventAddress);
        return null;
    }

    private static void failReply(Promise<Object> reply, Throwable cause) {
        if (reply != null) {
            reply.tryFail(cause);
        }
    }
}
