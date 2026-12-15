package org.playmore.api.verticle;

import io.vertx.core.Vertx;
import io.vertx.core.WorkerExecutor;
import org.playmore.common.config.AppConfig;
import org.playmore.common.util.JvmUtil;
import org.playmore.common.util.PmFuture;
import org.playmore.common.util.VertxHolder;

import java.util.concurrent.Callable;

/**
 * 把玩家消息里的重计算卸到独立 worker 池。
 * <p>
 * {@link PmFuture#await} 会放开玩家 Context 的 TaskQueue 名额，同分片邻居不必等这段 CPU。
 * 池与 Mongo / gRPC 的 worker 分开，避免互相抢线程。
 * <p>
 * {@code fn} 里只允许读不可变快照，禁止读写任何 Actor 状态。入参必须是值对象，不能传 Actor 自身。
 * 要写回玩家，必须等 {@code await} 回到调用方所在的玩家 Context 之后再写。
 */
public final class PlayerCompute {

    private static final String POOL_NAME = "player-offload";
    private static volatile WorkerExecutor executor;
    private static volatile Vertx boundVertx;

    private PlayerCompute() {
    }

    public static <T> T offload(Callable<T> fn) {
        return PmFuture.await(executor().executeBlocking(fn, false));
    }

    private static WorkerExecutor executor() {
        Vertx vertx = VertxHolder.vertx;
        WorkerExecutor current = executor;
        if (current != null && boundVertx == vertx) {
            return current;
        }
        synchronized (PlayerCompute.class) {
            current = executor;
            if (current != null && boundVertx == vertx) {
                return current;
            }

            int cores = JvmUtil.CPU_NUM;
            int def = Math.max(4, Math.min(cores, cores / 2));
            int poolSize = Math.max(2, AppConfig.getInt("player.offload.pool-size", def));
            current = vertx.createSharedWorkerExecutor(POOL_NAME, poolSize);
            executor = current;
            boundVertx = vertx;
            return current;
        }
    }
}
