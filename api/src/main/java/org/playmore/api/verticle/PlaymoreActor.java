package org.playmore.api.verticle;

/**
 * Playmore Actor 公共标记接口。
 * <p>
 * 统一承载两类 Actor 形态，使编译期 {@code $$SubscribeDispatcher}、{@code @ExternalSubscribe}、
 * {@code ExternalEventManager} 与子类热更体系可无差别复用：
 * <ul>
 *   <li>独立 Verticle Actor：{@link BaseVerticle} 及其子类（如 {@code MongoDbActor}、
 *       {@code AccountHttpActor}、{@code PlayerShardActor} 等低基数常驻 Verticle）；</li>
 *   <li>分片托管的轻量实体 Actor：纯 Java 实例（如 {@code PlayerActor}），按主键哈希驻留于
 *       固定 N 个分片 Verticle 中，免去万级 {@code deployVerticle} / {@code EventBus} 壳开销。</li>
 * </ul>
 */
public interface PlaymoreActor {
}
