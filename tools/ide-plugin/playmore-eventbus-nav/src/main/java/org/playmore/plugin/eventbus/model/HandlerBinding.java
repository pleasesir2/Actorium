package org.playmore.plugin.eventbus.model;

/**
 * 某个地址上的一个订阅。broadcast 来自枚举实现的 marker，不是写死的域名。
 */
public record HandlerBinding(HandlerId handler, boolean broadcast, boolean external, String hostVerticleFqn) {
}
