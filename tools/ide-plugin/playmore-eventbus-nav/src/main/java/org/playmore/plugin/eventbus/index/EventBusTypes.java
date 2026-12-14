package org.playmore.plugin.eventbus.index;

public final class EventBusTypes {

    public static final String ADDRESS = "org.playmore.api.verticle.eventbus.event.Address";
    public static final String BROADCAST = "org.playmore.api.verticle.eventbus.event.BroadcastAddress";
    public static final String SUBSCRIBE = "org.playmore.api.annotation.Subscribe";
    public static final String EXTERNAL = "org.playmore.api.annotation.ExternalSubscribe";

    private EventBusTypes() {
    }
}
