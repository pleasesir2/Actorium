package org.playmore.plugin.eventbus;

import com.intellij.openapi.util.IconLoader;

import javax.swing.Icon;

/**
 * EventBus 行标。不用 Gutter 的实现/重写圆标，避免和真继承叠在一起。
 */
public final class EventBusIcons {

    public static final Icon SENDERS = IconLoader.getIcon("/icons/eventbus.svg", EventBusIcons.class);

    private EventBusIcons() {
    }
}
