package org.playmore.plugin.eventbus.index;

import org.playmore.plugin.eventbus.model.AddressKey;
import org.playmore.plugin.eventbus.model.HandlerBinding;
import org.playmore.plugin.eventbus.model.HandlerId;
import org.playmore.plugin.eventbus.model.SendSiteKey;

import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 单个源文件贡献的订阅和发送。快照按文件替换，没改到的文件不重算。
 */
final class FileSlice {

    static final FileSlice EMPTY = new FileSlice(Map.of(), Map.of(), Set.of());

    private final Map<AddressKey, List<HandlerBinding>> handlers;
    private final Map<AddressKey, List<SendSiteKey>> senders;
    private final Set<HandlerId> dynamic;

    FileSlice(Map<AddressKey, List<HandlerBinding>> handlers,
              Map<AddressKey, List<SendSiteKey>> senders,
              Set<HandlerId> dynamic) {
        this.handlers = handlers;
        this.senders = senders;
        this.dynamic = dynamic;
    }

    boolean isEmpty() {
        return handlers.isEmpty() && senders.isEmpty() && dynamic.isEmpty();
    }

    Map<AddressKey, List<HandlerBinding>> handlers() {
        return handlers;
    }

    Map<AddressKey, List<SendSiteKey>> senders() {
        return senders;
    }

    Set<HandlerId> dynamic() {
        return dynamic;
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof FileSlice slice)) {
            return false;
        }
        return handlers.equals(slice.handlers) && senders.equals(slice.senders) && dynamic.equals(slice.dynamic);
    }

    @Override
    public int hashCode() {
        return handlers.hashCode() * 31 + senders.hashCode() * 17 + dynamic.hashCode();
    }
}
