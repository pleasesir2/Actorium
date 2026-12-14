package org.playmore.plugin.eventbus.index;

import org.playmore.plugin.eventbus.model.AddressKey;
import org.playmore.plugin.eventbus.model.HandlerBinding;
import org.playmore.plugin.eventbus.model.HandlerId;
import org.playmore.plugin.eventbus.model.SendSiteKey;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * 不可变的地址关系。高亮和 Ctrl+Click 只读派生表，不查索引。
 * 相等性只看每个文件的结构贡献，行号变化不算变化。
 */
public final class EventBusSnapshot {

    private static final Comparator<HandlerBinding> HANDLER_ORDER = Comparator
            .comparing(HandlerBinding::broadcast)
            .thenComparing(binding -> binding.handler().classFqn())
            .thenComparing(binding -> binding.handler().methodName());

    public static final EventBusSnapshot NOT_READY = new EventBusSnapshot(false, false, Map.of());
    public static final EventBusSnapshot INACTIVE = new EventBusSnapshot(true, false, Map.of());

    private final boolean ready;
    private final boolean applicable;
    private final Map<String, FileSlice> slices;
    private final Map<AddressKey, List<HandlerBinding>> handlersByAddress;
    private final Map<HandlerId, List<AddressKey>> addressesByHandler;
    private final Map<AddressKey, List<SendSiteKey>> sendersByAddress;
    private final Set<HandlerId> dynamicHandlers;

    private EventBusSnapshot(boolean ready, boolean applicable, Map<String, FileSlice> slices) {
        this.ready = ready;
        this.applicable = applicable;
        this.slices = slices;
        this.handlersByAddress = new HashMap<>();
        this.addressesByHandler = new HashMap<>();
        this.sendersByAddress = new HashMap<>();
        this.dynamicHandlers = new TreeSet<>();
        derive();
    }

    static EventBusSnapshot fromSlices(Map<String, FileSlice> slices) {
        return new EventBusSnapshot(true, true, Map.copyOf(slices));
    }

    public boolean ready() {
        return ready;
    }

    public boolean applicable() {
        return applicable;
    }

    public List<HandlerBinding> handlers(AddressKey address) {
        return handlersByAddress.getOrDefault(address, List.of());
    }

    public List<SendSiteKey> senders(AddressKey address) {
        return sendersByAddress.getOrDefault(address, List.of());
    }

    public boolean dynamic(HandlerId handler) {
        return dynamicHandlers.contains(handler);
    }

    public boolean knows(HandlerId handler) {
        return addressesByHandler.containsKey(handler);
    }

    public List<SendSiteKey> sendersOf(HandlerId handler) {
        List<AddressKey> addresses = addressesByHandler.get(handler);
        if (addresses == null || addresses.isEmpty()) {
            return List.of();
        }
        LinkedHashSet<SendSiteKey> distinct = new LinkedHashSet<>();
        for (AddressKey address : addresses) {
            distinct.addAll(sendersByAddress.getOrDefault(address, List.of()));
        }
        return List.copyOf(distinct);
    }

    /**
     * 用一个文件的新贡献替换旧贡献。内容没变时返回原快照，调用方就不必刷新高亮。
     */
    public EventBusSnapshot withSlice(String fileUrl, FileSlice slice) {
        if (!ready || !applicable) {
            return this;
        }
        FileSlice previous = slices.get(fileUrl);
        if (slice.isEmpty()) {
            if (previous == null) {
                return this;
            }
        } else if (slice.equals(previous)) {
            return this;
        }
        Map<String, FileSlice> next = new HashMap<>(slices);
        if (slice.isEmpty()) {
            next.remove(fileUrl);
        } else {
            next.put(fileUrl, slice);
        }
        return new EventBusSnapshot(true, true, Map.copyOf(next));
    }

    private void derive() {
        Map<AddressKey, Map<HandlerId, HandlerBinding>> handlers = new TreeMap<>();
        Map<AddressKey, List<SendSiteKey>> senders = new TreeMap<>();
        for (FileSlice slice : slices.values()) {
            slice.handlers().forEach((address, bindings) -> {
                Map<HandlerId, HandlerBinding> dest = handlers.computeIfAbsent(address, ignored -> new LinkedHashMap<>());
                for (HandlerBinding binding : bindings) {
                    dest.putIfAbsent(binding.handler(), binding);
                }
            });
            slice.senders().forEach((address, sites) ->
                    senders.computeIfAbsent(address, ignored -> new ArrayList<>()).addAll(sites));
            dynamicHandlers.addAll(slice.dynamic());
        }
        handlers.forEach((address, byHandler) -> {
            List<HandlerBinding> ordered = new ArrayList<>(byHandler.values());
            ordered.sort(HANDLER_ORDER);
            handlersByAddress.put(address, List.copyOf(ordered));
            for (HandlerId handler : byHandler.keySet()) {
                addressesByHandler.computeIfAbsent(handler, ignored -> new ArrayList<>()).add(address);
            }
        });
        addressesByHandler.replaceAll((handler, addresses) -> {
            List<AddressKey> ordered = new ArrayList<>(addresses);
            ordered.sort(Comparator.naturalOrder());
            return List.copyOf(ordered);
        });
        senders.forEach((address, sites) -> {
            List<SendSiteKey> ordered = new ArrayList<>(sites);
            ordered.sort(Comparator.naturalOrder());
            sendersByAddress.put(address, List.copyOf(ordered));
        });
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof EventBusSnapshot snapshot)) {
            return false;
        }
        return ready == snapshot.ready && applicable == snapshot.applicable && slices.equals(snapshot.slices);
    }

    @Override
    public int hashCode() {
        return Boolean.hashCode(ready) * 31 + Boolean.hashCode(applicable) * 17 + slices.hashCode();
    }
}
