package org.playmore.plugin.eventbus.model;

/**
 * 一个事件枚举常量。快照里只存这个键，不跨 read action 持有 PSI。
 */
public record AddressKey(String enumFqn, String constantName) implements Comparable<AddressKey> {

    @Override
    public int compareTo(AddressKey other) {
        int byType = enumFqn.compareTo(other.enumFqn);
        return byType != 0 ? byType : constantName.compareTo(other.constantName);
    }
}
