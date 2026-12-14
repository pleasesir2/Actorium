package org.playmore.plugin.eventbus.model;

/**
 * 一处发送调用的稳定身份。不存行号和偏移，插行、改注释不会让快照变化。
 * 点击时再按类、方法、地址和第几次调用把位置找回来。
 */
public record SendSiteKey(String fileUrl,
                          String classFqn,
                          String methodName,
                          String parameterTypes,
                          String enumFqn,
                          String constantName,
                          int ordinal,
                          String display) implements Comparable<SendSiteKey> {

    public String popupLabel() {
        return ordinal > 0 ? display + " #" + (ordinal + 1) : display;
    }

    @Override
    public int compareTo(SendSiteKey other) {
        int byFile = fileUrl.compareTo(other.fileUrl);
        if (byFile != 0) {
            return byFile;
        }
        int byClass = classFqn.compareTo(other.classFqn);
        if (byClass != 0) {
            return byClass;
        }
        int byMethod = methodName.compareTo(other.methodName);
        if (byMethod != 0) {
            return byMethod;
        }
        int byParams = parameterTypes.compareTo(other.parameterTypes);
        if (byParams != 0) {
            return byParams;
        }
        int byEnum = enumFqn.compareTo(other.enumFqn);
        if (byEnum != 0) {
            return byEnum;
        }
        int byConstant = constantName.compareTo(other.constantName);
        return byConstant != 0 ? byConstant : Integer.compare(ordinal, other.ordinal);
    }
}
