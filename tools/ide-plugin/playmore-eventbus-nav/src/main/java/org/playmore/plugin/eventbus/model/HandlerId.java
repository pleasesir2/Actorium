package org.playmore.plugin.eventbus.model;

/**
 * 处理方法的稳定身份。参数类型用来区分重载。
 */
public record HandlerId(String classFqn, String methodName, String parameterTypes) implements Comparable<HandlerId> {

    public String display() {
        int dot = classFqn.lastIndexOf('.');
        String simple = dot < 0 ? classFqn : classFqn.substring(dot + 1);
        return simple + "#" + methodName;
    }

    @Override
    public int compareTo(HandlerId other) {
        int byClass = classFqn.compareTo(other.classFqn);
        if (byClass != 0) {
            return byClass;
        }
        int byMethod = methodName.compareTo(other.methodName);
        return byMethod != 0 ? byMethod : parameterTypes.compareTo(other.parameterTypes);
    }
}
