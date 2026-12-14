package org.playmore.plugin.eventbus.config;

import java.util.List;

/**
 * 默认发送门面。地址实参下标不写死：按「参数类型是 Address」识别。
 * {@code VertxPlayerUtil} 的重载把 roleId 放在地址前面，下标是 1。
 */
public final class SendApis {

    public record Api(String classFqn, String methodName) {
    }

    private static final List<Api> APIS = List.of(
            new Api("org.playmore.api.util.VertxUtil", "sendEvent"),
            new Api("org.playmore.api.util.VertxUtil", "requestEvent"),
            new Api("org.playmore.api.util.VertxUtil", "futureRequestEvent"),
            new Api("org.playmore.api.util.VertxUtil", "publishEvent"),
            new Api("org.playmore.api.util.VertxUtil", "sendEventMustDeliver"),
            new Api("org.playmore.api.util.VertxUtil", "futureRequestEventMustDeliver"),
            new Api("org.playmore.api.util.VertxPlayerUtil", "sendEventMustDeliver"),
            new Api("org.playmore.api.util.VertxPlayerUtil", "requestEventMustDeliver"),
            new Api("org.playmore.api.util.VertxPlayerUtil", "futureRequestEventMustDeliver"),
            new Api("org.playmore.api.verticle.BaseVerticle", "sendEvent")
    );

    private SendApis() {
    }

    public static List<Api> apis() {
        return APIS;
    }

    public static boolean matches(String classFqn, String methodName) {
        for (Api api : APIS) {
            if (api.classFqn.equals(classFqn) && api.methodName.equals(methodName)) {
                return true;
            }
        }
        return false;
    }

    public static boolean knownMethod(String methodName) {
        for (Api api : APIS) {
            if (api.methodName.equals(methodName)) {
                return true;
            }
        }
        return false;
    }

    /**
     * 文件正文里连这些名字都没有，就不可能是发送点。用来跳过解析。
     */
    public static boolean textMayCall(CharSequence text) {
        String content = text.toString();
        return content.contains("sendEvent")
                || content.contains("requestEvent")
                || content.contains("RequestEvent")
                || content.contains("publishEvent");
    }
}
