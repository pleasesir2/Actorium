package org.playmore.common.transport.util;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.function.Supplier;

/**
 * 协议明细日志（{@code [cs-in]} / {@code [cs-out]}）。
 * <p>
 * logger 名 {@code protocol} 在各服务 {@code log4j2.xml} 里是
 * {@code includeLocation=false} 的 {@code AsyncLogger}，只写 {@code message.log}。
 * 调用线程不抓栈；正文放到 {@link #lazy(Supplier)} 里，等 Log4j 后台线程格式化时才执行
 * （依赖 {@code log4j.format.msg.async=true} 且关闭 reusable message，见各模块
 * {@code log4j2.component.properties}）。
 * <p>
 * {@code lazy} 捕获的对象必须在 {@code log} 返回后仍然有效且不再被改写。protobuf 消息满足这一点。
 */
public final class ProtocolLog {

    public static final String LOGGER_NAME = "protocol";

    public static final Logger LOG = LogManager.getLogger(LOGGER_NAME);

    private ProtocolLog() {
    }

    /**
     * 推迟到日志格式化时再生成文本。INFO 关闭时不要调用。
     */
    public static Object lazy(Supplier<String> body) {
        return new LazyBody(body);
    }

    private static final class LazyBody {

        private final Supplier<String> body;
        private String rendered;

        private LazyBody(Supplier<String> body) {
            this.body = body;
        }

        @Override
        public String toString() {
            String rendered = this.rendered;
            if (rendered != null) {
                return rendered;
            }
            String value;
            try {
                value = body.get();
            } catch (Exception e) {
                value = "<log failed: " + e + ">";
            }
            if (value == null) {
                value = "null";
            }
            this.rendered = value;
            return value;
        }
    }
}
