package org.playmore.plugin.eventbus;

import com.intellij.codeInsight.daemon.LineMarkerInfo;
import com.intellij.openapi.command.WriteCommandAction;
import com.intellij.psi.PsiAnnotation;
import com.intellij.psi.PsiClass;
import com.intellij.psi.PsiDocumentManager;
import com.intellij.psi.PsiElement;
import com.intellij.psi.PsiFile;
import com.intellij.psi.PsiJavaFile;
import com.intellij.psi.PsiMethod;
import com.intellij.psi.PsiNameValuePair;
import com.intellij.testFramework.IndexingTestUtil;
import com.intellij.testFramework.fixtures.LightJavaCodeInsightFixtureTestCase;
import org.playmore.plugin.eventbus.index.EventBusIndex;
import org.playmore.plugin.eventbus.index.EventBusPsi;
import org.playmore.plugin.eventbus.index.EventBusSnapshot;
import org.playmore.plugin.eventbus.index.EventBusSnapshotService;
import org.playmore.plugin.eventbus.model.AddressKey;
import org.playmore.plugin.eventbus.model.HandlerBinding;
import org.playmore.plugin.eventbus.model.HandlerId;
import org.playmore.plugin.eventbus.navigation.EventBusGotoDeclarationHandler;
import org.playmore.plugin.eventbus.navigation.EventBusLineMarkerProvider;
import org.playmore.plugin.eventbus.navigation.SendSites;

import java.util.Arrays;
import java.util.List;

public class EventBusNavigationTest extends LightJavaCodeInsightFixtureTestCase {

    private static final AddressKey SAVE = new AddressKey(
            "org.playmore.api.verticle.eventbus.event.impl.PlayerEvent", "SAVE_AND_ACK");
    private static final AddressKey SHARE = new AddressKey(
            "org.playmore.api.verticle.eventbus.event.impl.ShareEvent", "SERVER_START");
    private static final AddressKey GM = new AddressKey(
            "org.playmore.api.verticle.eventbus.event.impl.GmEvent", "PING");

    private EventBusSnapshot snapshot;

    @Override
    protected void setUp() throws Exception {
        super.setUp();
        myFixture.addClass("""
                package org.playmore.api.verticle.eventbus.event;
                public interface Address { String name(); }
                """);
        myFixture.addClass("""
                package org.playmore.api.verticle.eventbus.event;
                public interface InternalAddress extends Address {}
                """);
        myFixture.addClass("""
                package org.playmore.api.verticle.eventbus.event;
                public interface BroadcastAddress extends Address {}
                """);
        myFixture.addClass("""
                package org.playmore.api.verticle.eventbus.event.impl;
                import org.playmore.api.verticle.eventbus.event.InternalAddress;
                public enum PlayerEvent implements InternalAddress { NONE, SAVE_AND_ACK, TASK_ONLY }
                """);
        myFixture.addClass("""
                package org.playmore.api.verticle.eventbus.event.impl;
                import org.playmore.api.verticle.eventbus.event.BroadcastAddress;
                public enum ShareEvent implements BroadcastAddress { SERVER_START }
                """);
        myFixture.addClass("""
                package org.playmore.api.verticle.eventbus.event.impl;
                import org.playmore.api.verticle.eventbus.event.Address;
                public enum GmEvent implements Address { PING }
                """);
        myFixture.addClass("""
                package org.playmore.api.annotation;
                import org.playmore.api.verticle.eventbus.event.impl.GmEvent;
                import org.playmore.api.verticle.eventbus.event.impl.PlayerEvent;
                import org.playmore.api.verticle.eventbus.event.impl.ShareEvent;
                public @interface Subscribe {
                    PlayerEvent[] playerEvent() default {};
                    ShareEvent[] shareEvent() default {};
                    GmEvent[] gmEvent() default {};
                }
                """);
        myFixture.addClass("""
                package org.playmore.api.verticle;
                public class BaseVerticle {}
                """);
        myFixture.addClass("""
                package org.playmore.api.annotation;
                import org.playmore.api.verticle.BaseVerticle;
                public @interface ExternalSubscribe {
                    Class<? extends BaseVerticle> verticle();
                    Subscribe subscribe() default @Subscribe;
                    String dynamicEvent() default "";
                }
                """);
        myFixture.addClass("""
                package org.playmore.api.util;
                import org.playmore.api.verticle.eventbus.event.Address;
                public class VertxUtil {
                    public static void sendEvent(Address address, Object message) {}
                    public static void sendEvent(String address, Object message) {}
                    public static void sendEvent(Address address, Object message, String params) {}
                }
                """);
        myFixture.addClass("""
                package org.playmore.api.util;
                import org.playmore.api.verticle.eventbus.event.Address;
                public final class VertxPlayerUtil {
                    public static void sendEventMustDeliver(long roleId, Address address, Object message, Object channelId) {}
                }
                """);
        myFixture.addClass("""
                package sample;
                import org.playmore.api.annotation.Subscribe;
                import org.playmore.api.verticle.BaseVerticle;
                import org.playmore.api.verticle.eventbus.event.impl.GmEvent;
                import org.playmore.api.verticle.eventbus.event.impl.PlayerEvent;
                public class PlayerActor extends BaseVerticle {
                    @Subscribe(playerEvent = PlayerEvent.SAVE_AND_ACK)
                    public void saveAndAck(String empty) {}
                    @Subscribe(playerEvent = PlayerEvent.NONE)
                    public void ignored(String empty) {}
                    @Subscribe(playerEvent = PlayerEvent.TASK_ONLY)
                    public void nobodySends(String empty) {}
                    @Subscribe(gmEvent = GmEvent.PING)
                    public void onGm(String empty) {}
                }
                """);
        myFixture.addClass("""
                package sample;
                import org.playmore.api.annotation.ExternalSubscribe;
                import org.playmore.api.annotation.Subscribe;
                import org.playmore.api.verticle.eventbus.event.impl.PlayerEvent;
                public class PlayerLogicService {
                    @ExternalSubscribe(verticle = PlayerActor.class, subscribe = @Subscribe(playerEvent = PlayerEvent.SAVE_AND_ACK))
                    public Boolean saveFromService(String empty) { return Boolean.TRUE; }
                    @ExternalSubscribe(verticle = PlayerActor.class, dynamicEvent = "hot")
                    public void dynamicOnly(String empty) {}
                }
                """);
        myFixture.addClass("""
                package sample;
                import org.playmore.api.annotation.Subscribe;
                import org.playmore.api.verticle.eventbus.event.impl.ShareEvent;
                public class ShareListener {
                    @Subscribe(shareEvent = ShareEvent.SERVER_START)
                    public void onStart(String empty) {}
                }
                """);
        myFixture.configureByText("Caller.java", """
                package sample;
                import org.playmore.api.util.VertxPlayerUtil;
                import org.playmore.api.util.VertxUtil;
                import org.playmore.api.verticle.eventbus.event.impl.PlayerEvent;
                public class Caller {
                    void go() {
                        VertxUtil.sendEvent(PlayerEvent.SA<caret>VE_AND_ACK, "x");
                        VertxUtil.sendEvent(PlayerEvent.SAVE_AND_ACK, "y", "suffix");
                        VertxUtil.sendEvent("raw.address", "nope");
                        VertxPlayerUtil.sendEventMustDeliver(1L, PlayerEvent.SAVE_AND_ACK, "z", null);
                    }
                }
                """);
        IndexingTestUtil.waitUntilIndexesAreReady(getProject());
        snapshot = EventBusIndex.capture(getProject());
        snapshot = EventBusIndex.replaceFile(snapshot, (PsiJavaFile) myFixture.getFile());
        EventBusSnapshotService.getInstance(getProject()).replaceSnapshot(snapshot);
    }

    public void testSubscribers() {
        List<HandlerBinding> handlers = snapshot.handlers(SAVE);
        assertEquals(2, handlers.size());
        assertEquals("sample.PlayerActor", handlers.get(0).handler().classFqn());
        assertEquals("saveAndAck", handlers.get(0).handler().methodName());
        assertEquals("java.lang.String", handlers.get(0).handler().parameterTypes());
        assertFalse(handlers.get(0).broadcast());
        assertFalse(handlers.get(0).external());
        assertEquals("sample.PlayerLogicService", handlers.get(1).handler().classFqn());
        assertEquals("saveFromService", handlers.get(1).handler().methodName());
        assertTrue(handlers.get(1).external());
        assertEquals("sample.PlayerActor", handlers.get(1).hostVerticleFqn());

        assertTrue(snapshot.handlers(SHARE).get(0).broadcast());
        assertEquals("onStart", snapshot.handlers(SHARE).get(0).handler().methodName());
        assertEquals(1, snapshot.handlers(GM).size());
        assertFalse(snapshot.knows(methodId("sample.PlayerActor", "ignored")));
        assertTrue(snapshot.dynamic(methodId("sample.PlayerLogicService", "dynamicOnly")));
        assertFalse(snapshot.knows(methodId("sample.PlayerLogicService", "dynamicOnly")));
    }

    public void testSenders() {
        assertEquals(3, snapshot.senders(SAVE).size());
        assertEquals("Caller#go", snapshot.senders(SAVE).get(0).display());
        assertTrue(snapshot.sendersOf(methodId("sample.PlayerActor", "nobodySends")).isEmpty());
        assertEquals(3, snapshot.sendersOf(methodId("sample.PlayerActor", "saveAndAck")).size());
        assertNotNull(SendSites.resolve(getProject(), snapshot.senders(SAVE).get(0)));
    }

    public void testUnrelatedFileKeepsSnapshot() {
        PsiFile notes = myFixture.addFileToProject("sample/Notes.java", """
                package sample;
                class Notes { void note() { int value = 1; } }
                """);
        assertEquals(snapshot, EventBusIndex.replaceFile(snapshot, (PsiJavaFile) notes));
        assertEquals(snapshot, EventBusIndex.replaceFile(snapshot, (PsiJavaFile) myFixture.getFile()));
    }

    public void testInsertingLinesKeepsSnapshot() {
        WriteCommandAction.runWriteCommandAction(getProject(), () ->
                myFixture.getDocument(myFixture.getFile()).insertString(0, "\n\n"));
        PsiDocumentManager.getInstance(getProject()).commitAllDocuments();
        assertEquals(snapshot, EventBusIndex.replaceFile(snapshot, (PsiJavaFile) myFixture.getFile()));
    }

    public void testGotoAndGutter() {
        PsiElement atCaret = myFixture.getFile().findElementAt(myFixture.getCaretOffset());
        assertNotNull(atCaret);
        EventBusGotoDeclarationHandler handler = new EventBusGotoDeclarationHandler();
        PsiElement[] targets = handler.getGotoDeclarationTargets(atCaret, myFixture.getCaretOffset(), myFixture.getEditor());
        assertNotNull(targets);
        assertEquals(2, targets.length);
        assertEquals("saveAndAck", ((PsiMethod) targets[0]).getName());
        assertEquals("saveFromService", ((PsiMethod) targets[1]).getName());

        PsiMethod save = findMethod("sample.PlayerActor", "saveAndAck");
        PsiAnnotation annotation = save.getAnnotations()[0];
        PsiNameValuePair pair = annotation.getParameterList().getAttributes()[0];
        PsiElement leaf = pair.getValue().getLastChild();
        assertNull(handler.getGotoDeclarationTargets(leaf, 0, myFixture.getEditor()));

        EventBusLineMarkerProvider provider = new EventBusLineMarkerProvider();
        LineMarkerInfo<?> sent = provider.getLineMarkerInfo(save.getNameIdentifier());
        assertNotNull(sent);
        assertTrue(sent.getLineMarkerTooltip().contains("3 个发送方"));
        assertTrue(sent.getLineMarkerTooltip().contains("Caller#go"));
        assertNull(provider.getLineMarkerInfo(save));

        LineMarkerInfo<?> dead = provider.getLineMarkerInfo(findMethod("sample.PlayerActor", "nobodySends").getNameIdentifier());
        assertNotNull(dead);
        assertEquals("0 个发送方", dead.getLineMarkerTooltip());

        LineMarkerInfo<?> dynamic = provider.getLineMarkerInfo(
                findMethod("sample.PlayerLogicService", "dynamicOnly").getNameIdentifier());
        assertNotNull(dynamic);
        assertTrue(dynamic.getLineMarkerTooltip().contains("动态"));

        assertNull(provider.getLineMarkerInfo(findMethod("sample.PlayerActor", "ignored").getNameIdentifier()));

        EventBusSnapshotService.getInstance(getProject()).replaceSnapshot(EventBusSnapshot.NOT_READY);
        assertNull(handler.getGotoDeclarationTargets(atCaret, 0, myFixture.getEditor()));
    }

    private HandlerId methodId(String classFqn, String methodName) {
        return EventBusPsi.handlerId(findMethod(classFqn, methodName));
    }

    private PsiMethod findMethod(String classFqn, String methodName) {
        PsiClass cls = myFixture.findClass(classFqn);
        assertNotNull(classFqn, cls);
        return Arrays.stream(cls.getMethods())
                .filter(method -> methodName.equals(method.getName()))
                .findFirst()
                .orElseThrow();
    }
}
