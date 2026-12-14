package org.playmore.plugin.eventbus.navigation;

import com.intellij.codeInsight.daemon.GutterIconNavigationHandler;
import com.intellij.codeInsight.daemon.LineMarkerInfo;
import com.intellij.codeInsight.daemon.LineMarkerProvider;
import com.intellij.icons.AllIcons;
import com.intellij.openapi.editor.markup.GutterIconRenderer;
import com.intellij.openapi.project.DumbService;
import com.intellij.openapi.project.Project;
import com.intellij.openapi.ui.popup.JBPopupFactory;
import com.intellij.psi.PsiAnnotation;
import com.intellij.psi.PsiElement;
import com.intellij.psi.PsiIdentifier;
import com.intellij.psi.PsiJavaCodeReferenceElement;
import com.intellij.psi.PsiMethod;
import com.intellij.openapi.application.ReadAction;
import com.intellij.ui.SimpleListCellRenderer;
import com.intellij.ui.awt.RelativePoint;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.playmore.plugin.eventbus.EventBusIcons;
import org.playmore.plugin.eventbus.index.EventBusPsi;
import org.playmore.plugin.eventbus.index.EventBusSnapshot;
import org.playmore.plugin.eventbus.index.EventBusSnapshotService;
import org.playmore.plugin.eventbus.model.HandlerId;
import org.playmore.plugin.eventbus.model.SendSiteKey;

import javax.swing.Icon;
import java.awt.event.MouseEvent;
import java.util.List;
import java.util.stream.Collectors;

/**
 * 图标挂在方法名标识符上，不挂在方法节点上。这里只读快照。
 */
public class EventBusLineMarkerProvider implements LineMarkerProvider {

    @Override
    public @Nullable LineMarkerInfo<?> getLineMarkerInfo(@NotNull PsiElement element) {
        if (!(element instanceof PsiIdentifier identifier) || DumbService.isDumb(element.getProject())) {
            return null;
        }
        if (!(identifier.getParent() instanceof PsiMethod method) || method.getNameIdentifier() != identifier) {
            return null;
        }
        if (!subscribes(method)) {
            return null;
        }
        EventBusSnapshot snapshot = EventBusSnapshotService.getInstance(element.getProject()).snapshot();
        if (!snapshot.ready() || !snapshot.applicable()) {
            return null;
        }
        HandlerId handler = EventBusPsi.handlerId(method);
        if (handler == null) {
            return null;
        }
        if (snapshot.dynamic(handler)) {
            return marker(identifier, AllIcons.General.Information, "热更动态路由，不参与静态索引", null);
        }
        if (!snapshot.knows(handler)) {
            return null;
        }
        List<SendSiteKey> sites = snapshot.sendersOf(handler);
        if (sites.isEmpty()) {
            return marker(identifier, AllIcons.General.Warning, "0 个发送方", null);
        }
        String names = sites.stream().map(SendSiteKey::display).distinct().collect(Collectors.joining(", "));
        return marker(identifier, EventBusIcons.SENDERS, sites.size() + " 个发送方：" + names, EventBusLineMarkerProvider::openSenders);
    }

    private static boolean subscribes(PsiMethod method) {
        for (PsiAnnotation annotation : method.getAnnotations()) {
            PsiJavaCodeReferenceElement reference = annotation.getNameReferenceElement();
            if (reference == null) {
                continue;
            }
            String name = reference.getReferenceName();
            if ("Subscribe".equals(name) || "ExternalSubscribe".equals(name)) {
                return true;
            }
        }
        return false;
    }

    private static LineMarkerInfo<PsiIdentifier> marker(PsiIdentifier identifier,
                                                        Icon icon,
                                                        String tooltip,
                                                        @Nullable GutterIconNavigationHandler<PsiIdentifier> navigate) {
        return new LineMarkerInfo<>(
                identifier,
                identifier.getTextRange(),
                icon,
                ignored -> tooltip,
                navigate,
                GutterIconRenderer.Alignment.LEFT,
                () -> tooltip);
    }

    private static void openSenders(MouseEvent event, PsiIdentifier identifier) {
        Project project = identifier.getProject();
        List<SendSiteKey> sites = ReadAction.compute(() -> {
            if (!identifier.isValid() || !(identifier.getParent() instanceof PsiMethod method)) {
                return List.<SendSiteKey>of();
            }
            HandlerId handler = EventBusPsi.handlerId(method);
            if (handler == null) {
                return List.of();
            }
            return EventBusSnapshotService.getInstance(project).snapshot().sendersOf(handler);
        });
        if (sites.isEmpty()) {
            return;
        }
        if (sites.size() == 1 || event.getComponent() == null) {
            SendSites.navigate(project, sites.get(0));
            return;
        }
        JBPopupFactory.getInstance()
                .createPopupChooserBuilder(sites)
                .setTitle("EventBus 发送方")
                .setRenderer(SimpleListCellRenderer.create("", SendSiteKey::popupLabel))
                .setItemChosenCallback(site -> SendSites.navigate(project, site))
                .createPopup()
                .show(new RelativePoint(event));
    }
}
