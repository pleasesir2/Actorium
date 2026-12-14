package org.playmore.plugin.eventbus.navigation;

import com.intellij.codeInsight.navigation.actions.GotoDeclarationHandler;
import com.intellij.openapi.editor.Editor;
import com.intellij.openapi.project.DumbService;
import com.intellij.openapi.project.Project;
import com.intellij.psi.JavaPsiFacade;
import com.intellij.psi.PsiClass;
import com.intellij.psi.PsiElement;
import com.intellij.psi.PsiEnumConstant;
import com.intellij.psi.PsiIdentifier;
import com.intellij.psi.PsiMethod;
import com.intellij.psi.PsiReferenceExpression;
import com.intellij.psi.search.GlobalSearchScope;
import org.jetbrains.annotations.Nullable;
import org.playmore.plugin.eventbus.index.EventBusPsi;
import org.playmore.plugin.eventbus.index.EventBusSnapshot;
import org.playmore.plugin.eventbus.index.EventBusSnapshotService;
import org.playmore.plugin.eventbus.model.AddressKey;
import org.playmore.plugin.eventbus.model.HandlerBinding;
import org.playmore.plugin.eventbus.model.HandlerId;

import java.util.ArrayList;
import java.util.List;

/**
 * 发送调用里的枚举常量 Ctrl+Click 跳到订阅方法。没有订阅者时返回 null，IDEA 仍跳到枚举声明。
 */
public class EventBusGotoDeclarationHandler implements GotoDeclarationHandler {

    @Override
    public PsiElement @Nullable [] getGotoDeclarationTargets(@Nullable PsiElement sourceElement, int offset, Editor editor) {
        if (sourceElement == null || DumbService.isDumb(sourceElement.getProject())) {
            return null;
        }
        PsiReferenceExpression reference = referenceOf(sourceElement);
        if (reference == null) {
            return null;
        }
        PsiElement resolved = reference.resolve();
        if (!(resolved instanceof PsiEnumConstant constant)) {
            return null;
        }
        if (!EventBusPsi.isSendAddressArgument(reference)) {
            return null;
        }
        AddressKey key = EventBusPsi.addressKey(constant);
        if (key == null) {
            return null;
        }
        Project project = sourceElement.getProject();
        EventBusSnapshot snapshot = EventBusSnapshotService.getInstance(project).snapshot();
        if (!snapshot.ready() || !snapshot.applicable()) {
            return null;
        }
        List<HandlerBinding> bindings = snapshot.handlers(key);
        if (bindings.isEmpty()) {
            return null;
        }
        List<PsiMethod> methods = new ArrayList<>();
        for (HandlerBinding binding : bindings) {
            PsiMethod method = resolve(project, binding.handler());
            if (method != null && method.isValid()) {
                methods.add(method);
            }
        }
        return methods.isEmpty() ? null : methods.toArray(PsiElement.EMPTY_ARRAY);
    }

    private static @Nullable PsiReferenceExpression referenceOf(PsiElement sourceElement) {
        if (sourceElement instanceof PsiIdentifier && sourceElement.getParent() instanceof PsiReferenceExpression reference) {
            return reference;
        }
        if (sourceElement instanceof PsiReferenceExpression reference) {
            return reference;
        }
        return null;
    }

    private static @Nullable PsiMethod resolve(Project project, HandlerId handler) {
        PsiClass cls = JavaPsiFacade.getInstance(project).findClass(handler.classFqn(), GlobalSearchScope.projectScope(project));
        if (cls == null) {
            return null;
        }
        for (PsiMethod method : cls.findMethodsByName(handler.methodName(), false)) {
            if (handler.parameterTypes().equals(EventBusPsi.parameterTypes(method))) {
                return method;
            }
        }
        return null;
    }
}
