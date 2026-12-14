package org.playmore.plugin.eventbus.index;

import com.intellij.psi.JavaPsiFacade;
import com.intellij.psi.PsiAnnotationMemberValue;
import com.intellij.psi.PsiArrayType;
import com.intellij.psi.PsiClass;
import com.intellij.psi.PsiClassType;
import com.intellij.psi.PsiElement;
import com.intellij.psi.PsiEllipsisType;
import com.intellij.psi.PsiEnumConstant;
import com.intellij.psi.PsiExpression;
import com.intellij.psi.PsiMethod;
import com.intellij.psi.PsiMethodCallExpression;
import com.intellij.psi.PsiParameter;
import com.intellij.psi.PsiPrimitiveType;
import com.intellij.psi.PsiReferenceExpression;
import com.intellij.psi.PsiType;
import com.intellij.psi.search.GlobalSearchScope;
import com.intellij.psi.util.PsiTreeUtil;
import com.intellij.psi.util.PsiUtil;
import org.jetbrains.annotations.Nullable;
import org.playmore.plugin.eventbus.config.SendApis;
import org.playmore.plugin.eventbus.model.AddressKey;
import org.playmore.plugin.eventbus.model.HandlerId;

import java.util.Set;

public final class EventBusPsi {

    private static final Set<String> JAVA_LANG = Set.of(
            "String", "Object", "Integer", "Long", "Boolean", "Double", "Float",
            "Short", "Byte", "Character", "Void");

    private EventBusPsi() {
    }

    public static @Nullable HandlerId handlerId(PsiMethod method) {
        PsiClass cls = method.getContainingClass();
        if (cls == null || cls.getQualifiedName() == null || method.getName() == null) {
            return null;
        }
        return new HandlerId(cls.getQualifiedName(), method.getName(), parameterTypes(method));
    }

    public static String parameterTypes(PsiMethod method) {
        PsiParameter[] parameters = method.getParameterList().getParameters();
        StringBuilder types = new StringBuilder();
        for (int i = 0; i < parameters.length; i++) {
            if (i > 0) {
                types.append(',');
            }
            types.append(typeKey(parameters[i].getType()));
        }
        return types.toString();
    }

    private static String typeKey(PsiType type) {
        if (type instanceof PsiEllipsisType ellipsis) {
            return typeKey(ellipsis.getComponentType()) + "...";
        }
        if (type instanceof PsiArrayType array) {
            return typeKey(array.getComponentType()) + "[]";
        }
        if (type instanceof PsiPrimitiveType) {
            return type.getCanonicalText();
        }
        PsiClass cls = PsiUtil.resolveClassInType(type);
        if (cls != null && cls.getQualifiedName() != null) {
            return cls.getQualifiedName();
        }
        String text = type.getCanonicalText();
        if (JAVA_LANG.contains(text)) {
            return "java.lang." + text;
        }
        return text;
    }

    public static @Nullable AddressKey addressKey(PsiEnumConstant constant) {
        PsiClass cls = constant.getContainingClass();
        if (cls == null || cls.getQualifiedName() == null || constant.getName() == null) {
            return null;
        }
        if ("NONE".equals(constant.getName())) {
            return null;
        }
        return new AddressKey(cls.getQualifiedName(), constant.getName());
    }

    public static boolean isAddressType(PsiType type, PsiClass addressClass) {
        if (type instanceof PsiArrayType arrayType) {
            type = arrayType.getComponentType();
        }
        if (!(type instanceof PsiClassType classType)) {
            return false;
        }
        PsiClass cls = classType.resolve();
        return cls != null && (cls.equals(addressClass) || cls.isInheritor(addressClass, true));
    }

    public static int addressParameterIndex(PsiMethod method, PsiClass addressClass) {
        PsiParameter[] parameters = method.getParameterList().getParameters();
        for (int i = 0; i < parameters.length; i++) {
            if (isAddressType(parameters[i].getType(), addressClass)) {
                return i;
            }
        }
        return -1;
    }

    public static @Nullable PsiEnumConstant enumConstant(PsiAnnotationMemberValue value) {
        if (!(value instanceof PsiReferenceExpression reference)) {
            return null;
        }
        PsiElement resolved = reference.resolve();
        if (resolved instanceof PsiEnumConstant constant) {
            return constant;
        }
        return null;
    }

    public static @Nullable PsiEnumConstant enumConstant(PsiExpression expression) {
        PsiExpression unwrapped = PsiUtil.skipParenthesizedExprDown(expression);
        if (unwrapped instanceof PsiReferenceExpression reference) {
            PsiElement resolved = reference.resolve();
            if (resolved instanceof PsiEnumConstant constant) {
                return constant;
            }
        }
        return null;
    }

    /**
     * 枚举常量引用是某次发送调用的地址实参时返回 true。注解里的同一常量返回 false。
     */
    public static boolean isSendAddressArgument(PsiReferenceExpression enumReference) {
        PsiMethodCallExpression call = PsiTreeUtil.getParentOfType(enumReference, PsiMethodCallExpression.class);
        if (call == null) {
            return false;
        }
        String methodName = call.getMethodExpression().getReferenceName();
        if (methodName == null || !SendApis.knownMethod(methodName)) {
            return false;
        }
        int index = argumentIndex(call, enumReference);
        if (index < 0) {
            return false;
        }
        PsiClass owner = callOwner(call);
        if (owner == null || owner.getQualifiedName() == null || !SendApis.matches(owner.getQualifiedName(), methodName)) {
            return false;
        }
        PsiExpression[] arguments = call.getArgumentList().getExpressions();
        if (index >= arguments.length) {
            return false;
        }
        PsiClass addressClass = JavaPsiFacade.getInstance(enumReference.getProject())
                .findClass(EventBusTypes.ADDRESS, GlobalSearchScope.projectScope(enumReference.getProject()));
        if (addressClass == null || !isAddressArgument(arguments[index], addressClass)) {
            return false;
        }
        for (PsiMethod method : owner.findMethodsByName(methodName, false)) {
            PsiParameter[] parameters = method.getParameterList().getParameters();
            if (index < parameters.length && isAddressType(parameters[index].getType(), addressClass)) {
                return true;
            }
        }
        return false;
    }

    private static @Nullable PsiClass callOwner(PsiMethodCallExpression call) {
        PsiMethod method = call.resolveMethod();
        if (method != null && method.getContainingClass() != null) {
            return method.getContainingClass();
        }
        if (call.getMethodExpression().getQualifierExpression() instanceof PsiReferenceExpression qualifier
                && qualifier.resolve() instanceof PsiClass cls) {
            return cls;
        }
        return null;
    }

    private static boolean isAddressArgument(PsiExpression argument, PsiClass addressClass) {
        PsiType type = argument.getType();
        if (type != null && isAddressType(type, addressClass)) {
            return true;
        }
        if (argument instanceof PsiReferenceExpression reference && reference.resolve() instanceof PsiEnumConstant constant
                && constant.getContainingClass() != null) {
            return constant.getContainingClass().isInheritor(addressClass, true);
        }
        return false;
    }

    public static int argumentIndex(PsiMethodCallExpression call, PsiElement inner) {
        PsiExpression[] arguments = call.getArgumentList().getExpressions();
        for (int i = 0; i < arguments.length; i++) {
            if (PsiTreeUtil.isAncestor(arguments[i], inner, false)) {
                return i;
            }
        }
        return -1;
    }
}
