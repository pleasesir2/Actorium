package org.playmore.plugin.eventbus.index;

import com.intellij.openapi.project.DumbService;
import com.intellij.openapi.project.Project;
import com.intellij.psi.JavaPsiFacade;
import com.intellij.psi.JavaRecursiveElementWalkingVisitor;
import com.intellij.psi.PsiAnnotation;
import com.intellij.psi.PsiAnnotationMemberValue;
import com.intellij.psi.PsiArrayInitializerMemberValue;
import com.intellij.psi.PsiArrayType;
import com.intellij.psi.PsiClass;
import com.intellij.psi.PsiClassObjectAccessExpression;
import com.intellij.psi.PsiClassType;
import com.intellij.psi.PsiElement;
import com.intellij.psi.PsiEnumConstant;
import com.intellij.psi.PsiExpression;
import com.intellij.psi.PsiFile;
import com.intellij.psi.PsiJavaFile;
import com.intellij.psi.PsiLiteralExpression;
import com.intellij.psi.PsiMethod;
import com.intellij.psi.PsiMethodCallExpression;
import com.intellij.psi.PsiNameValuePair;
import com.intellij.psi.PsiReference;
import com.intellij.psi.PsiReferenceExpression;
import com.intellij.psi.PsiType;
import com.intellij.psi.search.GlobalSearchScope;
import com.intellij.psi.search.searches.AnnotatedElementsSearch;
import com.intellij.psi.search.searches.MethodReferencesSearch;
import com.intellij.psi.util.PsiTreeUtil;
import org.jetbrains.annotations.Nullable;
import org.playmore.plugin.eventbus.config.SendApis;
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
 * 从源码收集订阅和发送。全量路径只走索引；单个文件的更新只解析该文件里名字对得上的调用。
 * 调用方必须已经处在 read action 里。
 */
public final class EventBusIndex {

    private EventBusIndex() {
    }

    public static EventBusSnapshot capture(Project project) {
        if (DumbService.isDumb(project)) {
            return EventBusSnapshot.NOT_READY;
        }
        JavaPsiFacade facade = JavaPsiFacade.getInstance(project);
        GlobalSearchScope scope = GlobalSearchScope.projectScope(project);
        PsiClass addressClass = facade.findClass(EventBusTypes.ADDRESS, scope);
        PsiClass subscribeClass = facade.findClass(EventBusTypes.SUBSCRIBE, scope);
        if (addressClass == null || subscribeClass == null) {
            return EventBusSnapshot.INACTIVE;
        }
        PsiClass broadcastClass = facade.findClass(EventBusTypes.BROADCAST, scope);
        Map<String, SliceBuilder> builders = new HashMap<>();
        for (PsiMethod method : subscribeMethods(facade, scope, subscribeClass)) {
            String url = fileUrl(method.getContainingFile());
            if (url == null) {
                continue;
            }
            readMethod(method, addressClass, broadcastClass, builders.computeIfAbsent(url, ignored -> new SliceBuilder()));
        }
        collectSenders(facade, scope, addressClass, builders);
        return finish(builders);
    }

    /**
     * 只重算这一个文件，并替换快照里它的那一份贡献。
     */
    public static EventBusSnapshot replaceFile(EventBusSnapshot current, PsiJavaFile file) {
        if (!current.ready() || !current.applicable() || DumbService.isDumb(file.getProject())) {
            return current;
        }
        if (file.getVirtualFile() == null) {
            return current;
        }
        JavaPsiFacade facade = JavaPsiFacade.getInstance(file.getProject());
        GlobalSearchScope scope = GlobalSearchScope.projectScope(file.getProject());
        PsiClass addressClass = facade.findClass(EventBusTypes.ADDRESS, scope);
        if (addressClass == null) {
            return current;
        }
        PsiClass broadcastClass = facade.findClass(EventBusTypes.BROADCAST, scope);
        return current.withSlice(file.getVirtualFile().getUrl(), readFile(file, addressClass, broadcastClass));
    }

    /**
     * 按稳定身份把第 ordinal 次调用的地址实参找出来。只扫这一个方法。
     */
    public static @Nullable PsiElement locate(Project project, SendSiteKey site) {
        if (DumbService.isDumb(project)) {
            return null;
        }
        JavaPsiFacade facade = JavaPsiFacade.getInstance(project);
        GlobalSearchScope scope = GlobalSearchScope.projectScope(project);
        PsiClass owner = facade.findClass(site.classFqn(), scope);
        PsiClass addressClass = facade.findClass(EventBusTypes.ADDRESS, scope);
        if (owner == null || addressClass == null) {
            return null;
        }
        PsiMethod method = null;
        for (PsiMethod candidate : owner.findMethodsByName(site.methodName(), false)) {
            if (site.parameterTypes().equals(EventBusPsi.parameterTypes(candidate))) {
                method = candidate;
                break;
            }
        }
        if (method == null) {
            return null;
        }
        List<PsiElement> hits = new ArrayList<>();
        PsiMethod target = method;
        target.accept(new JavaRecursiveElementWalkingVisitor() {
            @Override
            public void visitMethodCallExpression(PsiMethodCallExpression call) {
                if (target.equals(PsiTreeUtil.getParentOfType(call, PsiMethod.class))) {
                    RawSend raw = rawSend(call, addressClass);
                    if (raw != null && site.enumFqn().equals(raw.address.enumFqn())
                            && site.constantName().equals(raw.address.constantName())) {
                        PsiElement name = argumentName(call, raw.addressIndex);
                        if (name != null) {
                            hits.add(name);
                        }
                    }
                }
                super.visitMethodCallExpression(call);
            }
        });
        if (site.ordinal() < 0 || site.ordinal() >= hits.size()) {
            return null;
        }
        return hits.get(site.ordinal());
    }

    private static FileSlice readFile(PsiJavaFile file, PsiClass addressClass, PsiClass broadcastClass) {
        CharSequence text = file.getViewProvider().getContents();
        if (!SendApis.textMayCall(text) && !contains(text, "Subscribe")) {
            return FileSlice.EMPTY;
        }
        SliceBuilder builder = new SliceBuilder();
        file.accept(new JavaRecursiveElementWalkingVisitor() {
            @Override
            public void visitMethod(PsiMethod method) {
                if (declaresSubscribe(method)) {
                    readMethod(method, addressClass, broadcastClass, builder);
                }
                super.visitMethod(method);
            }

            @Override
            public void visitMethodCallExpression(PsiMethodCallExpression call) {
                String name = call.getMethodExpression().getReferenceName();
                if (name != null && SendApis.knownMethod(name)) {
                    RawSend raw = rawSend(call, addressClass);
                    if (raw != null) {
                        builder.sends.add(raw);
                    }
                }
                super.visitMethodCallExpression(call);
            }
        });
        String url = file.getVirtualFile().getUrl();
        return builder.isEmpty() ? FileSlice.EMPTY : builder.finish(url);
    }

    private static boolean declaresSubscribe(PsiMethod method) {
        for (PsiAnnotation annotation : method.getAnnotations()) {
            if (annotation.getNameReferenceElement() == null) {
                continue;
            }
            String name = annotation.getNameReferenceElement().getReferenceName();
            if ("Subscribe".equals(name) || "ExternalSubscribe".equals(name)) {
                return true;
            }
        }
        return false;
    }

    private static boolean contains(CharSequence text, String needle) {
        return text.toString().contains(needle);
    }

    private static void collectSenders(JavaPsiFacade facade,
                                       GlobalSearchScope scope,
                                       PsiClass addressClass,
                                       Map<String, SliceBuilder> builders) {
        Set<String> searched = new LinkedHashSet<>();
        for (SendApis.Api api : SendApis.apis()) {
            if (!searched.add(api.classFqn() + '#' + api.methodName())) {
                continue;
            }
            PsiClass owner = facade.findClass(api.classFqn(), scope);
            if (owner == null) {
                continue;
            }
            for (PsiMethod method : owner.findMethodsByName(api.methodName(), false)) {
                int addressIndex = EventBusPsi.addressParameterIndex(method, addressClass);
                if (addressIndex < 0) {
                    continue;
                }
                // 严格签名：只要解析到这个 Address 重载的引用，不扫整文件。
                MethodReferencesSearch.search(method, scope, true).forEach(reference -> {
                    rememberReference(reference, addressIndex, addressClass, builders);
                    return true;
                });
            }
        }
    }

    private static void rememberReference(PsiReference reference,
                                          int addressIndex,
                                          PsiClass addressClass,
                                          Map<String, SliceBuilder> builders) {
        PsiMethodCallExpression call = callOf(reference);
        if (call == null) {
            return;
        }
        RawSend raw = rawSendAt(call, addressIndex, addressClass);
        if (raw == null) {
            return;
        }
        String url = fileUrl(call.getContainingFile());
        if (url == null) {
            return;
        }
        builders.computeIfAbsent(url, ignored -> new SliceBuilder()).sends.add(raw);
    }

    private static @Nullable PsiMethodCallExpression callOf(PsiReference reference) {
        PsiElement element = reference.getElement();
        PsiReferenceExpression methodExpression = null;
        if (element instanceof PsiReferenceExpression expression) {
            methodExpression = expression;
        } else if (element.getParent() instanceof PsiReferenceExpression expression) {
            methodExpression = expression;
        }
        if (methodExpression == null) {
            return null;
        }
        PsiMethodCallExpression call = PsiTreeUtil.getParentOfType(methodExpression, PsiMethodCallExpression.class);
        if (call == null || call.getMethodExpression() != methodExpression) {
            return null;
        }
        return call;
    }

    private static @Nullable RawSend rawSend(PsiMethodCallExpression call, PsiClass addressClass) {
        String methodName = call.getMethodExpression().getReferenceName();
        if (methodName == null || !SendApis.knownMethod(methodName)) {
            return null;
        }
        PsiMethod resolved = call.resolveMethod();
        PsiClass owner = resolved == null ? null : resolved.getContainingClass();
        if (owner == null || owner.getQualifiedName() == null || !SendApis.matches(owner.getQualifiedName(), methodName)) {
            if (call.getMethodExpression().getQualifierExpression() instanceof PsiReferenceExpression qualifier
                    && qualifier.resolve() instanceof PsiClass qualifierClass
                    && qualifierClass.getQualifiedName() != null
                    && SendApis.matches(qualifierClass.getQualifiedName(), methodName)) {
                owner = qualifierClass;
            } else if (owner == null || owner.getQualifiedName() == null
                    || !SendApis.matches(owner.getQualifiedName(), resolved == null ? methodName : resolved.getName())) {
                return null;
            }
        }
        int addressIndex = -1;
        if (resolved != null && owner.equals(resolved.getContainingClass())) {
            int resolvedIndex = EventBusPsi.addressParameterIndex(resolved, addressClass);
            PsiExpression[] arguments = call.getArgumentList().getExpressions();
            if (resolvedIndex >= 0 && resolvedIndex < arguments.length
                    && EventBusPsi.enumConstant(arguments[resolvedIndex]) != null) {
                addressIndex = resolvedIndex;
            }
        }
        if (addressIndex < 0 && owner != null) {
            PsiExpression[] arguments = call.getArgumentList().getExpressions();
            for (PsiMethod method : owner.findMethodsByName(methodName, false)) {
                int candidate = EventBusPsi.addressParameterIndex(method, addressClass);
                if (candidate < 0 || candidate >= arguments.length || !arityMatches(method, arguments.length)) {
                    continue;
                }
                if (EventBusPsi.enumConstant(arguments[candidate]) != null) {
                    addressIndex = candidate;
                    break;
                }
            }
        }
        if (addressIndex < 0) {
            return null;
        }
        return rawSendAt(call, addressIndex, addressClass);
    }

    private static boolean arityMatches(PsiMethod method, int argCount) {
        int params = method.getParameterList().getParametersCount();
        if (method.isVarArgs()) {
            return argCount >= params - 1;
        }
        return argCount == params;
    }

    private static @Nullable RawSend rawSendAt(PsiMethodCallExpression call, int addressIndex, PsiClass addressClass) {
        PsiExpression[] arguments = call.getArgumentList().getExpressions();
        if (addressIndex < 0 || addressIndex >= arguments.length) {
            return null;
        }
        PsiEnumConstant constant = EventBusPsi.enumConstant(arguments[addressIndex]);
        AddressKey address = constant == null ? null : EventBusPsi.addressKey(constant);
        if (address == null || !constant.getContainingClass().isInheritor(addressClass, true)) {
            return null;
        }
        PsiMethod caller = PsiTreeUtil.getParentOfType(call, PsiMethod.class);
        PsiClass callerClass = caller == null ? null : caller.getContainingClass();
        if (caller == null || callerClass == null || callerClass.getQualifiedName() == null || caller.getName() == null) {
            return null;
        }
        int offset = argumentName(call, addressIndex) == null
                ? arguments[addressIndex].getTextRange().getStartOffset()
                : argumentName(call, addressIndex).getTextRange().getStartOffset();
        String simple = callerClass.getName() == null ? callerClass.getQualifiedName() : callerClass.getName();
        return new RawSend(offset, address, callerClass.getQualifiedName(), caller.getName(),
                EventBusPsi.parameterTypes(caller), simple + "#" + caller.getName(), addressIndex);
    }

    private static @Nullable PsiElement argumentName(PsiMethodCallExpression call, int addressIndex) {
        PsiExpression[] arguments = call.getArgumentList().getExpressions();
        if (addressIndex < 0 || addressIndex >= arguments.length) {
            return null;
        }
        if (arguments[addressIndex] instanceof PsiReferenceExpression reference && reference.getReferenceNameElement() != null) {
            return reference.getReferenceNameElement();
        }
        return arguments[addressIndex];
    }

    private static Set<PsiMethod> subscribeMethods(JavaPsiFacade facade, GlobalSearchScope scope, PsiClass subscribeClass) {
        LinkedHashSet<PsiMethod> methods = new LinkedHashSet<>(
                AnnotatedElementsSearch.searchPsiMethods(subscribeClass, scope).findAll());
        PsiClass external = facade.findClass(EventBusTypes.EXTERNAL, scope);
        if (external != null) {
            methods.addAll(AnnotatedElementsSearch.searchPsiMethods(external, scope).findAll());
        }
        return methods;
    }

    private static void readMethod(PsiMethod method, PsiClass addressClass, PsiClass broadcastClass, SliceBuilder builder) {
        HandlerId handlerId = EventBusPsi.handlerId(method);
        if (handlerId == null) {
            return;
        }
        for (PsiAnnotation annotation : method.getAnnotations()) {
            String qualifiedName = annotation.getQualifiedName();
            if (EventBusTypes.EXTERNAL.equals(qualifiedName)) {
                if (readDynamic(annotation, handlerId, builder.dynamic)) {
                    continue;
                }
                String host = hostVerticle(annotation);
                PsiAnnotationMemberValue nested = annotation.findDeclaredAttributeValue("subscribe");
                if (nested instanceof PsiAnnotation subscribe) {
                    readSubscribe(subscribe, handlerId, true, host, addressClass, broadcastClass, builder.handlers);
                }
            } else if (EventBusTypes.SUBSCRIBE.equals(qualifiedName)) {
                String host = method.getContainingClass() == null ? null : method.getContainingClass().getQualifiedName();
                readSubscribe(annotation, handlerId, false, host, addressClass, broadcastClass, builder.handlers);
            }
        }
    }

    private static boolean readDynamic(PsiAnnotation annotation, HandlerId handlerId, Set<HandlerId> dynamic) {
        PsiAnnotationMemberValue value = annotation.findDeclaredAttributeValue("dynamicEvent");
        if (value instanceof PsiLiteralExpression literal && literal.getValue() instanceof String name && !name.isEmpty()) {
            dynamic.add(handlerId);
            return true;
        }
        return false;
    }

    private static String hostVerticle(PsiAnnotation annotation) {
        PsiAnnotationMemberValue value = annotation.findDeclaredAttributeValue("verticle");
        if (value instanceof PsiClassObjectAccessExpression classLiteral) {
            return classLiteral.getOperand().getType().getCanonicalText();
        }
        return null;
    }

    private static void readSubscribe(PsiAnnotation subscribe,
                                      HandlerId handlerId,
                                      boolean external,
                                      String host,
                                      PsiClass addressClass,
                                      PsiClass broadcastClass,
                                      Map<AddressKey, Map<HandlerId, HandlerBinding>> handlers) {
        PsiElement resolved = subscribe.getNameReferenceElement() == null
                ? null
                : subscribe.getNameReferenceElement().resolve();
        if (!(resolved instanceof PsiClass annotationClass)) {
            return;
        }
        for (PsiNameValuePair pair : subscribe.getParameterList().getAttributes()) {
            String attributeName = pair.getName() == null || pair.getName().isEmpty() ? "value" : pair.getName();
            PsiMethod[] attributes = annotationClass.findMethodsByName(attributeName, false);
            if (attributes.length == 0 || attributes[0].getReturnType() == null) {
                continue;
            }
            PsiClass enumClass = enumClass(attributes[0]);
            if (enumClass == null || !enumClass.isEnum() || !enumClass.isInheritor(addressClass, true)) {
                continue;
            }
            boolean broadcast = broadcastClass != null && enumClass.isInheritor(broadcastClass, true);
            for (PsiEnumConstant constant : enumConstants(pair.getValue())) {
                AddressKey key = EventBusPsi.addressKey(constant);
                if (key == null) {
                    continue;
                }
                handlers.computeIfAbsent(key, ignored -> new LinkedHashMap<>())
                        .putIfAbsent(handlerId, new HandlerBinding(handlerId, broadcast, external, host));
            }
        }
    }

    private static PsiClass enumClass(PsiMethod attribute) {
        PsiType type = attribute.getReturnType();
        if (type instanceof PsiArrayType arrayType) {
            type = arrayType.getComponentType();
        }
        if (type instanceof PsiClassType classType) {
            return classType.resolve();
        }
        return null;
    }

    private static List<PsiEnumConstant> enumConstants(PsiAnnotationMemberValue value) {
        if (value == null) {
            return List.of();
        }
        if (value instanceof PsiArrayInitializerMemberValue array) {
            List<PsiEnumConstant> constants = new ArrayList<>();
            for (PsiAnnotationMemberValue initializer : array.getInitializers()) {
                PsiEnumConstant constant = EventBusPsi.enumConstant(initializer);
                if (constant != null) {
                    constants.add(constant);
                }
            }
            return constants;
        }
        PsiEnumConstant constant = EventBusPsi.enumConstant(value);
        return constant == null ? List.of() : List.of(constant);
    }

    private static @Nullable String fileUrl(PsiFile file) {
        if (file == null || file.getVirtualFile() == null) {
            return null;
        }
        return file.getVirtualFile().getUrl();
    }

    private static EventBusSnapshot finish(Map<String, SliceBuilder> builders) {
        Map<String, FileSlice> slices = new HashMap<>();
        builders.forEach((url, builder) -> {
            if (!builder.isEmpty()) {
                slices.put(url, builder.finish(url));
            }
        });
        return EventBusSnapshot.fromSlices(slices);
    }

    private record RawSend(int offset,
                           AddressKey address,
                           String classFqn,
                           String methodName,
                           String parameterTypes,
                           String display,
                           int addressIndex) {
    }

    private static final class SliceBuilder {
        private final Map<AddressKey, Map<HandlerId, HandlerBinding>> handlers = new TreeMap<>();
        private final Set<HandlerId> dynamic = new TreeSet<>();
        private final List<RawSend> sends = new ArrayList<>();

        private boolean isEmpty() {
            return handlers.isEmpty() && dynamic.isEmpty() && sends.isEmpty();
        }

        private FileSlice finish(String fileUrl) {
            Map<AddressKey, List<HandlerBinding>> handlerLists = new TreeMap<>();
            handlers.forEach((address, byHandler) -> {
                List<HandlerBinding> ordered = new ArrayList<>(byHandler.values());
                ordered.sort(Comparator.comparing(HandlerBinding::broadcast)
                        .thenComparing(binding -> binding.handler().classFqn())
                        .thenComparing(binding -> binding.handler().methodName()));
                handlerLists.put(address, List.copyOf(ordered));
            });
            sends.sort(Comparator.comparingInt(RawSend::offset));
            Map<String, Integer> ordinals = new HashMap<>();
            Map<AddressKey, List<SendSiteKey>> senderLists = new TreeMap<>();
            for (RawSend raw : sends) {
                String group = raw.classFqn + '\n' + raw.methodName + '\n' + raw.parameterTypes
                        + '\n' + raw.address.enumFqn() + '\n' + raw.address.constantName();
                int ordinal = ordinals.merge(group, 1, Integer::sum) - 1;
                senderLists.computeIfAbsent(raw.address, ignored -> new ArrayList<>()).add(new SendSiteKey(
                        fileUrl, raw.classFqn, raw.methodName, raw.parameterTypes,
                        raw.address.enumFqn(), raw.address.constantName(), ordinal, raw.display));
            }
            Map<AddressKey, List<SendSiteKey>> frozenSenders = new TreeMap<>();
            senderLists.forEach((address, sites) -> frozenSenders.put(address, List.copyOf(sites)));
            return new FileSlice(Map.copyOf(handlerLists), Map.copyOf(frozenSenders), Set.copyOf(dynamic));
        }
    }
}
