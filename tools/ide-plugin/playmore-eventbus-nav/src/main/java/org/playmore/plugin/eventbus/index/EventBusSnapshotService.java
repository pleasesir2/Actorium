package org.playmore.plugin.eventbus.index;

import com.intellij.codeInsight.daemon.DaemonCodeAnalyzer;
import com.intellij.openapi.application.ApplicationManager;
import com.intellij.openapi.application.ModalityState;
import com.intellij.openapi.application.ReadAction;
import com.intellij.openapi.project.DumbService;
import com.intellij.openapi.project.Project;
import com.intellij.openapi.vfs.VirtualFile;
import com.intellij.psi.PsiFile;
import com.intellij.psi.PsiJavaFile;
import com.intellij.psi.PsiManager;
import com.intellij.psi.PsiTreeChangeAdapter;
import com.intellij.psi.PsiTreeChangeEvent;
import com.intellij.util.concurrency.AppExecutorUtil;
import com.intellij.util.ui.update.MergingUpdateQueue;
import com.intellij.util.ui.update.Update;
import org.jetbrains.annotations.NotNull;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 项目级快照。监听器只记下改过的文件；停手后再按文件增量替换。
 * 贡献没变就不刷新高亮。
 */
public final class EventBusSnapshotService {

    private static final int INCREMENTAL_FILE_LIMIT = 32;

    private final Project project;
    private final ConcurrentHashMap<VirtualFile, Integer> dirty = new ConcurrentHashMap<>();
    private final AtomicInteger tick = new AtomicInteger();
    private final AtomicBoolean full = new AtomicBoolean(true);
    private final MergingUpdateQueue queue;
    private volatile EventBusSnapshot snapshot = EventBusSnapshot.NOT_READY;

    public EventBusSnapshotService(Project project) {
        this.project = project;
        if (ApplicationManager.getApplication().isUnitTestMode()) {
            this.queue = null;
            return;
        }
        this.queue = new MergingUpdateQueue("PlaymoreEventBusNav", 300, true, null, project);
        queue.setRestartTimerOnAdd(true);
        PsiManager.getInstance(project).addPsiTreeChangeListener(new PsiTreeChangeAdapter() {
            @Override
            public void childAdded(@NotNull PsiTreeChangeEvent event) {
                onPsi(event);
            }

            @Override
            public void childRemoved(@NotNull PsiTreeChangeEvent event) {
                onPsi(event);
            }

            @Override
            public void childReplaced(@NotNull PsiTreeChangeEvent event) {
                onPsi(event);
            }

            @Override
            public void childrenChanged(@NotNull PsiTreeChangeEvent event) {
                onPsi(event);
            }

            @Override
            public void propertyChanged(@NotNull PsiTreeChangeEvent event) {
                String property = event.getPropertyName();
                if (PsiTreeChangeEvent.PROP_FILE_NAME.equals(property)
                        || PsiTreeChangeEvent.PROP_DIRECTORY_NAME.equals(property)) {
                    full.set(true);
                    schedule();
                }
            }
        }, project);
        schedule();
    }

    public static EventBusSnapshotService getInstance(Project project) {
        return project.getService(EventBusSnapshotService.class);
    }

    public EventBusSnapshot snapshot() {
        return snapshot;
    }

    public void replaceSnapshot(EventBusSnapshot next) {
        publish(next);
    }

    private void onPsi(PsiTreeChangeEvent event) {
        PsiFile file = event.getFile();
        if (file instanceof PsiJavaFile javaFile && javaFile.getVirtualFile() != null) {
            dirty.put(javaFile.getVirtualFile(), tick.incrementAndGet());
        } else if (file == null) {
            full.set(true);
        } else {
            return;
        }
        schedule();
    }

    private void schedule() {
        if (queue != null) {
            queue.queue(Update.create(this, this::submitRebuild));
        }
    }

    private void submitRebuild() {
        if (ApplicationManager.getApplication().isUnitTestMode()) {
            return;
        }
        boolean rebuildAll = full.get();
        int seenTick = tick.get();
        Map<VirtualFile, Integer> batch = new HashMap<>(dirty);
        ReadAction.nonBlocking(() -> rebuild(rebuildAll, batch))
                .inSmartMode(project)
                .expireWith(project)
                .coalesceBy(this)
                .finishOnUiThread(ModalityState.nonModal(), result -> {
                    publish(result);
                    if (rebuildAll) {
                        if (tick.get() == seenTick) {
                            full.set(false);
                            dirty.clear();
                        } else {
                            full.set(true);
                            submitRebuild();
                        }
                        return;
                    }
                    batch.forEach(dirty::remove);
                    if (full.get() || !dirty.isEmpty()) {
                        submitRebuild();
                    }
                })
                .submit(AppExecutorUtil.getAppExecutorService());
    }

    private EventBusSnapshot rebuild(boolean rebuildAll, Map<VirtualFile, Integer> batch) {
        if (DumbService.isDumb(project)) {
            return snapshot.ready() ? snapshot : EventBusSnapshot.NOT_READY;
        }
        EventBusSnapshot current = snapshot;
        if (rebuildAll || !current.ready() || batch.size() > INCREMENTAL_FILE_LIMIT) {
            return EventBusIndex.capture(project);
        }
        if (!current.applicable()) {
            return EventBusIndex.capture(project);
        }
        List<VirtualFile> files = new ArrayList<>(batch.keySet());
        EventBusSnapshot next = current;
        for (VirtualFile file : files) {
            if (!file.isValid()) {
                next = next.withSlice(file.getUrl(), FileSlice.EMPTY);
                continue;
            }
            PsiFile psi = PsiManager.getInstance(project).findFile(file);
            if (psi instanceof PsiJavaFile javaFile) {
                next = EventBusIndex.replaceFile(next, javaFile);
            } else {
                next = next.withSlice(file.getUrl(), FileSlice.EMPTY);
            }
        }
        return next;
    }

    private void publish(EventBusSnapshot next) {
        if (next.equals(snapshot)) {
            return;
        }
        snapshot = next;
        if (ApplicationManager.getApplication().isUnitTestMode() || !next.ready()) {
            return;
        }
        DaemonCodeAnalyzer.getInstance(project).restart();
    }
}
