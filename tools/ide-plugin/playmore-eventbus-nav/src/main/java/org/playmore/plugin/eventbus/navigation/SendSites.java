package org.playmore.plugin.eventbus.navigation;

import com.intellij.openapi.application.ReadAction;
import com.intellij.openapi.fileEditor.OpenFileDescriptor;
import com.intellij.openapi.project.Project;
import com.intellij.openapi.vfs.VirtualFile;
import com.intellij.psi.PsiElement;
import org.playmore.plugin.eventbus.index.EventBusIndex;
import org.playmore.plugin.eventbus.model.SendSiteKey;

public final class SendSites {

    private SendSites() {
    }

    public static PsiElement resolve(Project project, SendSiteKey site) {
        return EventBusIndex.locate(project, site);
    }

    public static void navigate(Project project, SendSiteKey site) {
        int[] offset = new int[1];
        VirtualFile file = ReadAction.compute(() -> {
            PsiElement element = EventBusIndex.locate(project, site);
            if (element == null || element.getContainingFile() == null) {
                return null;
            }
            offset[0] = element.getTextRange().getStartOffset();
            return element.getContainingFile().getVirtualFile();
        });
        if (file == null) {
            return;
        }
        new OpenFileDescriptor(project, file, offset[0]).navigate(true);
    }
}
