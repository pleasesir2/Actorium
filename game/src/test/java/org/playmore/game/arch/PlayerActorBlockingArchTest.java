package org.playmore.game.arch;

import com.tngtech.archunit.base.DescribedPredicate;
import com.tngtech.archunit.core.domain.JavaCall;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.lang.ArchRule;
import io.vertx.core.Context;
import io.vertx.core.Vertx;
import org.junit.BeforeClass;
import org.junit.Test;
import org.playmore.api.verticle.PlaymoreActor;
import org.playmore.game.domain.logic.playerservice.PlayerActor;

import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static org.junit.Assert.assertTrue;

/**
 * 玩家域的阻塞调用和裸定时器护栏。api 模块的规则扫不到 game 里的 {@link PlayerActor}。
 */
public class PlayerActorBlockingArchTest {

    private static JavaClasses classes;

    @BeforeClass
    public static void importClasses() {
        classes = new ClassFileImporter().importPackages("org.playmore.game.domain.logic.playerservice");
        assertTrue(classes.stream().anyMatch(c -> c.getName().equals(PlayerActor.class.getName())));
        assertTrue("规则未匹配到 PlayerActor，等于没生效",
                classes.that(com.tngtech.archunit.core.domain.JavaClass.Predicates.assignableTo(PlaymoreActor.class))
                        .size() >= 1);
    }

    @Test
    public void playerActorMustNotBlockTheShard() {
        DescribedPredicate<JavaCall> blocking = DescribedPredicate.describe(
                "Thread.sleep / Object.wait / Future.get / Thread.join / Semaphore.acquire",
                call -> {
                    String name = call.getTarget().getName();
                    var owner = call.getTargetOwner();
                    if (owner.isEquivalentTo(Thread.class) && ("sleep".equals(name) || "join".equals(name))) {
                        return true;
                    }
                    if (owner.isEquivalentTo(Object.class) && "wait".equals(name)) {
                        return true;
                    }
                    if (owner.isAssignableTo(Future.class) && "get".equals(name)) {
                        return true;
                    }
                    return owner.isAssignableTo(Semaphore.class) && "acquire".equals(name);
                });
        ArchRule rule = noClasses()
                .that().areAssignableTo(PlaymoreActor.class)
                .and().haveNameNotMatching(".*Test(\\$.*)?")
                .should().callMethodWhere(blocking)
                .because("Actor 线程被阻塞一次，整个分片连坐；重计算走 PlayerCompute.offload");
        rule.check(classes);
    }

    @Test
    public void playerserviceMustNotUseRawVertxTimers() {
        DescribedPredicate<JavaCall> rawTimer = DescribedPredicate.describe(
                "Vertx.setTimer/setPeriodic",
                call -> {
                    String name = call.getTarget().getName();
                    return ("setTimer".equals(name) || "setPeriodic".equals(name))
                            && call.getTargetOwner().isAssignableTo(Vertx.class);
                });
        ArchRule rule = noClasses()
                .that().resideInAPackage("org.playmore.game.domain.logic.playerservice..")
                .and().haveNameNotMatching(".*Test(\\$.*)?")
                .and().haveSimpleNameNotEndingWith("ChatCellRouteCache")
                .and().haveSimpleNameNotEndingWith("GatewayOfflineNotifier")
                .should().callMethodWhere(rawTimer)
                .because("玩家定时器走 PlayerActor.schedule，回调才会留在该玩家的 duplicate 上");
        rule.check(classes);
    }

    @Test
    public void playerserviceMustNotPutTaskStateOnSharedContext() {
        DescribedPredicate<JavaCall> sharedPut = DescribedPredicate.describe(
                "Context.put",
                call -> "put".equals(call.getTarget().getName())
                        && call.getTargetOwner().isAssignableTo(Context.class));
        ArchRule rule = noClasses()
                .that().resideInAPackage("org.playmore.game.domain.logic.playerservice..")
                .and().haveNameNotMatching(".*Test(\\$.*)?")
                .should().callMethodWhere(sharedPut)
                .because("任务级状态必须 putLocal，Context.put 在 duplicate 与 root 之间共享");
        rule.check(classes);
    }
}
