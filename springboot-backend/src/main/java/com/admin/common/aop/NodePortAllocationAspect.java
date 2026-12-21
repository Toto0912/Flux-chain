package com.admin.common.aop;

import org.aspectj.lang.ProceedingJoinPoint;
import com.admin.common.lang.R;

import org.aspectj.lang.annotation.Around;
import org.aspectj.lang.annotation.Aspect;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;

import java.util.concurrent.locks.ReentrantLock;

/**
 * The panel runs as a single backend instance. Hold one configuration lock
 * across allocation, node deployment, persistence and transaction completion.
 * Transfer traffic and path probes do not acquire this lock.
 */
@Aspect
@Component
@Order(Ordered.HIGHEST_PRECEDENCE + 10)
public class NodePortAllocationAspect {
    private final ReentrantLock mutationLock = new ReentrantLock(true);

    // Runs outside Spring's transaction interceptor, so a waiting allocator
    // cannot read ports until the preceding transaction has actually committed.
    @Around(value = "@annotation(options)", argNames = "operation,options")
    public Object serialize(ProceedingJoinPoint operation, com.admin.common.annotation.SerializeNodePorts options) throws Throwable {
        boolean outermost = !mutationLock.isHeldByCurrentThread();
        Object result = locked(operation, options.boundedWait());
        if (outermost && result instanceof OutsideMutation deferred) {
            // Both the service monitor and the transaction interceptor have
            // returned. The second pass repeats validation on fresh rows.
            return deferred.action.run(() -> (R) locked(operation, options.boundedWait()));
        }
        return result;
    }

    @FunctionalInterface public interface Recheck { R run() throws Throwable; }
    @FunctionalInterface public interface Unlocked { R run(Recheck recheck) throws Throwable; }

    private static final class OutsideMutation extends R {
        final Unlocked action;
        OutsideMutation(Unlocked action) {
            this.action = action;
            setCode(409);
            setMsg("配置尚未提交");
        }
    }

    /** Resume orchestration after releasing the allocation lock and target monitor. */
    public static R outside(Unlocked action) { return new OutsideMutation(action); }

    private Object locked(ProceedingJoinPoint operation, boolean bounded) throws Throwable {
        if (bounded) {
            if (!mutationLock.tryLock(2, java.util.concurrent.TimeUnit.SECONDS))
                return com.admin.common.lang.R.err(409, "配置操作繁忙，本次请求尚未执行，请重试");
        } else {
            mutationLock.lock();
        }
        try {
            // Probe persistence uses the chain service's monitor. Keep that
            // monitor until commit too, so it cannot overwrite a deployment
            // using a snapshot read in the gap before transaction completion.
            synchronized (operation.getTarget()) {
                return operation.proceed();
            }
        } finally {
            mutationLock.unlock();
        }
    }
}
