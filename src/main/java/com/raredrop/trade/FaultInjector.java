package com.raredrop.trade;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.messaging.MessagingException;
import org.springframework.stereotype.Component;

import java.util.concurrent.ThreadLocalRandom;

/** 故障注入（spec §8），默认全关，仅测试和压测打开。 */
@Component
public class FaultInjector {
    @Value("${raredrop.fault.send-timeout-rate:0}") private double sendTimeoutRate;
    @Value("${raredrop.fault.lost-commit-rate:0}") private double lostCommitRate;
    @Value("${raredrop.fault.crash-after-reserve-rate:0}") private double crashAfterReserveRate;

    /** 消息已真正发出后，假装发送超时。 */
    public void afterSend() {
        if (hit(sendTimeoutRate)) throw new MessagingException("injected send timeout (message was actually sent)");
    }

    /** 本地事务已成功，但提交确认丢失（或进程在提交前挂掉）。 */
    public boolean loseCommit() { return hit(lostCommitRate); }

    /** 普通消息方案：Lua 成功后、发消息前进程挂掉。 */
    public boolean crashAfterReserve() { return hit(crashAfterReserveRate); }

    private static boolean hit(double rate) { return rate > 0 && ThreadLocalRandom.current().nextDouble() < rate; }

    void setRates(double sendTimeout, double lostCommit, double crashAfterReserve) {
        this.sendTimeoutRate = sendTimeout;
        this.lostCommitRate = lostCommit;
        this.crashAfterReserveRate = crashAfterReserve;
    }
}
