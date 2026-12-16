package com.admin.service.nft;

import com.admin.common.lang.R;
import com.admin.entity.*;
import com.admin.mapper.*;
import com.admin.service.QuotaPauseService;
import com.alibaba.fastjson2.JSONObject;
import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;
import com.baomidou.mybatisplus.core.conditions.update.UpdateWrapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.util.Objects;
import java.util.StringJoiner;

@Slf4j
@Service
public class EngineAccountingService {

    private static final long BYTES_PER_GB = 1073741824L;

    @Autowired(required = false)
    private EngineUsageCursorMapper cursorMapper;

    @Autowired(required = false)
    private EngineUsageBindingMapper bindingMapper;
    @Autowired
    private EngineResourceMapper resourceMapper;

    @Autowired(required = false)
    private ForwardMapper forwardMapper;

    @Autowired(required = false)
    private ForwardChainMapper forwardChainMapper;

    @Autowired(required = false)
    private UserMapper userMapper;

    @Autowired(required = false)
    private UserTunnelMapper userTunnelMapper;

    @org.springframework.context.annotation.Lazy
    @Autowired(required = false)
    private QuotaPauseService quotaPauseService;

    @org.springframework.context.annotation.Lazy
    @Autowired(required = false)
    private com.admin.service.BillingCycle billingCycle;

    @org.springframework.context.annotation.Lazy
    @Autowired(required = false)
    private com.admin.telegram.TelegramReminderPlans telegramReminderPlans;

    @Transactional(rollbackFor = Exception.class)
    public R processUsageV2(long nodeId, JSONObject payload) {
        if (payload == null) {
            return R.err("usage-v2 payload empty");
        }
        String resourceId = payload.getString("resourceId");
        String bindingId = payload.getString("bindingId");
        long meterEpoch = payload.getLongValue("meterEpoch");
        long seq = payload.getLongValue("seq");
        String rawDStr = payload.getString("rawD");
        String rawUStr = payload.getString("rawU");
        String digest = payload.getString("digest");
        boolean counterGap = payload.getBooleanValue("counterGap");

        if (resourceId == null || resourceId.isEmpty() || seq <= 0 || rawDStr == null || rawUStr == null) {
            return R.err("invalid usage-v2 fields");
        }

        BigInteger rawD;
        BigInteger rawU;
        try {
            rawD = new BigInteger(rawDStr);
            rawU = new BigInteger(rawUStr);
        } catch (NumberFormatException e) {
            return R.err("invalid decimal counter");
        }
        if (rawD.signum() < 0 || rawU.signum() < 0) {
            return R.err("negative counter rejected");
        }

        if (digest == null || digest.isBlank() || bindingId == null || bindingId.isBlank() || meterEpoch <= 0
                || rawD.bitLength() > 64 || rawU.bitLength() > 64) {
            return R.err("COUNTER_GAP: invalid usage identity, gap or overflow");
        }
        long now = System.currentTimeMillis();
        if (resourceMapper == null || cursorMapper == null || bindingMapper == null) return R.err("usage ledger unavailable");
        {
            if (!Objects.equals(payload.getLong("nodeId"), nodeId)
                    || !"nft_ip_bytes".equals(payload.getString("meterBasis"))
                    || payload.getString("instanceId") == null || payload.getString("instanceId").isBlank()
                    || payload.getLongValue("sampledAt") <= 0 || payload.getLongValue("sampledAt") > now + 60_000L
                    || !digest.equals(usageDigest(payload))) {
                return R.err("invalid usage identity or checksum");
            }
        }
        String instance = payload.getString("instanceId");
        if (instance.length()>32) return R.err("invalid instance identity");
        // Serialize accounting with /flow/upload and quota changes in owner order.
        EngineUsageBinding binding = bindingMapper.selectById(bindingId);
        User user = null;
        UserTunnel ut = null;
        if (binding != null && Objects.equals(nodeId,binding.getNodeId()) && "forward".equals(binding.getOwnerKind())) {
            if (binding.getUserId()!=null && userMapper!=null)
                user = userMapper.selectOne(new QueryWrapper<User>().eq("id",binding.getUserId()).last("FOR UPDATE"));
            if (binding.getForwardId()!=null && forwardMapper!=null)
                forwardMapper.selectOne(new QueryWrapper<Forward>().eq("id",binding.getForwardId()).last("FOR UPDATE"));
            if (binding.getUserTunnelId()!=null && binding.getUserTunnelId()>0 && userTunnelMapper!=null)
                ut = userTunnelMapper.selectOne(new QueryWrapper<UserTunnel>().eq("id",binding.getUserTunnelId()).last("FOR UPDATE"));
        }
        EngineUsageCursor cursor = cursorMapper.selectOne(new QueryWrapper<EngineUsageCursor>()
                .eq("node_id", nodeId)
                .eq("resource_id", resourceId)
                .eq("meter_epoch", meterEpoch)
                .last("FOR UPDATE"));
        if (cursor!=null && cursor.getInstanceId()!=null && !instance.equals(cursor.getInstanceId())) {
            meterBlocked(nodeId,resourceId,meterEpoch,bindingId,true);
            return R.err("COUNTER_GAP: instance changed");
        }

        // Older nodes queued a gap marker when the kernel restarted at zero.
        // Only a subsequently healthy meter with the exact already-settled totals
        // can close that marker. Never infer or charge bytes across a gap.
        boolean settledGap = cursor == null
                ? seq == 1 && rawD.signum() == 0 && rawU.signum() == 0
                : bindingId.equals(cursor.getBindingId())
                    && rawDStr.equals(cursor.getRawD()) && rawUStr.equals(cursor.getRawU());
        if (counterGap && (!Boolean.TRUE.equals(payload.get("counterRecovered")) || !settledGap)) {
            meterBlocked(nodeId,resourceId,meterEpoch,bindingId,true);
            return R.err("COUNTER_GAP: no matching settled counters");
        }
        if (cursor != null) {
            if (cursor.getBindingId() != null && !bindingId.equals(cursor.getBindingId())) return R.err("usage binding conflict");
            if (seq == cursor.getLastSeq() && Objects.equals(digest, cursor.getLastDigest())
                    && rawDStr.equals(cursor.getRawD()) && rawUStr.equals(cursor.getRawU())) {
                // Idempotent replay of identical sequence + digest
                return R.ok(JSONObject.of("ackSeq", seq, "rawD", cursor.getRawD(), "rawU", cursor.getRawU(),
                        "meterEpoch", meterEpoch, "digest", cursor.getLastDigest()));
            }
            if (seq <= cursor.getLastSeq()) {
                return R.err("stale or conflicting usage sequence");
            }
        }

        if (seq != (cursor == null ? 1 : cursor.getLastSeq() + 1)) { meterBlocked(nodeId,resourceId,meterEpoch,bindingId,true); return R.err("usage sequence gap"); }
        BigInteger prevD = cursor != null && cursor.getRawD() != null ? new BigInteger(cursor.getRawD()) : BigInteger.ZERO;
        BigInteger prevU = cursor != null && cursor.getRawU() != null ? new BigInteger(cursor.getRawU()) : BigInteger.ZERO;
        if (rawD.compareTo(prevD) < 0 || rawU.compareTo(prevU) < 0) {
            log.warn("node {} resource {} meterEpoch {} reported counter regression ({}/{} < {}/{})",
                    nodeId, resourceId, meterEpoch, rawD, rawU, prevD, prevU);
            meterBlocked(nodeId,resourceId,meterEpoch,bindingId,true);
            return R.err("COUNTER_GAP: counter regression rejected");
        }

        BigInteger deltaDBig = rawD.subtract(prevD);
        BigInteger deltaUBig = rawU.subtract(prevU);
        if (deltaDBig.bitLength() > 62 || deltaUBig.bitLength() > 62) {
            return R.err("counter delta overflow");
        }
        // Round the cumulative counters, so sample boundaries cannot change the bill.

        long chargedD = 0L;
        long chargedU = 0L;

        if (binding == null || !Objects.equals(binding.getNodeId(), nodeId)
                || !bindingId.equals(binding.getBindingId()) || "SETTLED".equals(binding.getSettlementStatus())) {
            return R.err("unknown or closed usage binding");
        }
        {
            EngineResource resource = resourceMapper.selectOne(new QueryWrapper<EngineResource>()
                    .eq("node_id", nodeId).eq("resource_id", resourceId).last("FOR UPDATE"));
            if (resource == null || !Objects.equals(resource.getMeterEpoch(), meterEpoch)
                    || !Objects.equals(resource.getBindingId(), bindingId)
                    || !Objects.equals(resource.getOwnerKind(), binding.getOwnerKind())
                    || !Objects.equals(resource.getOwnerId(), binding.getOwnerId())
                    || !("forward".equals(resource.getRole()) || "entry".equals(resource.getRole()))) {
                return R.err("usage resource, epoch or owner mismatch");
            }
        }
        if (!counterGap) {
            BigDecimal ratio = binding.getTrafficRatio() != null ? binding.getTrafficRatio() : BigDecimal.ONE;
            long flowMul = Objects.equals(binding.getFlowMode(), 2) ? 2L : 1L;
            try {
                chargedD = scaledDelta(rawD, prevD, ratio, flowMul);
                chargedU = scaledDelta(rawU, prevU, ratio, flowMul);
            } catch (ArithmeticException overflow) {
                meterBlocked(nodeId,resourceId,meterEpoch,bindingId,true);
                return R.err("usage charge overflow");
            }

            if ("forward".equals(binding.getOwnerKind()) && binding.getForwardId() != null && forwardMapper != null) {
                var today = java.time.LocalDate.now();
                if (billingCycle != null && binding.getUserId() != null) {
                    if (billingCycle.settleLocked(binding.getUserId().intValue(), false, binding.getUserId().intValue(), today, null) && user != null) {
                        user.setInFlow(0L);
                        user.setOutFlow(0L);
                    }
                    if (ut != null && billingCycle.settleLocked(binding.getUserId().intValue(), true, ut.getId(), today, null)) {
                        ut.setInFlow(0L);
                        ut.setOutFlow(0L);
                    }
                }

                var userBefore = user == null ? null : com.admin.telegram.TelegramReminderPlans.balance(user.getFlow(), user.getInFlow(), user.getOutFlow());
                var grantBefore = ut == null ? null : com.admin.telegram.TelegramReminderPlans.balance(ut.getFlow(), ut.getInFlow(), ut.getOutFlow());
                forwardMapper.update(null, new UpdateWrapper<Forward>()
                        .eq("id", binding.getForwardId())
                        .setSql("in_flow = in_flow + " + chargedD + ", out_flow = out_flow + " + chargedU));

                if (binding.getUserId() != null && userMapper != null) {
                    userMapper.update(null, new UpdateWrapper<User>()
                            .eq("id", binding.getUserId())
                            .setSql("in_flow = in_flow + " + chargedD + ", out_flow = out_flow + " + chargedU));
                    user = userMapper.selectById(binding.getUserId());
                    if (binding.getUserTunnelId() != null && binding.getUserTunnelId() > 0 && userTunnelMapper != null) {
                        userTunnelMapper.update(null, new UpdateWrapper<UserTunnel>()
                                .eq("id", binding.getUserTunnelId())
                                .setSql("in_flow = in_flow + " + chargedD + ", out_flow = out_flow + " + chargedU));
                        ut = userTunnelMapper.selectById(binding.getUserTunnelId());
                    }
                    if (quotaPauseService != null) {
                        if (shouldPauseUserOnly(user, now)) {
                            quotaPauseService.mark(binding.getUserId(), null);
                        } else if (binding.getUserTunnelId() != null && binding.getUserTunnelId() > 0
                                && shouldPauseTunnel(ut, now)) {
                            quotaPauseService.mark(binding.getUserId(), binding.getTunnelId() == null ? null : binding.getTunnelId().intValue());
                        }
                    }
                    if (telegramReminderPlans != null && (chargedD > 0 || chargedU > 0) && user != null
                            && !Objects.equals(user.getRoleId(), 0)
                            && Boolean.TRUE.equals(user.getTelegramNotifyEnabled())
                            && user.getTelegramChatId() != null) {

                        var before = com.admin.telegram.TelegramReminderPlans.balance(user.getFlow(), user.getInFlow(), user.getOutFlow());
                        telegramReminderPlans.flow(binding.getUserId().intValue(), false, binding.getUserId().intValue(),
                                userBefore == null ? before : userBefore, before, false);
                        if (ut != null) {
                            var utBefore = com.admin.telegram.TelegramReminderPlans.balance(ut.getFlow(), ut.getInFlow(), ut.getOutFlow());
                            telegramReminderPlans.flow(binding.getUserId().intValue(), true, ut.getId(),
                                    grantBefore == null ? utBefore : grantBefore, utBefore, false);
                        }
                    }
                }
            } else if ("chain".equals(binding.getOwnerKind()) && binding.getOwnerId() != null && forwardChainMapper != null) {
                forwardChainMapper.update(null, new UpdateWrapper<ForwardChain>()
                        .eq("id", binding.getOwnerId())
                        .setSql("in_flow = in_flow + " + chargedD + ", out_flow = out_flow + " + chargedU));
            }
        }


        if (cursor == null) {
            EngineUsageCursor created = new EngineUsageCursor();
            created.setNodeId(nodeId);
            created.setInstanceId(instance);
            created.setResourceId(resourceId);
            created.setMeterEpoch(meterEpoch);
            created.setLastSeq(seq);
            created.setRawD(rawD.toString());
            created.setRawU(rawU.toString());
            created.setChargedD(chargedD);
            created.setChargedU(chargedU);
            created.setMeterBasis("nft_ip_bytes");
            created.setBindingId(bindingId);
            created.setLastDigest(digest);
            created.setFinalized(false);
            created.setUpdatedAt(now);
            cursorMapper.insert(created);
        } else {
            cursorMapper.update(null, new UpdateWrapper<EngineUsageCursor>()
                    .eq("node_id", nodeId)
                    .eq("resource_id", resourceId)
                    .eq("meter_epoch", meterEpoch)
                    .set("instance_id",instance)
                    .set("last_seq", seq)
                    .set("raw_d", rawD.toString())
                    .set("raw_u", rawU.toString())
                    .set("charged_d", safeAdd(cursor.getChargedD(), chargedD))
                    .set("charged_u", safeAdd(cursor.getChargedU(), chargedU))
                    .set("last_digest", digest)
                    .set("updated_at", now));
        }

        meterBlocked(nodeId,resourceId,meterEpoch,bindingId,false);
        return R.ok(JSONObject.of("ackSeq", seq, "rawD", rawD.toString(), "rawU", rawU.toString(),
                "meterEpoch", meterEpoch, "digest", digest));
    }

    private void meterBlocked(long node,String rid,long epoch,String binding,boolean value) {
        resourceMapper.update(null,new UpdateWrapper<EngineResource>()
                .eq("node_id",node).eq("resource_id",rid).eq("meter_epoch",epoch).eq("binding_id",binding)
                .ne("meter_blocked",value).set("meter_blocked",value));
    }

    static String usageDigest(JSONObject b) {
        StringJoiner fields = new StringJoiner("|");
        for (String key : new String[]{"nodeId","instanceId","resourceId","bindingId","meterEpoch",
                "seq","policyEpoch","rawD","rawU","sampledAt"}) {
            fields.add(b.getString(key));
        }
        try {
            byte[] bytes = fields.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8);
            return "sha256:" + java.util.HexFormat.of().formatHex(java.security.MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (java.security.NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    public EngineUsageBinding createBinding(String ownerKind, long ownerId, Long forwardId, Long userId,
                                            Long userTunnelId, Long tunnelId, long nodeId,
                                            BigDecimal ratio, int flowMode, Integer settledPeriod) {
        if (bindingMapper == null) return null;
        long now = System.currentTimeMillis();
        EngineUsageBinding b = new EngineUsageBinding();
        b.setBindingId("ub-" + java.util.UUID.randomUUID());
        b.setOwnerKind(ownerKind);
        b.setOwnerId(ownerId);
        b.setForwardId(forwardId);
        b.setUserId(userId);
        b.setUserTunnelId(userTunnelId);
        b.setTunnelId(tunnelId);
        b.setNodeId(nodeId);
        b.setMeterBasis("nft_ip_bytes");
        b.setTrafficRatio(ratio != null ? ratio : BigDecimal.ONE);
        b.setFlowMode(flowMode);
        b.setSettledPeriod(settledPeriod);
        b.setValidFrom(now);
        b.setSettlementStatus("ACTIVE");
        b.setCreatedAt(now);
        b.setUpdatedAt(now);
        bindingMapper.insert(b);
        return b;
    }

    // Called only with terminal node evidence, in the resource deletion transaction.
    // Both transports can share one binding. Retiring just one must keep the other billable.
    public void settleRetiredBindings(java.util.Collection<String> ids) {
        if (bindingMapper == null || ids == null || ids.isEmpty()) return;
        long now = System.currentTimeMillis();
        bindingMapper.update(null, new UpdateWrapper<EngineUsageBinding>()
                .in("binding_id", ids).in("settlement_status", "ACTIVE", "FROZEN")
                .notExists("SELECT 1 FROM engine_resource r WHERE r.binding_id = engine_usage_binding.binding_id")
                .set("settlement_status", "SETTLED").setSql("valid_to=COALESCE(valid_to," + now + ")")
                .set("updated_at", now));
    }

    public void freezeBinding(String id) {
        if (bindingMapper == null || id == null) return;
        long now = System.currentTimeMillis();
        bindingMapper.update(null, new UpdateWrapper<EngineUsageBinding>()
                .eq("binding_id",id).eq("settlement_status","ACTIVE")
                .set("settlement_status","FROZEN").set("valid_to",now).set("updated_at",now));
    }

    public void freezeBindingsForOwner(String ownerKind, long ownerId) {
        if (bindingMapper == null) return;
        long now = System.currentTimeMillis();
        bindingMapper.update(null, new UpdateWrapper<EngineUsageBinding>()
                .eq("owner_kind", ownerKind)
                .eq("owner_id", ownerId)
                .eq("settlement_status", "ACTIVE")
                .set("settlement_status", "FROZEN")
                .set("valid_to", now)
                .set("updated_at", now));
    }

    static long scaledDelta(BigInteger total, BigInteger previous, BigDecimal ratio, long flowMul) {
        BigDecimal end = new BigDecimal(total).multiply(ratio).setScale(0, RoundingMode.FLOOR);
        BigDecimal start = new BigDecimal(previous).multiply(ratio).setScale(0, RoundingMode.FLOOR);
        return Math.multiplyExact(end.subtract(start).longValueExact(), flowMul);
    }

    private static boolean shouldPauseTunnel(UserTunnel ut, long now) {
        if (ut == null || !Objects.equals(ut.getStatus(), 1)) return true;
        if (ut.getExpTime() == null || ut.getExpTime() <= now) return true;
        if (ut.getFlow() == null || ut.getFlow() <= 0) return true;
        return atQuota(ut.getInFlow(), ut.getOutFlow(), ut.getFlow());
    }

    private static boolean shouldPauseUserOnly(User user, long now) {
        if (user == null || !Objects.equals(user.getStatus(), 1)) return true;
        if (user.getExpTime() == null || user.getExpTime() <= now) return true;
        if (Objects.equals(user.getRoleId(),0)) return false;
        if (user.getFlow() == null || user.getFlow() <= 0) return true;
        return atQuota(user.getInFlow(), user.getOutFlow(), user.getFlow());
    }

    private static boolean atQuota(Long in, Long out, long quotaGb) {
        return BigInteger.valueOf(safeLong(in)).add(BigInteger.valueOf(safeLong(out)))
                .compareTo(BigInteger.valueOf(quotaGb).multiply(BigInteger.valueOf(BYTES_PER_GB))) >= 0;
    }

    private static long safeLong(Long v) {
        return v == null ? 0L : Math.max(0L, v);
    }

    private static long safeAdd(Long a, long b) {
        return Math.addExact(a == null ? 0L : a, b);
    }
}
