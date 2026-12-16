package com.admin.controller;

import com.admin.common.aop.LogAnnotation;
import com.admin.common.dto.FlowDto;
import com.admin.common.dto.GostConfigDto;
import com.admin.common.task.CheckGostConfigAsync;
import com.admin.common.utils.AESCrypto;
import com.admin.entity.*;
import com.admin.service.ForwardChainService;
import com.admin.service.QuotaPauseService;
import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;
import com.baomidou.mybatisplus.core.conditions.update.UpdateWrapper;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/flow")
@CrossOrigin
@Slf4j
public class FlowController extends BaseController {
    private static final Pattern RULE = Pattern.compile("([1-9][0-9]*)_([1-9][0-9]*)_(0|[1-9][0-9]*)(?:_(tcp|udp|tls))?");
    private static final Pattern CHAIN = Pattern.compile("fc_([1-9][0-9]*)_(tcp|udp)");
    private static final long GB = 1024L * 1024 * 1024;

    @Resource
    private com.admin.service.nft.EngineAccountingService engineAccountingService;
    @Resource private com.admin.service.nft.EngineDeploymentService deployments;
    private static final ConcurrentHashMap<String, AESCrypto> CRYPTO = new ConcurrentHashMap<>();
    @Resource ForwardChainService forwardChainService;
    @Resource CheckGostConfigAsync checkGostConfigAsync;
    @Resource QuotaPauseService quotaPause;

    public static void forgetSecret(String secret) {
        if (secret != null) CRYPTO.remove(secret);
    }

    private Node authenticate(String query, String header) {
        String secret = header != null && !header.isBlank() ? header : query;
        if (secret == null || secret.isBlank()) return null;
        return nodeService.getOne(new QueryWrapper<Node>().eq("secret", secret));
    }

    private JSONObject decode(String raw, Node node) {
        JSONObject body = JSON.parseObject(raw);
        if (body == null) throw new IllegalArgumentException();
        if (body.getBooleanValue("encrypted")) {
            AESCrypto crypto = CRYPTO.computeIfAbsent(node.getSecret(), AESCrypto::create);
            body = JSON.parseObject(crypto.decryptString(body.getString("data")));
            if (body == null) throw new IllegalArgumentException();
        }
        return body;
    }

    @RequestMapping("/test")
    public String test() { return "test"; }

    @PostMapping("/config")
    @LogAnnotation
    public ResponseEntity<String> config(@RequestBody String rawData,
            @RequestParam(value = "secret", required = false) String query,
            @RequestHeader(value = "X-Node-Secret", required = false) String header) {
        Node node = authenticate(query, header);
        if (node == null) return ResponseEntity.status(401).body("unauthorized");
        GostConfigDto config;
        JSONObject body;
        try { body=decode(rawData,node); config=body.toJavaObject(GostConfigDto.class); }
        catch (RuntimeException e) { return ResponseEntity.badRequest().body("invalid configuration"); }
        deployments.noteInventory(node.getId(),body);
        checkGostConfigAsync.cleanNodeConfigs(node.getId().toString(), config);
        return ResponseEntity.ok("ok");
    }

    @Resource private org.springframework.transaction.support.TransactionTemplate transactions;

    @PostMapping("/upload")
    @LogAnnotation
    public ResponseEntity<String> uploadFlowData(@RequestBody String rawData,
            @RequestParam(value = "secret", required = false) String query,
            @RequestHeader(value = "X-Node-Secret", required = false) String header) {
        for(int attempt=0; ;attempt++) {
            try { return transactions.execute(status -> accountReport(rawData,query,header)); }
            catch (org.springframework.dao.DataAccessException e) {
                if (!confirmedDeadlock(e)) throw e;
                if (attempt >= 1) return ResponseEntity.status(409).header("X-FluxChain-Accounting","rolled-back").body("rolled-back");
            }
        }
    }

    @PostMapping("/usage-v2")
    @LogAnnotation
    public ResponseEntity<String> usageV2(@RequestBody String rawData,
            @RequestParam(value = "secret", required = false) String query,
            @RequestHeader(value = "X-Node-Secret", required = false) String header) {
        Node node = authenticate(query, header);
        if (node == null) return ResponseEntity.status(401).body("unauthorized");
        JSONObject payload;
        try {
            payload = decode(rawData, node);
        } catch (RuntimeException e) {
            return ResponseEntity.badRequest().body("invalid usage-v2 payload");
        }
        for (int attempt = 0; ; attempt++) {
            try {
                com.admin.common.lang.R res = transactions.execute(status -> engineAccountingService.processUsageV2(node.getId(), payload));
                if (res != null && res.getCode() == 0) {
                    if (payload.getIntValue("ackVersion") == 2 && res.getData() instanceof JSONObject ack) {
                        ack.put("instanceId", payload.getString("instanceId"));
                        ack.put("bindingId", payload.getString("bindingId"));
                        ack.put("resourceId", payload.getString("resourceId"));
                        return ResponseEntity.ok(ack.toJSONString());
                    }
                    return ResponseEntity.ok("ok");
                }
                return ResponseEntity.badRequest().body(res != null ? res.getMsg() : "usage-v2 rejected");
            } catch (org.springframework.dao.DataAccessException e) {
                if (!confirmedDeadlock(e)) throw e;
                if (attempt >= 1) {
                    return ResponseEntity.status(409).header("X-FluxChain-Accounting", "rolled-back").body("rolled-back");
                }
            }
        }
    }

    private boolean confirmedDeadlock(Throwable cause) {
        while(cause!=null){
            if(cause instanceof java.sql.SQLException sql && sql.getErrorCode()==1213 && "40001".equals(sql.getSQLState()))return true;
            cause=cause.getCause();
        }
        return false;
    }

    private ResponseEntity<String> accountReport(String rawData,String query,String header) {
        Node node = authenticate(query, header);
        if (node == null) return ResponseEntity.status(401).body("unauthorized");
        FlowDto flow;
        try {
            JSONObject input = decode(rawData, node);
            flow = new FlowDto();
            flow.setN(input.getString("n"));
            flow.setD(counter(input.get("d")));
            flow.setU(counter(input.get("u")));
        } catch (RuntimeException e) { return ResponseEntity.badRequest().body("invalid report"); }
        String name = flow.getN();
        if (name == null) return ResponseEntity.badRequest().body("invalid service");
        if ("web_api".equals(name) || name.startsWith("fcx_")) return ResponseEntity.ok("ok");
        Matcher chainName = CHAIN.matcher(name);
        Matcher rule = RULE.matcher(name);
        try {
            if (chainName.matches()) {
                ForwardChain chain = forwardChainService.getOne(new QueryWrapper<ForwardChain>()
                        .eq("id", Long.parseLong(chainName.group(1))).last("FOR UPDATE"));
                if (chain == null || !Objects.equals(chain.getInNodeId(), node.getId())) return forbidden();
                if (flow.getD() != 0 || flow.getU() != 0)
                    requireUpdate(forwardChainService.update(increment(chain.getId(), flow.getD(), flow.getU())));
                return ResponseEntity.ok("ok");
            }
            if (!rule.matches()) return ResponseEntity.badRequest().body("invalid service");
            return account(node.getId(), Long.parseLong(rule.group(1)), Integer.parseInt(rule.group(2)),
                    Integer.parseInt(rule.group(3)), rule.group(4), flow);
        } catch (NumberFormatException | ArithmeticException e) {
            return ResponseEntity.badRequest().body("invalid number");
        }
    }

    @javax.annotation.Resource private com.admin.service.BillingCycle cycles;

    @Resource private com.admin.telegram.TelegramReminderPlans reminders;

    private ResponseEntity<String> account(long nodeId, long id, int userId, int grantId, String protocol, FlowDto flow) {
        User owner = userService.getOne(new QueryWrapper<User>().eq("id", userId).last("FOR UPDATE"));
        Forward rule = forwardService.getOne(new QueryWrapper<Forward>().eq("id", id).last("FOR UPDATE"));
        if (rule == null || owner == null || !Objects.equals(rule.getUserId(), userId)) return forbidden();
        Tunnel tunnel = tunnelService.getOne(new QueryWrapper<Tunnel>().eq("id", rule.getTunnelId()).last("LOCK IN SHARE MODE"));
        boolean entry = tunnel != null && Objects.equals(tunnel.getInNodeId(), nodeId) && !"tls".equals(protocol);
        boolean exit = tunnel != null && Objects.equals(tunnel.getType(), 2) && Objects.equals(tunnel.getOutNodeId(), nodeId)
                && (protocol == null || "tls".equals(protocol));
        if (!entry && !exit) return forbidden();
        List<UserTunnel> grants = userTunnelService.list(new QueryWrapper<UserTunnel>().eq("user_id", userId)
                .eq("tunnel_id", rule.getTunnelId()).last("FOR UPDATE"));
        UserTunnel grant = grants.size() == 1 ? grants.get(0) : null;
        if (grantId == 0 ? !grants.isEmpty() || !Objects.equals(owner.getRoleId(), 0)
                : grant == null || !Objects.equals(grant.getId(), grantId)) return forbidden();
        var today = java.time.LocalDate.now();
        if (cycles.settleLocked(userId, false, userId, today, null)) { owner.setInFlow(0L); owner.setOutFlow(0L); }
        if (grant != null && cycles.settleLocked(userId, true, grantId, today, null)) { grant.setInFlow(0L); grant.setOutFlow(0L); }
        long d = charge(flow.getD(), tunnel), u = charge(flow.getU(), tunnel);
        boolean userLimited = limited(owner.getInFlow(), owner.getOutFlow(), d, u, owner.getFlow(), owner.getExpTime(), owner.getStatus());
        boolean grantLimited = grant != null && limited(grant.getInFlow(), grant.getOutFlow(), d, u, grant.getFlow(), grant.getExpTime(), grant.getStatus());
        if (d != 0 || u != 0) {
            requireUpdate(userService.update(increment(userId, d, u)));
            requireUpdate(forwardService.update(increment(id, d, u)));
            if (grant != null) requireUpdate(userTunnelService.update(increment(grantId, d, u)));
        }
        if ((d != 0 || u != 0) && owner.getRoleId()!=0 && Boolean.TRUE.equals(owner.getTelegramNotifyEnabled())
                && owner.getTelegramChatId()!=null) {
            var delta=java.math.BigInteger.valueOf(d).add(java.math.BigInteger.valueOf(u));
            var before=com.admin.telegram.TelegramReminderPlans.balance(owner.getFlow(),owner.getInFlow(),owner.getOutFlow());
            reminders.flow(userId,false,userId,before,before.subtract(delta).max(java.math.BigInteger.ZERO),false);
            if(grant!=null) {
                var balance=com.admin.telegram.TelegramReminderPlans.balance(grant.getFlow(),grant.getInFlow(),grant.getOutFlow());
                reminders.flow(userId,true,grantId,balance,balance.subtract(delta).max(java.math.BigInteger.ZERO),false);
            }
        }
        if (grant != null && (userLimited || grantLimited)) quotaPause.mark(userId, userLimited ? null : rule.getTunnelId());
        return ResponseEntity.ok("ok");
    }

    private static long counter(Object value) {
        if (!(value instanceof Number)) throw new IllegalArgumentException();
        long n = new BigDecimal(value.toString()).longValueExact();
        if (n < 0) throw new IllegalArgumentException();
        return n;
    }

    private static long charge(long value, Tunnel tunnel) {
        BigDecimal ratio = tunnel.getTrafficRatio() == null ? BigDecimal.ONE : tunnel.getTrafficRatio();
        if (ratio.signum() < 0) throw new ArithmeticException();
        return Math.multiplyExact(BigDecimal.valueOf(value).multiply(ratio).setScale(0, RoundingMode.DOWN)
                .longValueExact(), tunnel.getFlow());
    }

    private static boolean limited(long in, long out, long d, long u, long quota, Long expiry, Integer status) {
        BigDecimal usage = BigDecimal.valueOf(in).add(BigDecimal.valueOf(out)).add(BigDecimal.valueOf(d)).add(BigDecimal.valueOf(u));
        return !Objects.equals(status, 1) || expiry != null && expiry <= System.currentTimeMillis()
                || usage.compareTo(BigDecimal.valueOf(quota).multiply(BigDecimal.valueOf(GB))) >= 0;
    }

    private static <T> UpdateWrapper<T> increment(long id, long d, long u) {
        return new UpdateWrapper<T>().eq("id", id).setSql("in_flow = in_flow + " + d + ", out_flow = out_flow + " + u);
    }

    private static void requireUpdate(boolean updated) {
        if (!updated) throw new IllegalStateException("计费记录未更新");
    }

    private static ResponseEntity<String> forbidden() { return ResponseEntity.status(403).body("forbidden"); }
}
