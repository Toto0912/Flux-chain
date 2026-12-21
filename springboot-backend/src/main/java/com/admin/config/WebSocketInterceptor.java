package com.admin.config;


import com.admin.common.utils.AccountAccess;
import com.admin.entity.User;
import com.admin.common.utils.JwtUtil;
import com.admin.entity.Node;
import com.admin.service.NodeService;
import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.server.ServerHttpRequest;
import org.springframework.http.server.ServerHttpResponse;
import org.springframework.http.server.ServletServerHttpRequest;
import org.springframework.web.socket.WebSocketHandler;
import org.springframework.web.socket.server.support.HttpSessionHandshakeInterceptor;

import javax.annotation.Resource;
import java.net.InetSocketAddress;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;


@Configuration
@Slf4j
public class WebSocketInterceptor extends HttpSessionHandshakeInterceptor {

    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.admin.service.nft.NftDomainRuntime domainRuntime;

    @Resource
    NodeService nodeService;

    @Resource
    AccountAccess accounts;

    @Override
    public void afterHandshake(ServerHttpRequest request, ServerHttpResponse response, WebSocketHandler wsHandler, Exception ex) {

    }

    @Override
    public boolean beforeHandshake(ServerHttpRequest request, ServerHttpResponse response, WebSocketHandler wsHandler, Map<String, Object> attributes) throws Exception {
        ServletServerHttpRequest serverHttpRequest = (ServletServerHttpRequest) request;
        String headerSecret = serverHttpRequest.getServletRequest().getHeader("X-Node-Secret");
        String querySecret = serverHttpRequest.getServletRequest().getParameter("secret");
        String secret = (headerSecret != null && !headerSecret.isBlank()) ? headerSecret : querySecret;
        String type = serverHttpRequest.getServletRequest().getParameter("type");
        String version = serverHttpRequest.getServletRequest().getParameter("version");
        String http = serverHttpRequest.getServletRequest().getParameter("http");
        String tls = serverHttpRequest.getServletRequest().getParameter("tls");
        String socks = serverHttpRequest.getServletRequest().getParameter("socks");
        if (Objects.equals(type, "1")) {
            if (secret == null || secret.isBlank()) {
                log.info("节点验证失败：缺少节点密钥");
                return false;
            }
            log.debug("节点握手，类型: {}, 版本: {}, IP: {}", type, version, getClientIp(request));
            Node node = nodeService.getOne(new QueryWrapper<Node>().eq("secret", secret));
            if (node == null) {
                log.info("节点验证失败：未找到匹配的secret");
                return false;
            }
            for (String flag : new String[]{http, tls, socks}) {
                if (flag != null && !"0".equals(flag) && !"1".equals(flag)) return false;
            }
            attributes.put("id", node.getId());
            attributes.put("nodeSecret", secret);
            String nftSessionId = UUID.randomUUID().toString();
            attributes.put("nftSessionId", nftSessionId);
            if (response != null && response.getHeaders() != null) {
                response.getHeaders().set("X-FluxChain-Node-Id", String.valueOf(node.getId()));
                response.getHeaders().set("X-FluxChain-Session-Id", nftSessionId);
                if (domainRuntime != null && "1".equals(serverHttpRequest.getServletRequest().getParameter("nftDomainV1")))
                    response.getHeaders().set("X-FluxChain-Nft-Dns-Refresh", String.valueOf(domainRuntime.seconds()));
            }
            if ("1".equals(serverHttpRequest.getServletRequest().getParameter("encryptedCommands"))) {
                attributes.put("encryptedCommands", true);
                response.getHeaders().set("X-FluxChain-Encrypted", "1");
            }
            if (version != null) attributes.put("nodeVersion", version);
            attributes.put("registeredLimiter", "1".equals(serverHttpRequest.getServletRequest().getParameter("registeredLimiter")));
            attributes.put("pausedIngress", "1".equals(serverHttpRequest.getServletRequest().getParameter("pausedIngress")));
            attributes.put("pauseReceipts","1".equals(serverHttpRequest.getServletRequest().getParameter("pauseReceipts")));
            attributes.put("udpStunProbe", "1".equals(serverHttpRequest.getServletRequest().getParameter("udpStunProbe")));
            attributes.put("udpEchoProbe", "1".equals(serverHttpRequest.getServletRequest().getParameter("udpEchoProbe")));
            attributes.put("forwardUdpStun", "1".equals(serverHttpRequest.getServletRequest().getParameter("forwardUdpStun")));
            attributes.put("forwardUdpEcho", "1".equals(serverHttpRequest.getServletRequest().getParameter("forwardUdpEcho")));
            attributes.put("udpEchoAuth", "1".equals(serverHttpRequest.getServletRequest().getParameter("udpEchoAuth")));
            attributes.put("forwardEgressStun", "1".equals(serverHttpRequest.getServletRequest().getParameter("forwardEgressStun")));
            attributes.put("forwardTargetHealth", "1".equals(serverHttpRequest.getServletRequest().getParameter("forwardTargetHealth")));
            for (String capability : java.util.List.of("chainSegmentProbeV1", "localAck", "targetProbe", "segment_tcp", "segment_tls", "segment_udp", "segment_quic", "nftPlanV1", "nftPlanV2", "nftDomainV1", "nftLeaseV2", "nftUsageV1", "nftProbeV1", "nftCapV1", "protocolStateV1")) {
                attributes.put(capability, "1".equals(serverHttpRequest.getServletRequest().getParameter(capability)));
            }
            attributes.put("quicUdpProbe", "1".equals(serverHttpRequest.getServletRequest().getParameter("quicUdpProbe")));
            attributes.put("chainMultiTarget", "1".equals(serverHttpRequest.getServletRequest().getParameter("chainMultiTarget")));
            if (http != null) attributes.put("http", http);
            if (tls != null) attributes.put("tls", tls);
            if (socks != null) attributes.put("socks", socks);
            log.info("节点 {} 通过验证，版本: {}", node.getId(), version);
            // 不在这里更新状态，等到连接建立后再统一更新
        } else if ("0".equals(type)) {
            User user = accounts.authenticate(querySecret);
            if (user == null || !Objects.equals(user.getRoleId(), 0)) return false;
            attributes.put("id", user.getId());
            attributes.put("monitorToken", querySecret);
        } else {
            return false;
        }
        attributes.put("type", type);
        return true;
    }

    public String getClientIp(ServerHttpRequest request) {
        InetSocketAddress remoteAddress = request.getRemoteAddress();
        if (remoteAddress != null) {
            return remoteAddress.getAddress().getHostAddress();
        }
        return null;
    }


}
