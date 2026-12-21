package com.admin.common.utils;

import com.admin.common.dto.ForwardChainDto;
import com.admin.common.exception.ForwardValidationException;
import com.admin.entity.ForwardChain;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.List;

/** Parses, validates, and normalizes target lists for forwarding chains. */
public final class ForwardChainTargets {
    private ForwardChainTargets() {}

    public static List<String> normalizeTargets(String remoteAddr, String legacyHost, Integer legacyPort) {
        String raw = remoteAddr;
        if (raw == null || raw.isBlank()) {
            if (legacyHost != null && !legacyHost.isBlank() && legacyPort != null) {
                raw = formatAddress(legacyHost.trim(), legacyPort);
            } else {
                throw new ForwardValidationException("请至少填写一个目标地址");
            }
        }

        List<String> normalized = new ArrayList<>();
        boolean multiline = raw.indexOf('\n') >= 0 || raw.indexOf('\r') >= 0;
        if (multiline) {
            for (String line : raw.split("\\r?\\n", -1)) {
                String trimmedLine = line.trim();
                if (trimmedLine.isEmpty()) continue;
                if (trimmedLine.contains(",")) {
                    for (String part : trimmedLine.split(",", -1)) {
                        normalized.add(ForwardDestination.normalize(part.trim()));
                    }
                } else {
                    normalized.add(ForwardDestination.normalize(trimmedLine));
                }
            }
        } else {
            for (String part : raw.split(",", -1)) {
                normalized.add(ForwardDestination.normalize(part.trim()));
            }
        }

        if (normalized.isEmpty()) {
            throw new ForwardValidationException("请至少填写一个目标地址");
        }
        if (normalized.size() > ForwardChainDto.MAX_TARGETS) {
            throw new ForwardValidationException("每条转发链最多允许 " + ForwardChainDto.MAX_TARGETS + " 个目标地址");
        }
        if (normalized.stream().map(ForwardChainTargets::endpointKey).distinct().count() != normalized.size()) {
            throw new ForwardValidationException("目标地址列表中不能包含重复的目标地址");
        }
        return normalized;
    }

    public static String extractHost(String normalizedTarget) {
        int colon = normalizedTarget.lastIndexOf(':');
        String host = colon > 0 ? normalizedTarget.substring(0, colon) : normalizedTarget;
        if (host.startsWith("[") && host.endsWith("]") && host.length() > 2) {
            return host.substring(1, host.length() - 1);
        }
        return host;
    }

    public static int extractPort(String normalizedTarget) {
        int colon = normalizedTarget.lastIndexOf(':');
        return Integer.parseInt(normalizedTarget.substring(colon + 1));
    }

    public static String hostKey(String host) {
        // Only parse numeric IPv6 literals. DNS identity must not depend on a resolver.
        if (host.contains(":") && host.matches("[a-fA-F0-9:.]+")) {
            try {
                InetAddress address = InetAddress.getByName(host);
                if (address instanceof java.net.Inet4Address) return address.getHostAddress();
                return "ipv6:" + HexFormat.of().formatHex(address.getAddress());
            } catch (UnknownHostException ignored) {
                // Preserve unrecognized historical data for validation on the next edit.
            }
        }
        return (host.endsWith(".") ? host.substring(0, host.length() - 1) : host).toLowerCase(Locale.ROOT);
    }

    public static String endpointKey(String endpoint) {
        return hostKey(extractHost(endpoint)) + ":" + extractPort(endpoint);
    }

    public static List<String> distinctHosts(List<String> normalizedTargets) {
        var hosts = new LinkedHashMap<String, String>();
        for (String endpoint : normalizedTargets) {
            String host = extractHost(endpoint);
            hosts.putIfAbsent(hostKey(host), host);
        }
        return List.copyOf(hosts.values());
    }

    public static List<String> effectiveTargets(ForwardChain chain) {
        if (chain == null) return List.of();
        if (chain.getRemoteAddr() != null && !chain.getRemoteAddr().isBlank()) {
            var targets = new LinkedHashMap<String, String>();
            for (String part : chain.getRemoteAddr().split(",", -1)) {
                String trimmed = part.trim();
                if (!trimmed.isEmpty()) targets.putIfAbsent(endpointKey(trimmed), trimmed);
            }
            if (!targets.isEmpty()) return List.copyOf(targets.values());
        }
        if (chain.getTargetHost() != null && !chain.getTargetHost().isBlank() && chain.getTargetPort() != null) {
            return List.of(formatAddress(chain.getTargetHost().trim(), chain.getTargetPort()));
        }
        return List.of();
    }

    public static String formatAddress(String host, Integer port) {
        return host != null && host.contains(":") && !host.startsWith("[")
                ? "[" + host + "]:" + port
                : host + ":" + port;
    }
}
