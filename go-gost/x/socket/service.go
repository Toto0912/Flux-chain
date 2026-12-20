package socket

import (
	"fmt"
	"github.com/go-gost/x/config"
	"github.com/go-gost/x/config/servicestate"
	"net"
	"net/netip"
	"regexp"
	"strconv"
	"strings"
)

func createServices(req createServicesRequest) error {
	return deployServices("create", req.Data)
}
func updateServices(req updateServicesRequest) error {
	return deployServices("update", req.Data)
}
func deleteServices(req deleteServicesRequest) error {
	return servicestate.Change("delete", nil, req.Services, true)
}
func pauseServices(req pauseServicesRequest) error {
	return servicestate.Change("pause", nil, req.Services, true)
}
func resumeServices(req resumeServicesRequest) error {
	if req.Limiter == nil {
		return servicestate.Change("resume", nil, req.Services, true)
	}
	configs := make([]config.ServiceConfig, 0, len(req.Services))
	for _, name := range req.Services {
		configs = append(configs, config.ServiceConfig{Name: name, Limiter: *req.Limiter})
	}
	return servicestate.Change("resume", configs, nil, true)
}

type resumeServicesRequest struct {
	Services []string `json:"services"`
	Limiter  *string  `json:"limiter,omitempty"`
}

type pauseServicesRequest struct {
	Services []string `json:"services"`
}

type deleteServicesRequest struct {
	UDPHandoff bool     `json:"udpHandoff,omitempty"`
	Services   []string `json:"services"`
}

type updateServicesRequest struct {
	Data []config.ServiceConfig `json:"data"`
}

type createServicesRequest struct {
	Data []config.ServiceConfig `json:"data"`
}

var dnsLabel = regexp.MustCompile(`^[a-zA-Z0-9]([a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?$`)
var numericHost = regexp.MustCompile(`^[0-9.]+$`)
var decimalPort = regexp.MustCompile(`^[0-9]{1,5}$`)

func normalizeDestination(value string) (string, error) {
	value = strings.TrimSpace(value)
	host, port, err := net.SplitHostPort(value)
	if err != nil || !decimalPort.MatchString(port) {
		return "", fmt.Errorf("invalid destination")
	}
	number, _ := strconv.Atoi(port)
	if number < 1 || number > 65535 {
		return "", fmt.Errorf("invalid destination port")
	}
	if strings.HasPrefix(value, "[") || numericHost.MatchString(host) {
		ip, err := netip.ParseAddr(host)
		if err != nil || ip.Zone() != "" || ip.Is6() != strings.HasPrefix(value, "[") {
			return "", fmt.Errorf("invalid IP address")
		}
	} else {
		labels := strings.TrimSuffix(host, ".")
		if len(labels) > 253 {
			return "", fmt.Errorf("invalid domain name")
		}
		for _, label := range strings.Split(labels, ".") {
			if !dnsLabel.MatchString(label) {
				return "", fmt.Errorf("invalid domain name")
			}
		}
	}
	return net.JoinHostPort(host, strconv.Itoa(number)), nil
}
func deployServices(op string, services []config.ServiceConfig) error {
	for i := range services {
		svc := &services[i]
		svc.Name = strings.TrimSpace(svc.Name)
		if !servicestate.IsManaged(svc.Name) || svc.Forwarder == nil {
			continue
		}
		for _, node := range svc.Forwarder.Nodes {
			if node == nil {
				return fmt.Errorf("missing destination")
			}
			addr, err := normalizeDestination(node.Addr)
			if err != nil {
				return err
			}
			node.Addr = addr
		}
	}
	return servicestate.Change(op, services, nil, true)
}
