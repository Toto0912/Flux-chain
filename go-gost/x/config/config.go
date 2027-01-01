package config

import (
	gost "github.com/Toto0912/Flux-chain/shared/protocol/gost"

	"encoding/json"
	"io"
	"reflect"
	"sync"

	"github.com/spf13/viper"
	"gopkg.in/yaml.v3"
)

var (
	v = viper.GetViper()
)

func init() {
	v.SetConfigName("gost")
	v.AddConfigPath("/etc/gost/")
	v.AddConfigPath("$HOME/.gost/")
	v.AddConfigPath(".")
}

var (
	global    = &Config{}
	globalMux sync.RWMutex
)

// ServiceSnapshot avoids copying all route combinations for each physical probe.
func ServiceSnapshot(name string) *ServiceConfig {
	globalMux.RLock()
	defer globalMux.RUnlock()
	if global != nil {
		for _, s := range global.Services {
			if s != nil && s.Name == name {
				return cloneValue(reflect.ValueOf(s)).Interface().(*ServiceConfig)
			}
		}
	}
	return nil
}

func Global() *Config {
	globalMux.RLock()
	defer globalMux.RUnlock()

	return Clone(global)
}

// Config is an acyclic configuration tree. Preserve concrete metadata types used
// by the parsers, including integer widths, durations, slices and nested maps.
func cloneValue(v reflect.Value) reflect.Value {
	switch v.Kind() {
	case reflect.Pointer, reflect.Interface:
		if v.IsNil() {
			return reflect.Zero(v.Type())
		}
		copy := reflect.New(v.Type()).Elem()
		if v.Kind() == reflect.Pointer {
			copy.Set(reflect.New(v.Type().Elem()))
			copy.Elem().Set(cloneValue(v.Elem()))
		} else {
			copy.Set(cloneValue(v.Elem()))
		}
		return copy
	case reflect.Map:
		if v.IsNil() {
			return reflect.Zero(v.Type())
		}
		copy := reflect.MakeMapWithSize(v.Type(), v.Len())
		it := v.MapRange()
		for it.Next() {
			copy.SetMapIndex(it.Key(), cloneValue(it.Value()))
		}
		return copy
	case reflect.Slice, reflect.Array:
		var copy reflect.Value
		if v.Kind() == reflect.Slice {
			if v.IsNil() {
				return reflect.Zero(v.Type())
			}
			copy = reflect.MakeSlice(v.Type(), v.Len(), v.Len())
		} else {
			copy = reflect.New(v.Type()).Elem()
		}
		for i := 0; i < v.Len(); i++ {
			copy.Index(i).Set(cloneValue(v.Index(i)))
		}
		return copy
	case reflect.Struct:
		copy := reflect.New(v.Type()).Elem()
		copy.Set(v)
		for i := 0; i < v.NumField(); i++ {
			if v.Type().Field(i).IsExported() {
				copy.Field(i).Set(cloneValue(v.Field(i)))
			}
		}
		return copy
	default:
		return v
	}
}

// CloneService detaches the parser's mutable service configuration from published snapshots.
func CloneService(c *ServiceConfig) *ServiceConfig {
	if c == nil {
		return nil
	}
	return cloneValue(reflect.ValueOf(c)).Interface().(*ServiceConfig)
}

// Clone detaches a configuration before passing it to parsers that set defaults.
func Clone(c *Config) *Config {
	return cloneValue(reflect.ValueOf(c)).Interface().(*Config)
}

func Set(c *Config) {
	globalMux.Lock()
	defer globalMux.Unlock()

	global = Clone(c)
}

func OnUpdate(f func(c *Config) error) error {
	globalMux.Lock()
	defer globalMux.Unlock()

	return f(global)
}

type LogConfig = gost.LogConfig
type LogRotationConfig = gost.LogRotationConfig
type LoggerConfig = gost.LoggerConfig
type ProfilingConfig = gost.ProfilingConfig
type APIConfig = gost.APIConfig
type MetricsConfig = gost.MetricsConfig
type TLSConfig = gost.TLSConfig
type TLSOptions = gost.TLSOptions
type PluginConfig = gost.PluginConfig
type AutherConfig = gost.AutherConfig
type AuthConfig = gost.AuthConfig
type SelectorConfig = gost.SelectorConfig
type AdmissionConfig = gost.AdmissionConfig
type BypassConfig = gost.BypassConfig
type FileLoader = gost.FileLoader
type RedisLoader = gost.RedisLoader
type HTTPLoader = gost.HTTPLoader
type NameserverConfig = gost.NameserverConfig
type ResolverConfig = gost.ResolverConfig
type HostMappingConfig = gost.HostMappingConfig
type HostsConfig = gost.HostsConfig
type IngressRuleConfig = gost.IngressRuleConfig
type IngressConfig = gost.IngressConfig
type SDConfig = gost.SDConfig
type RouterRouteConfig = gost.RouterRouteConfig
type RouterConfig = gost.RouterConfig
type RecorderConfig = gost.RecorderConfig
type FileRecorder = gost.FileRecorder
type TCPRecorder = gost.TCPRecorder
type HTTPRecorder = gost.HTTPRecorder
type RedisRecorder = gost.RedisRecorder
type RecorderObject = gost.RecorderObject
type LimiterConfig = gost.LimiterConfig
type ObserverConfig = gost.ObserverConfig
type ListenerConfig = gost.ListenerConfig
type HandlerConfig = gost.HandlerConfig
type ForwarderConfig = gost.ForwarderConfig
type ForwardNodeConfig = gost.ForwardNodeConfig
type HTTPURLRewriteConfig = gost.HTTPURLRewriteConfig
type HTTPBodyRewriteConfig = gost.HTTPBodyRewriteConfig
type NodeFilterConfig = gost.NodeFilterConfig
type NodeMatcherConfig = gost.NodeMatcherConfig
type HTTPNodeConfig = gost.HTTPNodeConfig
type TLSNodeConfig = gost.TLSNodeConfig
type DialerConfig = gost.DialerConfig
type ConnectorConfig = gost.ConnectorConfig
type SockOptsConfig = gost.SockOptsConfig
type ServiceConfig = gost.ServiceConfig
type ServiceStatus = gost.ServiceStatus
type ServiceEvent = gost.ServiceEvent
type ServiceStats = gost.ServiceStats
type ChainConfig = gost.ChainConfig
type ChainGroupConfig = gost.ChainGroupConfig
type HopConfig = gost.HopConfig
type NodeConfig = gost.NodeConfig
type Config gost.Config

func (c *Config) Load() error {
	if err := v.ReadInConfig(); err != nil {
		return err
	}

	return v.Unmarshal(c)
}

func (c *Config) Read(r io.Reader) error {
	if err := v.ReadConfig(r); err != nil {
		return err
	}

	return v.Unmarshal(c)
}

func (c *Config) ReadFile(file string) error {
	v.SetConfigFile(file)
	if err := v.ReadInConfig(); err != nil {
		return err
	}
	return v.Unmarshal(c)
}

func (c *Config) Write(w io.Writer, format string) error {
	switch format {
	case "json":
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		return enc.Encode(c)
	case "yaml":
		fallthrough
	default:
		enc := yaml.NewEncoder(w)
		defer enc.Close()
		enc.SetIndent(2)

		return enc.Encode(c)
	}
}

type ForwardTargetHealthConfig = gost.ForwardTargetHealthConfig
