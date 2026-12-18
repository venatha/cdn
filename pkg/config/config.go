package config

import (
	libconfig "github.com/m247europe/go-core-libs/config"
)

type Config struct {
	libconfig.Base `json:",inline"`

	Edge  Edge  `json:"edge"`
	Agent Agent `json:"agent"`
	Api   Api   `json:"api"`
}

type Api struct {
	EncryptionKey string   `json:"encryption_key"`
	Database      Database `json:"database"`
}

type Database struct {
	Name     string `json:"name"`
	Host     string `json:"host"`
	Username string `json:"username"`
	Password string `json:"password"`
}

type Edge struct {
	HttpAddr      string `json:"http_addr"`
	HttpsAddr     string `json:"https_addr"`
	AdminAddr     string `json:"admin_addr"`
	Pop           string `json:"pop"`
	SocketPath    string `json:"socket_path"`
	StateDir      string `json:"state_dir"`
	EncryptionKey string `json:"encryption_key"`
	Cache         Cache  `json:"cache"`
}

type Agent struct {
	SocketPath    string   `json:"socket_path"`
	EtcdEndpoints []string `json:"etcd_endpoints"`
}

type Cache struct {
	Disks           []string `json:"disks"`
	AllowUnmounted  bool     `json:"allow_unmounted"`
	MemoryBytes     int64    `json:"memory_bytes"`
	MaxObjectBytes  int64    `json:"max_object_bytes"`
	DiskMinUses     int      `json:"disk_min_uses"`
	AdmissionWindow int      `json:"admission_window"`
}

func (c *Config) ApplyDefaults() {
	if c.Edge.HttpAddr == "" {
		c.Edge.HttpAddr = ":80"
	}
	if c.Edge.HttpsAddr == "" {
		c.Edge.HttpsAddr = ":443"
	}
	if c.Edge.AdminAddr == "" {
		c.Edge.AdminAddr = ":8081"
	}
	if c.Edge.SocketPath == "" {
		c.Edge.SocketPath = "/run/cdn/agent.sock"
	}
	if c.Edge.StateDir == "" {
		c.Edge.StateDir = "tmp/state"
	}
	if c.Edge.Cache.MemoryBytes == 0 {
		c.Edge.Cache.MemoryBytes = 512 << 20
	}
	if c.Edge.Cache.MaxObjectBytes == 0 {
		c.Edge.Cache.MaxObjectBytes = 1 << 30
	}
	if c.Edge.Cache.DiskMinUses == 0 {
		c.Edge.Cache.DiskMinUses = 2
	}
	if c.Edge.Cache.AdmissionWindow == 0 {
		c.Edge.Cache.AdmissionWindow = 3600
	}

	if c.Agent.SocketPath == "" {
		c.Agent.SocketPath = "/run/cdn/agent.sock"
	}
	if len(c.Agent.EtcdEndpoints) == 0 {
		c.Agent.EtcdEndpoints = []string{"localhost:2379"}
	}
}

func (c *Config) GetBase() *libconfig.Base {
	return &c.Base
}

func Load() (Config, error) {
	return libconfig.Load[Config]()
}
