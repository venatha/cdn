package config

import (
	libconfig "github.com/m247europe/go-core-libs/config"
)

type Config struct {
	libconfig.Base `json:",inline"`

	HttpAddr      string   `json:"http_addr"`
	HttpsAddr     string   `json:"https_addr"`
	AdminAddr     string   `json:"admin_addr"`
	Pop           string   `json:"pop"`
	EtcdEndpoints []string `json:"etcd_endpoints"`
	Cache         Cache    `json:"cache"`
}

type Cache struct {
	Dir             string `json:"dir"`
	MemoryBytes     int64  `json:"memory_bytes"`
	DiskBytes       int64  `json:"disk_bytes"`
	MaxObjectBytes  int64  `json:"max_object_bytes"`
	DiskMinUses     int    `json:"disk_min_uses"`
	AdmissionWindow int    `json:"admission_window"`
}

func (c *Config) ApplyDefaults() {
	if c.HttpAddr == "" {
		c.HttpAddr = ":80"
	}
	if c.HttpsAddr == "" {
		c.HttpsAddr = ":443"
	}
	if c.AdminAddr == "" {
		c.AdminAddr = ":8081"
	}
	if len(c.EtcdEndpoints) == 0 {
		c.EtcdEndpoints = []string{"localhost:2379"}
	}
	if c.Cache.Dir == "" {
		c.Cache.Dir = "tmp/cache"
	}
	if c.Cache.MemoryBytes == 0 {
		c.Cache.MemoryBytes = 512 << 20
	}
	if c.Cache.DiskBytes == 0 {
		c.Cache.DiskBytes = 10 << 30
	}
	if c.Cache.MaxObjectBytes == 0 {
		c.Cache.MaxObjectBytes = 1 << 30
	}
	if c.Cache.DiskMinUses == 0 {
		c.Cache.DiskMinUses = 2
	}
	if c.Cache.AdmissionWindow == 0 {
		c.Cache.AdmissionWindow = 3600
	}
}

func (c *Config) GetBase() *libconfig.Base {
	return &c.Base
}

func Load() (Config, error) {
	return libconfig.Load[Config]()
}
