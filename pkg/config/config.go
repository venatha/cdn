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
}

func (c *Config) GetBase() *libconfig.Base {
	return &c.Base
}

func Load() (Config, error) {
	return libconfig.Load[Config]()
}
