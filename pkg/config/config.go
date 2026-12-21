package config

import (
	"os"

	libconfig "github.com/m247europe/go-core-libs/config"
)

type Config struct {
	libconfig.Base `json:",inline"`

	Edge        Edge        `json:"edge"`
	Agent       Agent       `json:"agent"`
	Api         Api         `json:"api"`
	Distributor Distributor `json:"distributor"`
}

type Api struct {
	EncryptionKey string   `json:"encryption_key"`
	Database      Database `json:"database"`
}

type Distributor struct {
	GrpcAddr        string   `json:"grpc_addr"`
	AdminAddr       string   `json:"admin_addr"`
	EncryptionKey   string   `json:"encryption_key"`
	DefaultCertFile string   `json:"default_cert_file"`
	DefaultKeyFile  string   `json:"default_key_file"`
	CaCertFile      string   `json:"ca_cert_file"`
	CaKeyFile       string   `json:"ca_key_file"`
	Database        Database `json:"database"`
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
	PeerAddr      string `json:"peer_addr"`
	PeerNetwork   string `json:"peer_network"`
	MeshAddr      string `json:"mesh_addr"`
	SocketPath    string `json:"socket_path"`
	StateDir      string `json:"state_dir"`
	EncryptionKey string `json:"encryption_key"`
	Cache         Cache  `json:"cache"`
}

type Agent struct {
	SocketPath      string `json:"socket_path"`
	AdminAddr       string `json:"admin_addr"`
	DistributorAddr string `json:"distributor_addr"`
	Token           string `json:"token"`
	NodeName        string `json:"node_name"`
	Bgp             Bgp    `json:"bgp"`
}

type Bgp struct {
	LocalAs   uint32        `json:"local_as"`
	RouterId  string        `json:"router_id"`
	Neighbors []BgpNeighbor `json:"neighbors"`
}

type BgpNeighbor struct {
	Address  string `json:"address"`
	PeerAs   uint32 `json:"peer_as"`
	Password string `json:"password"`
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
	if c.Edge.PeerAddr == "" {
		c.Edge.PeerAddr = ":8082"
	}
	if c.Edge.MeshAddr == "" {
		c.Edge.MeshAddr = ":8444"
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
	if c.Agent.AdminAddr == "" {
		c.Agent.AdminAddr = ":8083"
	}
	if c.Agent.NodeName == "" {
		c.Agent.NodeName, _ = os.Hostname()
	}

	if c.Distributor.GrpcAddr == "" {
		c.Distributor.GrpcAddr = ":9090"
	}
	if c.Distributor.AdminAddr == "" {
		c.Distributor.AdminAddr = ":9091"
	}
}

func (c *Config) GetBase() *libconfig.Base {
	return &c.Base
}

func Load() (Config, error) {
	return libconfig.Load[Config]()
}
