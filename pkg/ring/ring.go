package ring

import (
	"cdn/pkg/snapshot/snapshotv1"
	"hash/fnv"
	"sync"
	"time"

	log "github.com/sirupsen/logrus"
)

const downFor = 10 * time.Second

type Member struct {
	Name string
	Addr string
	hash uint64
}

type Ring struct {
	mu      sync.Mutex
	self    string
	members []Member
	down    map[string]time.Time
}

func New() *Ring {
	return &Ring{down: map[string]time.Time{}}
}

func (r *Ring) Update(m *snapshotv1.Members) {
	members := make([]Member, 0, len(m.Members))
	for _, mem := range m.Members {
		members = append(members, Member{Name: mem.Name, Addr: mem.Addr, hash: hash(mem.Name)})
	}

	r.mu.Lock()
	r.self, r.members = m.Self, members
	r.mu.Unlock()

	metricMembers.Set(float64(len(members)))
	log.WithFields(log.Fields{"self": m.Self, "members": len(members)}).Info("Ring updated")
}

// Owner returns the highest scoring member that isn't marked down. ok is false when that is this node.
func (r *Ring) Owner(key string) (Member, bool) {
	kh := hash(key)
	now := time.Now()

	r.mu.Lock()
	defer r.mu.Unlock()

	var best Member
	var bestScore uint64
	found := false
	for _, m := range r.members {
		if m.Name != r.self && now.Before(r.down[m.Name]) {
			continue
		}
		if score := mix(kh ^ m.hash); !found || score > bestScore {
			best, bestScore, found = m, score, true
		}
	}
	if !found || best.Name == r.self {
		return Member{}, false
	}
	return best, true
}

func (r *Ring) MarkDown(name string) {
	r.mu.Lock()
	r.down[name] = time.Now().Add(downFor)
	r.mu.Unlock()
}

func hash(s string) uint64 {
	h := fnv.New64a()
	h.Write([]byte(s))
	return h.Sum64()
}

// mix is the splitmix64 finaliser, so that similar inputs still give unrelated scores.
func mix(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}
