package topology

import (
	"fmt"
	"hash/fnv"
	"slices"
	"sort"

	"github.com/labstack/echo/v4/middleware"
	"github.com/serverledge-faas/serverledge/internal/function"
	"github.com/serverledge-faas/serverledge/internal/logging"
)

type HashRing struct {
	replicas int
	ring     []uint32                           // actual ring with hash of nodes
	targets  map[uint32]*middleware.ProxyTarget // mapping hash(es) <-> node. Each node will have #replicas entries in the ring
	// function to check if the node selected has enough memory and CPU to execute the function
	targetList []*middleware.ProxyTarget // list of target. Cached instead of iterating on targets every time.
	cpuChecker CPUChecker                // implemented this way to make the code testable by mocking this struct/function.
	memChecker MemoryChecker             // implemented this way to make the code testable by mocking this struct/function.
}

func NewHashRing(replicas int) *HashRing {

	return &HashRing{
		replicas:   replicas,
		ring:       make([]uint32, 0),
		targets:    make(map[uint32]*middleware.ProxyTarget),
		targetList: make([]*middleware.ProxyTarget, 0),
		memChecker: &DefaultMemoryChecker{},
		cpuChecker: &DefaultCPUChecker{},
	}
}

func (r *HashRing) Add(t *middleware.ProxyTarget) {
	// Put weighted virtual replicas in the ring. To do so we'll hash the node's name + an incrementing number
	totalReplicas := r.replicas * GetTargetWeight(t)
	for i := range totalReplicas {
		key := fmt.Sprintf("%s#%d", t.Name, i)
		h := hash(key)
		r.ring = append(r.ring, h)
		r.targets[h] = t
	}
	slices.Sort(r.ring) // sort the ring by hash
	r.targetList = append(r.targetList, t)
}

func (r *HashRing) Get(fun *function.Function) *middleware.ProxyTarget {
	if len(r.ring) == 0 {
		return nil
	}

	h := hash(fun.Name)
	// we'll return the node whose hash is the next in the ring, starting from the hash of the function's name
	idx := sort.Search(len(r.ring), func(i int) bool { return r.ring[i] >= h })
	if idx == len(r.ring) {
		idx = 0
	}
	candidate := r.targets[r.ring[idx]] // here we use the map to get the node corresponding to the hash

	if r.hasEnoughResources(candidate, fun) && fun.SupportsArch(candidate.Meta["arch"].(string)) {
		return candidate
	}

	// If the node found by consistent hashing doesn't have enough resources, we'll try to find another node to execute the function
	// by navigating the ring, so that the lookup order is consistent between different executions (if the nodes' pool doesn't change
	// of course).
	startingIdx := idx            // idx is still set to the candidate index in the ring
	idx = (idx + 1) % len(r.ring) // next node in the ring

	// since there are multiple replicas of every physical node, I'll keep track of nodes already considered as candiadates
	// to skip them and make the lookup faster.
	// E.g.: if the first candidate was node "Node-A", found by its replica "Node-A#1", there is no point in trying to see
	// if "Node-A" has enough resources once I find it through its replica "Node-A#2", for example, that I may find while
	// traversing the ring.
	seen := make(map[string]struct{})
	seen[candidate.Name] = struct{}{} // I already tried it

	for idx != startingIdx { // as long as I have not completed a full circle
		candidate = r.targets[r.ring[idx]]     // new candidate: idx is the replica's index. candidate is the corresponding physical node
		_, alreadySeen := seen[candidate.Name] // I check if it's in the map (meaning I already tried it)

		if !alreadySeen && r.hasEnoughResources(candidate, fun) && fun.SupportsArch(candidate.Meta["arch"].(string)) {
			return candidate
		} else {
			seen[candidate.Name] = struct{}{} // it's a map, it doesn't really matter if alreadySeen was true or not, there are no duplicates
			idx = (idx + 1) % len(r.ring)
		}
	}

	return nil // no suitable node found
}

// Evaluate both checks so logs report CPU and memory even when one is insufficient.
func (r *HashRing) hasEnoughResources(candidate *middleware.ProxyTarget, fun *function.Function) bool {
	memoryOK := r.memChecker.HasEnoughMemory(candidate, fun)
	cpuOK := r.cpuChecker.HasEnoughCPU(candidate, fun)
	return memoryOK && cpuOK
}

func (r *HashRing) RemoveByName(name string) bool {
	removed := false
	newRing := make([]uint32, 0)

	// We'll delete all entries for this node from the targets' map, and generate a new ring without them.

	for _, h := range r.ring {
		if r.targets[h].Name == name {
			delete(r.targets, h)
			removed = true
		} else {
			newRing = append(newRing, h)
		}
	}

	if removed {
		r.ring = newRing
		slices.Sort(r.ring)
		r.removeFromTargetList(name)
	}

	return removed
}

func (r *HashRing) removeFromTargetList(targetName string) {
	newList := r.targetList[:0]
	for _, t := range r.targetList {
		if t.Name != targetName {
			newList = append(newList, t)
		}
	}
	r.targetList = newList
}

// Size returns the number of UNIQUE nodes in the ring, not the numbers of total nodes (which is = nUniqueNodes * Replicas)
func (r *HashRing) Size() int {

	return len(r.targetList)
}

func (r *HashRing) GetAllTargets() []*middleware.ProxyTarget {
	return r.targetList
}

// hash function uses the FNV-1a function. It has good distribution and is fast to compute. It's not cryptographically safe,
// but should be good enough for our purposes (consistent-hashing).
func hash(s string) uint32 {
	h := fnv.New32a()
	_, err := h.Write([]byte(s))
	if err != nil {
		logging.L().Error("error hashing key", "key", s, "err", err)
	}
	return h.Sum32()
}
