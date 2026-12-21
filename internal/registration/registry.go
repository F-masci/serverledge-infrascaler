package registration

import (
	"fmt"
	"net"
	"path"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/hexablock/vivaldi"
	"github.com/serverledge-faas/serverledge/internal/config"
	"github.com/serverledge-faas/serverledge/internal/logging"
	"github.com/serverledge-faas/serverledge/internal/node"
	"github.com/serverledge-faas/serverledge/utils"
	clientv3 "go.etcd.io/etcd/client/v3"
	"golang.org/x/exp/maps"
	"golang.org/x/net/context"
)

const etcdLeaseTTL = 120

var mutex sync.RWMutex

var nearestNeighbors []NodeRegistration
var neighborInfo map[string]*StatusInformation
var neighbors map[string]NodeRegistration

var remoteOffloadingTarget NodeRegistration
var remoteOffloadingTargetLatencyMs float64

var VivaldiClient *vivaldi.Client
var SelfRegistration *NodeRegistration

var etcdClient *clientv3.Client = nil
var etcdLease clientv3.LeaseID
var leaseMu sync.Mutex
var stopKeepAlive chan struct{}

func (r *NodeRegistration) routingTag() string {
	if r.NodeID.MachineTag != "" {
		return r.NodeID.MachineTag
	}
	return r.NodeID.Arch
}

func (r *NodeRegistration) APIUrl() (url string) {
	return fmt.Sprintf("http://%s:%d", r.IPAddress, r.APIPort)
}

// registerToEtcd registers the local process in etcd according to target, attaches
// a lease, and starts a background keep-alive goroutine.
func registerToEtcd(target registrationTarget) error {
	logging.L().Debug("starting etcd registration", "node", node.LocalNode.String())

	defaultAddressStr := "127.0.0.1"
	address, err := utils.GetOutboundIp()
	if err == nil {
		defaultAddressStr = address.String()
	}

	etcdClient, err = utils.GetEtcdClient()
	if err != nil {
		return fmt.Errorf("%w: %v", UnavailableClientErr, err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := etcdClient.Grant(ctx, etcdLeaseTTL)
	if err != nil {
		return fmt.Errorf("could not grant etcd lease: %w", err)
	}
	leaseMu.Lock()
	if stopKeepAlive != nil {
		close(stopKeepAlive)
	}
	etcdLease = resp.ID
	stopCh := make(chan struct{})
	stopKeepAlive = stopCh
	leaseMu.Unlock()

	registeredLocalIP := config.GetString(config.API_IP, defaultAddressStr)
	arch := node.LocalNode.Arch
	if arch == "" {
		arch = runtime.GOARCH
	}

	machineTag := node.LocalNode.MachineTag
	if machineTag == "" {
		machineTag = config.GetString(config.MACHINE_TAG, arch)
	}
	if machineTag == "" {
		machineTag = arch
	}

	node.LocalNode.Arch = arch
	node.LocalNode.MachineTag = machineTag

	reg := &NodeRegistration{
		NodeID:    node.LocalNode,
		IPAddress: registeredLocalIP,
	}
	target.configure(reg)
	SelfRegistration = reg

	payload := fmt.Sprintf("%s;%d;%d;%s;%s", reg.IPAddress, reg.APIPort, reg.UDPPort, arch, machineTag)
	if reg.HoldTimeoutS > 0 {
		payload = fmt.Sprintf("%s;%g", payload, reg.HoldTimeoutS)
	}
	if reg.Weight > 1 {
		payload = fmt.Sprintf("%s;w=%d", payload, reg.Weight)
	}
	if reg.Flavor != "" {
		payload = fmt.Sprintf("%s;f=%s", payload, reg.Flavor)
	}

	// Save component registration under the target's etcd namespace with the active lease.
	etcdKey := target.etcdKey(reg)
	logging.L().Debug("registering key in etcd", "key", etcdKey)
	_, err = etcdClient.Put(ctx, etcdKey, payload, clientv3.WithLease(etcdLease))
	if err != nil {
		return fmt.Errorf("%w: %v", IdRegistrationErr, err)
	}

	go func(stop <-chan struct{}, leaseID clientv3.LeaseID) {
		ticker := time.NewTicker(etcdLeaseTTL * 0.75 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				keepAliveLease(leaseID)
			}
		}
	}(stopCh, resp.ID)

	return nil
}

// RegisterNode registers this process as a worker node in the local Area.
func RegisterNode() error {
	return registerToEtcd(workerRegistrationTarget{})
}

// RegisterLoadBalancer registers this process as a Load Balancer under __lb.
func RegisterLoadBalancer() error {
	return registerToEtcd(loadBalancerRegistrationTarget{})
}

// RegisterInfraController registers this process as a per-ring Infra Controller
// under registry/<area>/__ic/<ring_id>/<key> advertising its gRPC listen port
// and optional per-ring scale-to-zero hold timeout (seconds).
func RegisterInfraController(grpcPort int, holdTimeoutS float64) error {
	return registerToEtcd(infraControllerRegistrationTarget{
		grpcPort:     grpcPort,
		holdTimeoutS: holdTimeoutS,
	})
}

func keepAliveLease(leaseID clientv3.LeaseID) {
	leaseMu.Lock()
	client := etcdClient
	active := etcdLease == leaseID && leaseID != 0
	leaseMu.Unlock()
	if !active || client == nil {
		return
	}
	_, err := client.KeepAliveOnce(context.Background(), leaseID)
	if err != nil {
		logging.L().Warn("error keeping alive etcd lease", "err", err)
	}
}

// ParseNodeRegistrationPayload parses a raw etcd registration payload into a NodeRegistration.
func ParseNodeRegistrationPayload(area string, key string, payload []byte) (NodeRegistration, error) {
	return parseEtcdRegisteredNode(area, key, payload)
}

// I think that have to modify this
func parseEtcdRegisteredNode(area string, key string, payload []byte) (NodeRegistration, error) {
	payloadStr := string(payload)
	split := strings.Split(payloadStr, ";")
	if len(split) < 4 {
		return NodeRegistration{}, fmt.Errorf("invalid payload: %s", payloadStr)
	}

	ipAddress := split[0]

	apiPort, err := strconv.Atoi(split[1])
	if err != nil {
		return NodeRegistration{}, err
	}

	udpPort, err := strconv.Atoi(split[2])
	if err != nil {
		return NodeRegistration{}, err
	}

	arch := split[3]
	// Compatibility in cases where nodes have not set the `machine_tag` field;
	// in this case, I reuse the value of the `arch` field
	machineTag := arch
	if len(split) > 4 && split[4] != "" {
		machineTag = split[4]
	}
	var holdTimeoutS float64
	weight := 1
	var flavor string
	for i := 5; i < len(split); i++ {
		tok := strings.TrimSpace(split[i])
		if tok == "" {
			continue
		}
		if strings.HasPrefix(tok, "w=") {
			if parsedW, parseErr := strconv.Atoi(strings.TrimPrefix(tok, "w=")); parseErr == nil && parsedW > 0 {
				weight = parsedW
			}
			continue
		}
		if strings.HasPrefix(tok, "f=") {
			flavor = strings.TrimSpace(strings.TrimPrefix(tok, "f="))
			continue
		}
		if i == 5 {
			if parsed, parseErr := strconv.ParseFloat(tok, 64); parseErr == nil && parsed > 0 {
				holdTimeoutS = parsed
			}
		}
	}

	return NodeRegistration{
		NodeID: node.NodeID{
			Area:       area,
			Key:        key,
			Arch:       arch,
			MachineTag: machineTag,
		},
		IPAddress:    ipAddress,
		APIPort:      apiPort,
		UDPPort:      udpPort,
		Weight:       weight,
		Flavor:       flavor,
		HoldTimeoutS: holdTimeoutS,
	}, nil
}

// GetNodesInArea is used to obtain the list of other server's addresses under a specific local Area
func GetNodesInArea(area string, includeSelf bool, limit int64) (map[string]NodeRegistration, error) {
	baseDir := areaEtcdKey(area)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	if limit < 0 {
		limit = 0 // no limit
	}
	resp, err := etcdClient.Get(ctx, baseDir, clientv3.WithPrefix(), clientv3.WithLimit(limit))
	if err != nil {
		utils.TriggerEtcdReconnection()
		return nil, fmt.Errorf("Could not read from etcd: %v", err)
	}

	servers := make(map[string]NodeRegistration)
	for _, s := range resp.Kvs {
		if isSystemComponentKey(baseDir, string(s.Key)) {
			// skip LB and Infra Controllers
			continue
		}
		key := path.Base(string(s.Key))
		if !includeSelf && area == SelfRegistration.Area && key == SelfRegistration.Key {
			continue
		}

		reg, err := parseEtcdRegisteredNode(area, key, s.Value)
		if err == nil {
			servers[key] = reg
			//fmt.Printf("Server found: %v (%v-udp:%d)\n", servers[key], reg.IPAddress, reg.UDPPort)
		}
	}

	return servers, nil
}

func GetOneNodeInArea(area string, includeSelf bool) (NodeRegistration, error) {
	nodes, err := GetNodesInArea(area, includeSelf, 1)
	if err == nil {
		for _, n := range nodes {
			return n, nil
		}
		return NodeRegistration{}, fmt.Errorf("no nodes found")
	}

	return NodeRegistration{}, err
}

func GetLBInArea(area string) (map[string]NodeRegistration, error) {
	prefix := areaEtcdKey(area)
	baseDir := path.Join(prefix, registryLoadBalancerDirectory)

	ctx, _ := context.WithTimeout(context.Background(), 3*time.Second)

	resp, err := etcdClient.Get(ctx, baseDir, clientv3.WithPrefix())
	if err != nil {
		utils.TriggerEtcdReconnection()
		return nil, fmt.Errorf("Could not read from etcd: %v", err)
	}

	servers := make(map[string]NodeRegistration)

	for _, s := range resp.Kvs {
		key := path.Base(string(s.Key))
		reg, err := parseEtcdRegisteredNode(area, key, s.Value)
		if err == nil {
			reg.IsLoadBalancer = true
			servers[key] = reg
			logging.L().Debug("load balancer discovered in etcd", "node", servers[key].NodeID.String())
		}
	}

	return servers, nil
}

// GetInfraControllersInArea returns all per-ring Infra Controllers registered in area.
func GetInfraControllersInArea(area string) (map[string]NodeRegistration, error) {
	prefix := areaEtcdKey(area)
	baseDir := path.Join(prefix, registryInfraControllerDirectory)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	resp, err := etcdClient.Get(ctx, baseDir, clientv3.WithPrefix())
	if err != nil {
		utils.TriggerEtcdReconnection()
		return nil, fmt.Errorf("could not read infra controllers from etcd: %v", err)
	}

	controllers := make(map[string]NodeRegistration)
	for _, s := range resp.Kvs {
		key := path.Base(string(s.Key))
		reg, err := parseEtcdRegisteredNode(area, key, s.Value)
		if err == nil {
			reg.IsInfraController = true
			controllers[reg.routingTag()] = reg
		}
	}
	return controllers, nil
}

// IsRegistered reports whether this process currently holds an active etcd registration lease.
func IsRegistered() bool {
	leaseMu.Lock()
	defer leaseMu.Unlock()
	return etcdLease != 0
}

// Deregister revokes this process's etcd lease idempotently and stops lease keep-alives.
func Deregister() error {
	leaseMu.Lock()
	client := etcdClient
	leaseID := etcdLease
	if stopKeepAlive != nil {
		close(stopKeepAlive)
		stopKeepAlive = nil
	}
	etcdLease = 0
	leaseMu.Unlock()

	if client == nil || leaseID == 0 {
		return nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, err := client.Revoke(ctx, leaseID)
	if err != nil {
		logging.L().Warn("error revoking etcd lease", "err", err)
		return err
	}

	return nil
}

// WatchAreaNodes watches etcd membership changes (PUT/DELETE) for worker nodes
// in the given area, ignoring load balancer and infra-controller keys under __lb / __ic.
// The returned channel receives a signal whenever membership changes and is
// closed when ctx is canceled.
func WatchAreaNodes(ctx context.Context, area string) (<-chan struct{}, error) {
	baseDir := areaEtcdKey(area)
	return watchEtcdPrefix(ctx, baseDir, isWorkerNodeKey)
}

// WatchInfraControllers watches etcd registration changes (PUT/DELETE) for per-ring
// Infra Controllers in the given area under __ic.
func WatchInfraControllers(ctx context.Context, area string) (<-chan struct{}, error) {
	baseDir := areaEtcdKey(area)
	return watchEtcdPrefix(ctx, baseDir, isInfraControllerKey)
}

// WatchLoadBalancers watches etcd registration changes (PUT/DELETE) for load balancers
// in the given area under __lb.
func WatchLoadBalancers(ctx context.Context, area string) (<-chan struct{}, error) {
	baseDir := areaEtcdKey(area)
	return watchEtcdPrefix(ctx, baseDir, isLoadBalancerKey)
}

// watchEtcdPrefix watches etcd changes (PUT/DELETE) for keys under baseDir,
// triggering a notification when isRelevant returns true for at least one changed key.
func watchEtcdPrefix(ctx context.Context, baseDir string, isRelevant func(baseDir string, key string) bool) (<-chan struct{}, error) {
	client, err := utils.GetEtcdClient()
	if err != nil {
		return nil, err
	}

	// Buffer size 1 coalesces bursts of rapid etcd events into a single pending
	// notification without blocking the watch goroutine.
	events := make(chan struct{}, 1)

	go func() {
		defer close(events)
		// Outer loop re-establishes the watch if etcd cancels the stream due to
		// a transient error while ctx is still active.
		for {
			if ctx.Err() != nil {
				return
			}
			watchCh := client.Watch(ctx, baseDir, clientv3.WithPrefix())
			for wresp := range watchCh {
				if wresp.Canceled {
					if err := wresp.Err(); err != nil && ctx.Err() == nil {
						logging.L().Warn("etcd watch canceled", "prefix", baseDir, "err", err)
					}
					break
				}
				relevant := false
				for _, ev := range wresp.Events {
					if isRelevant(baseDir, string(ev.Kv.Key)) {
						relevant = true
						break
					}
				}
				if relevant {
					// Non-blocking send: if a notification is already queued, no need to queue another.
					select {
					case events <- struct{}{}:
					default:
					}
				}
			}
			if ctx.Err() != nil {
				return
			}
			// Brief backoff before reconnecting to avoid a tight retry loop on etcd outage.
			select {
			case <-time.After(1 * time.Second):
			case <-ctx.Done():
				return
			}
		}
	}()

	return events, nil
}

func StartMonitoring() error {

	neighbors = make(map[string]NodeRegistration)
	neighborInfo = make(map[string]*StatusInformation)

	defaultConfig := vivaldi.DefaultConfig()
	defaultConfig.Dimensionality = 3
	var err error
	VivaldiClient, err = vivaldi.NewClient(defaultConfig)
	if err != nil {
		return err
	}

	//complete globalMonitoring phase at startup
	globalMonitoring()

	// start listening for incoming udp connections; use case: edge-nodes request for status infos
	go UDPStatusServer()
	go runMonitor()

	return nil
}

func runMonitor() {
	nearbyTicker := time.NewTicker(time.Duration(config.GetInt(config.REG_NEARBY_INTERVAL, 20)) * time.Second)         //wake-up nearby globalMonitoring
	monitoringTicker := time.NewTicker(time.Duration(config.GetInt(config.REG_MONITORING_INTERVAL, 30)) * time.Second) // wake-up general-area globalMonitoring
	for {
		select {
		case <-monitoringTicker.C:
			globalMonitoring()
		case <-nearbyTicker.C:
			nearbyMonitoring(VivaldiClient)
		}
	}
}

func globalMonitoring() {

	// gets info from Etcd about other nodes in the area
	newNeighbors, err := GetNodesInArea(SelfRegistration.Area, false, 0)
	if err != nil {
		logging.L().Warn("global monitoring failed to list area nodes", "err", err)
		return
	}

	mutex.Lock()
	defer mutex.Unlock()

	neighbors = newNeighbors

	//deletes information about servers that haven't registered anymore
	for key := range neighborInfo {
		_, ok := neighbors[key]
		if !ok {
			delete(neighborInfo, key)
		}
	}

	updateRemoteOffloadingTarget()
	updateLatencyToOffloadingTarget()
}

func updateLatencyToOffloadingTarget() {
	if remoteOffloadingTarget.Key == "" {
		remoteOffloadingTargetLatencyMs = 9999.0
		return
	}

	hostAndPort := fmt.Sprintf("%s:%d", remoteOffloadingTarget.IPAddress, remoteOffloadingTarget.APIPort)
	latency, err := tcpLatency(hostAndPort)
	if err != nil {
		logging.L().Warn("failed to measure latency to remote offloading target", "target", hostAndPort, "err", err)
	} else {
		logging.L().Debug("measured latency to remote offloading target", "target", hostAndPort, "latency_ms", latency)
		remoteOffloadingTargetLatencyMs = max(0.1, latency)
	}
}

func tcpLatency(hostAndPort string) (float64, error) {
	start := time.Now()
	conn, err := net.DialTimeout("tcp", hostAndPort, 3*time.Second)
	if err != nil {
		return 0, err
	}
	_ = conn.Close()
	return float64(time.Since(start).Milliseconds()), nil
}

func updateRemoteOffloadingTarget() {
	// If there is a LB in the remote area, it is used.
	// Otherwise, a random node in the area is chosen.

	remoteArea := config.GetString(config.REGISTRY_REMOTE_AREA, "")
	if remoteArea == "" {
		logging.L().Debug("no remote area configured; vertical offloading disabled")
		remoteOffloadingTarget = NodeRegistration{}
		return
	}

	lbs, err := GetLBInArea(remoteArea)
	if err != nil {
		logging.L().Warn("failed to query remote area LBs", "remote_area", remoteArea, "err", err)
	}
	if err == nil && len(lbs) > 0 {
		for _, lb := range lbs {
			logging.L().Info("using remote LB as offloading target", "target", lb.NodeID.String())
			remoteOffloadingTarget = lb
			return
		}
	}

	remoteNode, err := GetOneNodeInArea(remoteArea, false)
	if err == nil {
		logging.L().Info("using remote node as offloading target", "target", remoteNode.NodeID.String())
		remoteOffloadingTarget = remoteNode
	}
}

// computeNearestNeighbors finds servers nearby to the current one that accept offloaded invocations
func computeNearestNeighbors(nNeighbors int) {
	type dist struct {
		key      string
		distance time.Duration
	}

	var distanceBuf = make([]dist, 0, len(neighborInfo)) // distances from current server
	for key, s := range neighborInfo {
		if !s.AcceptsOffload {
			continue
		}
		if _, ok := neighbors[key]; !ok {
			continue
		}
		distanceBuf = append(distanceBuf, dist{key, VivaldiClient.DistanceTo(&s.Coordinates)})
	}

	if len(distanceBuf) == 0 {
		nearestNeighbors = nil
		return
	}

	if nNeighbors >= len(distanceBuf) {
		nearestNeighbors = make([]NodeRegistration, 0, len(distanceBuf))
		for _, entry := range distanceBuf {
			nearestNeighbors = append(nearestNeighbors, neighbors[entry.key])
		}
		return
	}

	sort.Slice(distanceBuf, func(i, j int) bool { return distanceBuf[i].distance < distanceBuf[j].distance })

	nearestNeighbors = make([]NodeRegistration, nNeighbors)
	for i := 0; i < nNeighbors; i++ {
		k := distanceBuf[i].key
		nearestNeighbors[i] = neighbors[k]
	}
}

// nearbyMonitoring check nearby server's status
func nearbyMonitoring(vivaldiClient *vivaldi.Client) {
	logging.L().Debug("running periodic nearby monitoring")

	mutex.RLock()
	// TODO: randomly choose a subset of peers for update?
	peersToUpdate := make([]NodeRegistration, 0)
	for _, reg := range neighbors {
		peersToUpdate = append(peersToUpdate, reg)
	}
	mutex.RUnlock()

	for _, registeredNode := range peersToUpdate {
		newInfo, rtt := statusInfoRequest(&registeredNode)

		if newInfo == nil {
			logging.L().Warn("unreachable neighbor", "node", registeredNode.NodeID.String())
			continue
		}

		mutex.Lock()
		neighborInfo[registeredNode.Key] = newInfo
		neighborInfo[registeredNode.Key].LastUpdateTime = time.Now().Unix()

		_, err := vivaldiClient.Update("node", &newInfo.Coordinates, rtt)
		if err != nil {
			logging.L().Warn("failed to update vivaldi coordinates", "node", registeredNode.NodeID.String(), "err", err)
		}
		mutex.Unlock()
	}

	// Updates neighborInfo with the N closest nodes from serverMap
	nNeighbors := config.GetInt(config.REG_NEIGHBORS_COUNT, 2)
	if nNeighbors <= 0 {
		nNeighbors = 2
	}
	computeNearestNeighbors(nNeighbors)
}

func GetNearestNeighbors() []NodeRegistration {
	return nearestNeighbors
}

func GetPeerFromKey(key string) *NodeRegistration {
	mutex.RLock()
	defer mutex.RUnlock()
	reg, ok := neighbors[key]
	if !ok {
		return nil
	}
	return &reg
}

func GetRemoteOffloadingTarget() *NodeRegistration {
	if remoteOffloadingTarget.Key != "" {
		return &remoteOffloadingTarget
	}
	return nil
}

func GetRemoteOffloadingTargetLatencyMs() float64 {
	return remoteOffloadingTargetLatencyMs
}

func GetFullNeighborInfo() map[string]*StatusInformation {
	mutex.RLock()
	defer mutex.RUnlock()
	return maps.Clone(neighborInfo)
}
