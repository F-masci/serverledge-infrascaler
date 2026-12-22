// Package peer monitors worker availability and network distance for offloading.
package peer

import (
	"maps"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/hexablock/vivaldi"
	"github.com/serverledge-faas/serverledge/internal/config"
	"github.com/serverledge-faas/serverledge/internal/logging"
	"github.com/serverledge-faas/serverledge/internal/registration"
)

var mutex sync.RWMutex

var nearestNeighbors []registration.NodeRegistration
var neighborInfo map[string]*WorkerStatus
var neighbors map[string]registration.NodeRegistration

var VivaldiClient *vivaldi.Client

func StartMonitoring() error {

	neighbors = make(map[string]registration.NodeRegistration)
	neighborInfo = make(map[string]*WorkerStatus)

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
	go serveUDP()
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
	newNeighbors, err := registration.GetNodesInArea(registration.SelfRegistration.Area, false, 0)
	if err != nil {
		logging.L().Warn("global monitoring failed to list area nodes", "err", err)
		return
	}

	mutex.Lock()
	neighbors = newNeighbors

	//deletes information about servers that haven't registered anymore
	for key := range neighborInfo {
		_, ok := neighbors[key]
		if !ok {
			delete(neighborInfo, key)
		}
	}

	computeNearestNeighborsLocked(neighborCount())
	mutex.Unlock()

	refreshRemoteRoute()
}

// computeNearestNeighborsLocked finds servers nearby to the current one that accept offloaded invocations
func computeNearestNeighborsLocked(nNeighbors int) {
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
		nearestNeighbors = make([]registration.NodeRegistration, 0, len(distanceBuf))
		for _, entry := range distanceBuf {
			nearestNeighbors = append(nearestNeighbors, neighbors[entry.key])
		}
		return
	}

	sort.Slice(distanceBuf, func(i, j int) bool { return distanceBuf[i].distance < distanceBuf[j].distance })

	nearestNeighbors = make([]registration.NodeRegistration, nNeighbors)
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
	peersToUpdate := make([]registration.NodeRegistration, 0)
	for _, reg := range neighbors {
		peersToUpdate = append(peersToUpdate, reg)
	}
	mutex.RUnlock()

	for _, registeredNode := range peersToUpdate {
		newInfo, rtt := probeWorkerUDP(&registeredNode)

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

	// Refresh the nearest nodes after updating their coordinates.
	mutex.Lock()
	computeNearestNeighborsLocked(neighborCount())
	mutex.Unlock()
}

func neighborCount() int {
	nNeighbors := config.GetInt(config.REG_NEIGHBORS_COUNT, 2)
	if nNeighbors <= 0 {
		nNeighbors = 2
	}
	return nNeighbors
}

func NearestNeighbors() []registration.NodeRegistration {
	mutex.RLock()
	defer mutex.RUnlock()
	return slices.Clone(nearestNeighbors)
}

func Lookup(key string) *registration.NodeRegistration {
	mutex.RLock()
	defer mutex.RUnlock()
	reg, ok := neighbors[key]
	if !ok {
		return nil
	}
	return &reg
}

func NeighborStatuses() map[string]*WorkerStatus {
	mutex.RLock()
	defer mutex.RUnlock()
	return maps.Clone(neighborInfo)
}
