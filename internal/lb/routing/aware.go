package routing

import (
	"fmt"
	"sync"
	"time"

	"github.com/labstack/echo/v4"
	"github.com/labstack/echo/v4/middleware"
	"github.com/lithammer/shortuuid"
	"github.com/serverledge-faas/serverledge/internal/config"
	"github.com/serverledge-faas/serverledge/internal/function"
	"github.com/serverledge-faas/serverledge/internal/lb/discovery"
	"github.com/serverledge-faas/serverledge/internal/lb/mab"
	"github.com/serverledge-faas/serverledge/internal/lb/proxy"
	"github.com/serverledge-faas/serverledge/internal/lb/routing/policy"
	"github.com/serverledge-faas/serverledge/internal/lb/topology"
	"github.com/serverledge-faas/serverledge/internal/lb/wake"
	"github.com/serverledge-faas/serverledge/internal/logging"
	lbstats "github.com/serverledge-faas/serverledge/internal/stats/lb"
)

type ArchitectureAwareBalancer struct {
	mu   sync.Mutex
	live lbstats.Registry

	// mode is the architecture/tag selection strategy: "RoundRobin", "MAB" or "Random".
	mode string

	// rings maintains a separate hash ring for each architecture tag.
	// The key is the node’s machine_tag (e.g. ‘x86’, “arm”, ‘x86_plus’).
	// The rings are created dynamically in AddTarget when
	// a previously unseen tag appears (lazy initialization).
	rings map[string]*topology.HashRing

	// archRRIndex is the index for Round Robin across different architectures/tags.
	// It cycles through b.architectures to distribute requests
	// evenly across all available tags when the mode is RoundRobin.
	//
	// NOTE: the field name is kept for continuity with the old implementation,
	// but the values in b.architectures are now machine tags, not necessarily
	// physical CPU architectures.
	archRRIndex int

	// replicas is the number of virtual nodes per physical node in the hash ring.
	// More replicas = more even distribution, but more memory used.
	// Configurable via lb.replicas (default 128).
	replicas int

	// rrIndexes stores the current Round Robin index for each architecture/tag.
	// It is a generalization of the armRRIndex and x86RRIndex from the previous version:
	// instead of two fixed fields, it is a map that works with N architectures/tags.
	//
	// Used for Round Robin scheduling of nodes within a single ring, especially
	// for non-invoke requests where there is no function-specific hardware requirement.
	rrIndexes map[string]int

	// tagToArch is used to save which physical/runtime architecture corresponds
	// to a machine tag.
	// This allows the balancer to build rings using machine_tag while still checking
	// whether the function supports the physical architecture required for execution.
	tagToArch map[string]string

	// architectures retains tag discovery order for round-robin and fallback.
	// This order is stable within the balancer, but can differ between starts
	// because discovery may enumerate Go maps in a different order.
	//
	// It is updated in AddTarget whenever a new tag appears.
	architectures []string

	// wakeHolder optionally holds incoming requests when a compatible ring is scaled to zero
	// and triggers wake-on-demand against the ring's Infra Controller.
	wakeHolder *wake.Holder
}

// NewArchitectureAwareBalancer Constructor
func NewArchitectureAwareBalancer(targets []*middleware.ProxyTarget) *ArchitectureAwareBalancer {

	// REPLICAS is the number of times each physical node will appear in the hash ring.
	// This is done to improve how virtual nodes (i.e.: replicas of each physical node)
	// are distributed over the ring, to reduce variation.
	replicas := config.GetInt(config.REPLICAS, 128)

	b := &ArchitectureAwareBalancer{
		rings:       make(map[string]*topology.HashRing),
		archRRIndex: 0,
		replicas:    replicas,
		rrIndexes:   make(map[string]int),
		tagToArch:   make(map[string]string),
	}

	b.mode = config.GetString(config.LB_MODE, policy.RR)

	defaultHoldTimeout := time.Duration(config.GetFloat(config.LB_HOLD_TIMEOUT_S, 0.0) * float64(time.Second))
	b.wakeHolder = wake.NewHolder(defaultHoldTimeout)

	logging.L().Info("initialized architecture-aware balancer",
		"mode", b.mode,
		"replicas", replicas,
		"hold_timeout", defaultHoldTimeout,
	)

	// To stay consistent with the old RoundRobinLoadBalancer, we still receive a
	// single target list that contains all nodes.
	//
	// The difference with the old implementation is internal:
	// instead of splitting the nodes only into fixed ARM/x86 rings, we now sort them
	// into dynamically created hash rings, one for each machine_tag.
	//
	// Added the ability to add nodes regardless of the architecture/tag.
	for _, t := range targets {
		tag := topology.GetTargetMachineTag(t)
		if tag == "" {
			logging.L().Warn("skipping node without machine_tag/arch metadata", "node", t.Name)
			continue
		}
		b.AddTarget(t)
	}

	return b
}

// Next Used by Echo Proxy middleware to select the next target dynamically.

/*
	Next() asks the MAB: "Which tag should I choose?"
	    → The MAB only knows the initialized arms
	    → It chooses from among them
	    → It returns a tag, e.g. "x86_plus"

	Next() looks for b.rings["x86_plus"].Get(fun)
	    → It finds a node and returns it

	Important:
	- Rings are indexed by machine_tag.
	- Function compatibility is still checked through the physical architecture
	  associated with each tag, stored in b.tagToArch.
*/

func (b *ArchitectureAwareBalancer) Next(c echo.Context) *middleware.ProxyTarget {
	b.mu.Lock()
	defer b.mu.Unlock()

	if !proxy.IsInvoke(c.Request()) {
		logging.L().Debug("routing non-invoke request", "path", c.Path())

		// Fallback to Round Robin.
		//
		// For now, we keep the previous behavior for requests that are not invocations:
		// since these requests do not refer to a specific function, they do not have
		// function-level hardware constraints. Therefore, we select one available tag
		// using the generalized Round Robin logic over the rings.
		tag := b.selector().RoundRobin()
		if tag == "" {
			logging.L().Warn("no available ring for non-invoke request", "path", c.Path())
			proxy.SetNoTargets(c)
			return nil
		}

		// If there are no nodes available for the selected ring, return nil.
		ring := b.rings[tag]
		if ring == nil || ring.Size() == 0 {
			logging.L().Warn("selected ring has no available targets for non-invoke request", "ring", tag, "path", c.Path())
			proxy.SetNoTargets(c)
			return nil
		}

		idx := b.rrIndexes[tag] % ring.Size()
		candidate := ring.GetAllTargets()[idx]
		b.rrIndexes[tag] = (idx + 1) % ring.Size()

		return candidate
	}

	funcName := extractFunctionName(c) // get function's name from request's URL
	attempt := proxy.Begin(c, &b.live, funcName)
	fun, ok := function.GetFunction(funcName) // we use this to leverage cache before asking etcd
	if !ok {
		lbstats.Counters.UnknownFunction.Add(1)
		logging.L().Warn("dropping request for unknown function", "function", funcName)
		proxy.SetFunctionNotFound(c, funcName)
		return nil
	}

	reqID := shortuuid.New()
	c.Request().Header.Set("Serverledge-MAB-Request-ID", reqID)

	var ctx *mab.Context = nil

	if b.mode == policy.MAB {
		ctx = b.calculateSystemContext()
	}

	// A function cannot necessarily be executed everywhere.
	//
	// With machine_tag, the selected value must be a tag/ring key, not directly
	// a physical architecture such as amd64 or arm64. For this reason we first
	// compute the set of tags that are compatible with the function.
	compatibleTags := b.compatibleTagsForFunction(fun)
	if len(compatibleTags) == 0 {
		// A known pool can have zero capacity with wake-up disabled. A function
		// unsupported by every known pool cannot benefit from scaling.
		for tag, arch := range b.tagToArch {
			if fun.SupportsArch(arch) && mab.MachineTagMatchesRequirement(tag, fun.TagPattern) {
				compatibleTags = append(compatibleTags, tag)
			}
		}
		recordUnrouted(compatibleTags)
		lbstats.Counters.NoCompatibleRing.Add(1)
		logging.L().Warn("no compatible machine tag available", "function", funcName)
		if len(compatibleTags) > 0 {
			proxy.SetRingUnavailable(c, funcName)
		} else {
			proxy.SetHardwareNotSupported(c, funcName)
		}
		return nil
	}

	targetTag := b.selector().Select(funcName, b.mode, compatibleTags, ctx)
	if targetTag == "" {
		recordUnrouted(compatibleTags)
		lbstats.Counters.SelectionFailure.Add(1)
		logging.L().Warn("unable to select compatible tag", "function", funcName)
		proxy.SetInternalRoutingError(c, fmt.Sprintf("Unable to select compatible ring for function '%s'", funcName))
		return nil
	}

	attempt.Select(targetTag, fun.SLOTargetS)

	// Policy-first scale-to-zero: if the selected ring currently has 0 ready nodes
	// and is wakeable, hold the request and trigger wake-on-demand on that specific ring.
	ring := b.rings[targetTag]
	isEmptyRing := ring == nil || ring.Size() == 0
	var wakeWait time.Duration
	held := isEmptyRing && b.wakeHolder.IsWakeable(targetTag)
	if held {
		proxy.Hold(c, targetTag)
		holdStart := time.Now()
		b.mu.Unlock()
		lbstats.Counters.WaitingWake.Add(1)
		woken := b.wakeHolder.HoldAndWake(c.Request().Context(), targetTag)
		lbstats.Counters.WaitingWake.Add(-1)
		b.mu.Lock()
		wakeWait = time.Since(holdStart)

		if !woken {
			// The hold timeout expired or the context was canceled before a node became ready.
			// In MAB mode, we resolve the selection with a failure reason.
			// This is important because the MAB policy has already incremented InFlight for the selected arm.
			// If we don't resolve it, the arm will remain in-flight indefinitely, skewing future decisions.
			if b.mode == policy.MAB {
				bandit := mab.GlobalBanditManager.GetBandit(funcName)
				bandit.ResolveSelection(targetTag, "", ctx, nil, nil)
				lbstats.RingTelemetry.RecordMABSelection(targetTag, "")
			}

			if c.Request().Context().Err() == nil {
				lbstats.Counters.WakeTimeouts.Add(1)
				logging.L().Warn("wake-on-demand hold timeout", "function", funcName, "ring", targetTag)
			}
			proxy.SetWakeTimeout(c, funcName, targetTag)
			return nil
		}
	}

	if b.mode == policy.MAB {
		mab.GlobalDecisionStorage.Store(
			reqID,
			mab.DecisionRecord{
				RequestID:    reqID,
				FunctionName: funcName,
				SelectedArm:  targetTag,
				Context:      ctx,
			},
		)
	}

	// Once we selected a tag, we use consistent hashing to select the concrete node.
	// The Get function will cycle through the hash ring to find a suitable node.
	// If none is found in the selected ring, we try the other compatible rings in a
	// deterministic order to maximize chances of execution.
	candidate := b.getCandidateFromTag(targetTag, fun)

	fallbackReason := ""

	if candidate == nil {
		candidate = b.getCandidateFromFallbackTags(targetTag, compatibleTags, fun)

		if candidate != nil {
			fallbackReason = mab.FallbackReasonSelectedArmNoCandidate
		}
	}

	if candidate == nil {
		if b.mode == policy.MAB {
			mab.CancelDecision(reqID, mab.DecisionFailureReasonNoCandidateAfterFallback)
			lbstats.RingTelemetry.RecordMABSelection(targetTag, "")
		}

		if !held {
			lbstats.RingTelemetry.RecordRejection(targetTag)
		}
		lbstats.Counters.NoCandidate.Add(1)
		logging.L().Warn("no candidate available after fallback", "function", funcName, "selected_arm", targetTag)
		proxy.SetNoCapacity(c, funcName)
		return nil
	}

	candidateTag := topology.GetTargetMachineTag(candidate)

	if candidateTag == "" {
		if !held {
			lbstats.RingTelemetry.RecordRejection(targetTag)
		}
		if b.mode == policy.MAB {
			mab.CancelDecision(reqID, "candidate_missing_machine_tag")
			lbstats.RingTelemetry.RecordMABSelection(targetTag, "")
		}

		lbstats.Counters.SelectionFailure.Add(1)
		logging.L().Warn("candidate missing machine_tag", "candidate", candidate.Name, "function", funcName)
		proxy.SetInternalRoutingError(c, fmt.Sprintf("Selected worker '%s' missing machine tag", candidate.Name))

		return nil
	}

	if targetTag != candidateTag {
		lbstats.Counters.Fallbacks.Add(1)
	}

	if b.mode == policy.MAB {
		lbstats.RingTelemetry.RecordMABSelection(targetTag, candidateTag)
		if _, ok :=
			mab.GlobalDecisionStorage.
				SetExecutionPlan(
					reqID,
					candidateTag,
					fallbackReason,
				); !ok {

			// Defensive recovery: the policy has already incremented InFlight,
			// therefore a missing record must still close the selected arm.
			bandit := mab.GlobalBanditManager.GetBandit(funcName)

			bandit.ResolveSelection(
				targetTag,
				"",
				ctx,
				nil,
				nil,
			)

			if !held {
				lbstats.RingTelemetry.RecordRejection(targetTag)
			}
			lbstats.Counters.SelectionFailure.Add(1)
			logging.L().Warn("MAB decision record missing",
				"req_id", reqID,
				"function", funcName,
				"selected_arm", targetTag,
				"execution_arm", candidateTag,
			)

			proxy.SetInternalRoutingError(c, fmt.Sprintf("Missing MAB decision record for function '%s'", funcName))
			return nil
		}
	}
	// Remove the memory that this function will use.
	// This will then be updated again once the function is executed and the node
	// reports its real free memory through response headers.
	topology.NodeMetrics.Reserve(candidate.Name, fun.MemoryMB, fun.CPUDemand, 0)

	proxy.Forward(c, candidateTag, candidateTag, candidate.Name, wakeWait)

	logging.L().Debug("selected target",
		"function", funcName,
		"selected_arm", targetTag,
		"execution_arm", candidateTag,
		"fallback", targetTag != candidateTag,
		"fallback_reason", fallbackReason,
		"candidate", candidate.Name,
	)

	return candidate
}

// selectArchitectureRRForFunction is used to determine the next tag to be considered
// when selecting where to execute the function.
//
// It keeps the old method name for compatibility with previous code/tests, but now
// returns a machine_tag, not necessarily a physical architecture.
func (b *ArchitectureAwareBalancer) selectArchitectureRRForFunction(fun *function.Function) string {
	return b.selector().RoundRobinFrom(b.compatibleTagsForFunction(fun))
}

// selectArchitectureRandom keeps the old method name for non-invoke/tests.
// It randomly selects among all known tags, without function-specific filtering.
func (b *ArchitectureAwareBalancer) selectArchitectureRandom() string {
	return policy.RandomFrom(b.architectures)
}

// AddTarget Echo requires this method for dynamic load-balancing.
// It simply inserts a new node in the respective ring.
func (b *ArchitectureAwareBalancer) AddTarget(t *middleware.ProxyTarget) bool {
	// Depending on the machine_tag, the node is placed in the correct ring.
	// If the ring does not yet exist, it is created lazily.
	tag := topology.GetTargetMachineTag(t)
	if tag == "" {
		logging.L().Warn("cannot add target; missing machine_tag and arch metadata", "node", t.Name)
		return false
	}

	arch := topology.GetTargetArch(t)
	if arch == "" {
		logging.L().Warn("cannot add target; missing arch metadata", "node", t.Name)
		return false
	}

	// Poll /status outside b.mu so freshly started workers finish binding HTTP before
	// being added to the hash ring and waking scale-to-zero held requests.
	nodeInfo := discovery.GetSingleTargetInfo(t)

	b.mu.Lock()
	defer b.mu.Unlock()

	// Every time we add a node, we set the information about its available memory.
	if nodeInfo != nil {
		// Update will update the freeMemory only if the information in nodeInfo is fresher
		// than what we already have in the topology.NodeMetrics cache.
		topology.NodeMetrics.Update(
			t.Name,
			nodeInfo.AvailableMemory,
			nodeInfo.TotalMemory,
			nodeInfo.LastUpdateTime,
			nodeInfo.TotalCPU-nodeInfo.UsedCPU,
		)
	}

	if _, exists := b.rings[tag]; !exists {
		b.rings[tag] = topology.NewHashRing(b.replicas)
		b.architectures = append(b.architectures, tag)
		b.rrIndexes[tag] = 0
		lbstats.RingTelemetry.EnsureRing(tag)

		// Update MAB arms dynamically when a new tag appears.
		logging.L().Info("discovered new ring; registered MAB arm", "tag", tag, "arch", arch)

		mab.GlobalBanditManager.AddArmToAll(tag)
	}

	logging.L().Debug("added target to ring", "node", t.Name, "tag", tag)

	b.tagToArch[tag] = arch
	b.rings[tag].Add(t)
	b.wakeHolder.NotifyReady(tag)

	return true
}

// RemoveTarget Echo requires this method to remove a target by name.
func (b *ArchitectureAwareBalancer) RemoveTarget(name string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()

	topology.NodeMetrics.Remove(name)
	b.live.RemoveTarget(name)

	for _, tag := range b.architectures {
		ring := b.rings[tag]
		if ring == nil {
			continue
		}

		if ring.RemoveByName(name) {
			return true
		}
	}

	return false
}

func (b *ArchitectureAwareBalancer) RegisterWakeRing(ringID, arch string, timeout time.Duration, waker wake.RingWaker) {
	if ringID != "" && arch != "" {
		b.mu.Lock()
		b.tagToArch[ringID] = arch
		b.mu.Unlock()
	}
	b.wakeHolder.RegisterRing(ringID, arch, timeout, waker)
	// If MAB is enabled, add the ring as an arm to the bandit manager for exploration/exploitation.
	if b.mode == policy.MAB && b.wakeHolder.IsWakeable(ringID) {
		mab.GlobalBanditManager.AddArmToAll(ringID)
	}
}

func (b *ArchitectureAwareBalancer) selector() policy.Selector {
	return policy.Selector{Order: b.architectures, Cursor: &b.archRRIndex, Rings: b.rings, Wake: b.wakeHolder}
}
