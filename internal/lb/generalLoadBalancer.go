package lb

import (
	"math/rand"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/labstack/echo/v4"
	"github.com/labstack/echo/v4/middleware"
	"github.com/lithammer/shortuuid"
	"github.com/serverledge-faas/serverledge/internal/config"
	"github.com/serverledge-faas/serverledge/internal/function"
	"github.com/serverledge-faas/serverledge/internal/logging"
	"github.com/serverledge-faas/serverledge/internal/mab"
)

type GeneralLoadBalancer struct {
	mu sync.Mutex

	// mode is the architecture/tag selection strategy: "RoundRobin", "MAB" or "Random".
	mode string

	// rings maintains a separate hash ring for each architecture tag.
	// The key is the node’s machine_tag (e.g. ‘x86’, “arm”, ‘x86_plus’).
	// The rings are created dynamically in AddTarget when
	// a previously unseen tag appears (lazy initialization).
	rings map[string]*HashRing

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
	wakeHolder *WakeOnDemandHolder
}

// NewGeneralLoadBalancer Constructor
func NewGeneralLoadBalancer(targets []*middleware.ProxyTarget) *GeneralLoadBalancer {

	// REPLICAS is the number of times each physical node will appear in the hash ring.
	// This is done to improve how virtual nodes (i.e.: replicas of each physical node)
	// are distributed over the ring, to reduce variation.
	replicas := config.GetInt(config.REPLICAS, 128)

	b := &GeneralLoadBalancer{
		rings:       make(map[string]*HashRing),
		archRRIndex: 0,
		replicas:    replicas,
		rrIndexes:   make(map[string]int),
		tagToArch:   make(map[string]string),
	}

	b.mode = config.GetString(config.LB_MODE, RR)

	defaultHoldTimeout := time.Duration(config.GetFloat(config.LB_HOLD_TIMEOUT_S, 0.0) * float64(time.Second))
	b.wakeHolder = NewWakeOnDemandHolder(defaultHoldTimeout)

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
		tag := getTargetMachineTag(t)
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

func (b *GeneralLoadBalancer) Next(c echo.Context) *middleware.ProxyTarget {
	b.mu.Lock()
	defer b.mu.Unlock()

	if !isInvoke(c) {
		lbCounters.nonInvokeRequests.Add(1)
		logging.L().Debug("routing non-invoke request", "path", c.Path())

		// Fallback to Round Robin.
		//
		// For now, we keep the previous behavior for requests that are not invocations:
		// since these requests do not refer to a specific function, they do not have
		// function-level hardware constraints. Therefore, we select one available tag
		// using the generalized Round Robin logic over the rings.
		tag := b.selectArchitectureRR()
		if tag == "" {
			logging.L().Warn("no available ring for non-invoke request", "path", c.Path())
			return nil
		}

		// If there are no nodes available for the selected ring, return nil.
		ring := b.rings[tag]
		if ring == nil || ring.Size() == 0 {
			logging.L().Warn("selected ring has no available targets for non-invoke request", "ring", tag, "path", c.Path())
			return nil
		}

		idx := b.rrIndexes[tag] % ring.Size()
		candidate := ring.targetList[idx]
		b.rrIndexes[tag] = (idx + 1) % ring.Size()

		return candidate
	}

	lbCounters.invokeRequests.Add(1)
	funcName := extractFunctionName(c)        // get function's name from request's URL
	fun, ok := function.GetFunction(funcName) // we use this to leverage cache before asking etcd
	if !ok {
		lbCounters.rejections.Add(1)
		logging.L().Warn("dropping request for unknown function", "function", funcName)
		return nil
	}

	reqID := shortuuid.New()
	c.Request().Header.Set("Serverledge-MAB-Request-ID", reqID)

	var ctx *mab.Context = nil

	if b.mode == MAB {
		ctx = b.calculateSystemContext()
	}

	// A function cannot necessarily be executed everywhere.
	//
	// With machine_tag, the selected value must be a tag/ring key, not directly
	// a physical architecture such as amd64 or arm64. For this reason we first
	// compute the set of tags that are compatible with the function.
	compatibleTags := b.compatibleTagsForFunction(fun)
	if len(compatibleTags) == 0 {
		lbCounters.rejections.Add(1)
		logging.L().Warn("no compatible machine tag available", "function", funcName)
		setHardwareNotSupported(c, funcName)
		return nil
	}

	targetTag := b.selectTargetTag(funcName, fun, compatibleTags, ctx)
	if targetTag == "" {
		lbCounters.rejections.Add(1)
		logging.L().Warn("unable to select compatible tag", "function", funcName)
		setHardwareNotSupported(c, funcName)
		return nil
	}

	// Policy-first scale-to-zero: if the selected ring currently has 0 ready nodes
	// and is wakeable, hold the request and trigger wake-on-demand on that specific ring.
	ring := b.rings[targetTag]
	isEmptyRing := ring == nil || ring.Size() == 0
	if isEmptyRing && b.wakeHolder.IsWakeable(targetTag) {
		holdStart := time.Now()
		b.mu.Unlock()
		woken := b.wakeHolder.HoldAndWake(c.Request().Context(), targetTag)
		b.mu.Lock()
		holdWaitS := time.Since(holdStart).Seconds()

		if !woken {
			// The hold timeout expired or the context was canceled before a node became ready.
			// In MAB mode, we resolve the selection with a failure reason.
			// This is important because the MAB policy has already incremented InFlight for the selected arm.
			// If we don't resolve it, the arm will remain in-flight indefinitely, skewing future decisions.
			if b.mode == MAB {
				bandit := mab.GlobalBanditManager.GetBandit(funcName)
				bandit.ResolveSelection(targetTag, "", ctx, nil, nil)
				RingTelemetry.RecordMABSelection(targetTag, "")
			}

			RingTelemetry.RecordRejection(targetTag)
			lbCounters.rejections.Add(1)
			lbCounters.wakeTimeouts.Add(1)
			logging.L().Warn("wake-on-demand hold timeout", "function", funcName, "ring", targetTag)
			setHardwareNotSupported(c, funcName)
			return nil
		}
		if holdWaitS > 0 {
			c.Request().Header.Set("Serverledge-Hold-Wait-S", strconv.FormatFloat(holdWaitS, 'f', 6, 64))
		}
	}

	if b.mode == MAB {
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
		if b.mode == MAB {
			mab.CancelDecision(reqID, mab.DecisionFailureReasonNoCandidateAfterFallback)
			RingTelemetry.RecordMABSelection(targetTag, "")
		}

		RingTelemetry.RecordRejection(targetTag)
		lbCounters.rejections.Add(1)
		logging.L().Warn("no candidate available after fallback", "function", funcName, "selected_arm", targetTag)
		setHardwareNotSupported(c, funcName)
		return nil
	}

	candidateTag := getTargetMachineTag(candidate)

	if candidateTag == "" {
		if b.mode == MAB {
			mab.CancelDecision(reqID, "candidate_missing_machine_tag")
			RingTelemetry.RecordMABSelection(targetTag, "")
		}

		lbCounters.rejections.Add(1)
		logging.L().Warn("candidate missing machine_tag", "candidate", candidate.Name, "function", funcName)
		setHardwareNotSupported(c, funcName)

		return nil
	}

	if targetTag != candidateTag {
		lbCounters.fallbacks.Add(1)
	}

	if b.mode == MAB {
		RingTelemetry.RecordMABSelection(targetTag, candidateTag)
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

			logging.L().Warn("MAB decision record missing",
				"req_id", reqID,
				"function", funcName,
				"selected_arm", targetTag,
				"execution_arm", candidateTag,
			)

			setHardwareNotSupported(c, funcName)
			return nil
		}
	}
	// Remove the memory that this function will use.
	// This will then be updated again once the function is executed and the node
	// reports its real free memory through response headers.
	freeMemoryMB := NodeMetrics.GetFreeMemory(candidate.Name) - fun.MemoryMB
	freeCpu := 0.0
	if metric, ok := NodeMetrics.GetMetric(candidate.Name); ok {
		freeCpu = metric.FreeCPU - fun.CPUDemand
	}
	NodeMetrics.Update(candidate.Name, freeMemoryMB, 0, time.Now().Unix(), freeCpu)

	c.Set(telemetryHandleKey, RingTelemetry.StartRequest(candidateTag))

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

// selectTargetTag selects the machine tag to prioritize for an invoke request.
//
// compatibleTags is the action mask supplied by the load balancer:
//
//   - without a function tag_pattern it contains every currently executable ring;
//   - with a tag_pattern it contains only the rings satisfying that constraint.
//
// In MAB mode the policy is always invoked, even when the mask contains one arm.
// This keeps constrained and unconstrained invocations on the same selection path.
func (b *GeneralLoadBalancer) selectTargetTag(funcName string, fun *function.Function, compatibleTags []string, ctx *mab.Context) string {
	if len(compatibleTags) == 0 {
		return ""
	}

	switch b.mode {
	case MAB:
		logging.L().Debug("MAB selecting arm",
			"function", funcName,
			"compatible_tags", strings.Join(compatibleTags, ","),
			"has_context", ctx != nil,
		)

		bandit := mab.GlobalBanditManager.GetBandit(funcName)

		// The MAB sees only the actions currently allowed for this function.
		selectedTag := bandit.SelectArmFrom(ctx, compatibleTags)
		logging.L().Debug("MAB selected arm",
			"function", funcName,
			"selected_tag", selectedTag,
			"compatible_tags", strings.Join(compatibleTags, ","),
		)

		// SelectArmFrom should never return a masked-out arm.
		// Keep this validation as a defensive check.
		if containsString(compatibleTags, selectedTag) {
			// Update archRRIndex to maintain consistency if the mode changes.
			for i, tag := range b.architectures {
				if tag == selectedTag {
					b.archRRIndex = (i + 1) % len(b.architectures)
					break
				}
			}

			return selectedTag
		}

		logging.L().Warn("MAB returned invalid masked selection; rejecting",
			"function", funcName,
			"selected_tag", selectedTag,
			"compatible_tags", strings.Join(compatibleTags, ","),
		)

		bandit.ResolveSelection(
			selectedTag,
			"",
			ctx,
			nil,
			nil,
		)

		return ""

	case RR:
		// Round Robin baseline: only compatible tags are considered.
		return b.selectArchitectureRRFrom(compatibleTags)

	default:
		// Random baseline: only compatible tags are considered.
		return b.selectArchitectureRandomFrom(compatibleTags)
	}
}

// extractFunctionName retrieves the function's name by parsing the request's URL.
func extractFunctionName(c echo.Context) string {
	path := c.Request().URL.Path

	const prefix = "/invoke/"
	if !strings.HasPrefix(path, prefix) {
		return "" // not an invocation
	}

	return path[len(prefix):]
}

// compatibleTagsForFunction returns the machine tags that can currently execute fun.
//
// A tag is compatible if:
//  1. the corresponding ring exists and has at least one target;
//  2. the tag is mapped to a physical/runtime architecture;
//  3. the function supports that physical/runtime architecture;
//  4. the tag matches the configured tag pattern, if any.
//
// The tag pattern is read from the Function itself.
// If the function has no TagPattern, every machine_tag is accepted.
func (b *GeneralLoadBalancer) compatibleTagsForFunction(fun *function.Function) []string {
	compatibleTags := make([]string, 0)

	pattern := getFunctionTagPattern(fun)

	for _, tag := range b.architectures {
		ring := b.rings[tag]
		if ring == nil || ring.Size() == 0 {
			continue
		}

		arch, ok := b.tagToArch[tag]
		if !ok || arch == "" {
			logging.L().Warn("missing physical architecture for tag", "tag", tag)
			continue
		}

		if !fun.SupportsArch(arch) {
			continue
		}

		if !matchesPattern(tag, pattern) {
			continue
		}
		compatibleTags = append(compatibleTags, tag)

		logging.L().Debug("compatible tag found",
			"function", fun.Name,
			"tag", tag,
			"arch", arch,
			"pattern", pattern,
			"ring_size", ring.Size(),
		)
	}

	// Policy-first scale-to-zero: include compatible wakeable rings even when scaled to 0 nodes.
	for _, wakeTag := range b.wakeHolder.CompatibleWakeRings(fun) {
		if !containsString(compatibleTags, wakeTag) {
			compatibleTags = append(compatibleTags, wakeTag)
		}
	}

	logging.L().Debug("computed compatible tags", "function", fun.Name, "tags", strings.Join(compatibleTags, ","))
	return compatibleTags
}

// selectArchitectureRRFrom performs Round Robin only over the supplied compatible tags.
// It preserves the deterministic global order stored in b.architectures.
func (b *GeneralLoadBalancer) selectArchitectureRRFrom(tags []string) string {
	if len(tags) == 0 {
		return ""
	}

	for i := 0; i < len(b.architectures); i++ {
		index := (b.archRRIndex + i) % len(b.architectures)
		tag := b.architectures[index]

		if !containsString(tags, tag) {
			continue
		}

		ring := b.rings[tag]
		isEmptyRing := ring == nil || ring.Size() == 0
		if isEmptyRing && !b.wakeHolder.IsWakeable(tag) {
			continue
		}

		b.archRRIndex = (index + 1) % len(b.architectures)
		return tag
	}

	// Fallback for wakeable tags not yet seen in b.architectures (0 initial nodes).
	return tags[0]
}

// selectArchitectureRRForFunction is used to determine the next tag to be considered
// when selecting where to execute the function.
//
// It keeps the old method name for compatibility with previous code/tests, but now
// returns a machine_tag, not necessarily a physical architecture.
func (b *GeneralLoadBalancer) selectArchitectureRRForFunction(fun *function.Function) string {
	return b.selectArchitectureRRFrom(b.compatibleTagsForFunction(fun))
}

// selectArchitectureRR selects the architecture/tag using a Round Robin policy.
//
// This is used for non-invoke requests, where there is no specific function and
// therefore no function-specific compatibility filter. It still checks that the
// selected ring has at least one node available.
func (b *GeneralLoadBalancer) selectArchitectureRR() string {
	if len(b.architectures) == 0 {
		return ""
	}

	for i := 0; i < len(b.architectures); i++ {
		index := (b.archRRIndex + i) % len(b.architectures)
		tag := b.architectures[index]

		ring := b.rings[tag]
		if ring == nil || ring.Size() == 0 {
			continue
		}

		b.archRRIndex = (index + 1) % len(b.architectures)
		return tag
	}

	return ""
}

// selectArchitectureRandomFrom randomly selects one tag from the supplied compatible tags.
func (b *GeneralLoadBalancer) selectArchitectureRandomFrom(tags []string) string {
	if len(tags) == 0 {
		return ""
	}

	index := rand.Intn(len(tags))
	return tags[index]
}

// selectArchitectureRandom keeps the old method name for non-invoke/tests.
// It randomly selects among all known tags, without function-specific filtering.
func (b *GeneralLoadBalancer) selectArchitectureRandom() string {
	if len(b.architectures) == 0 {
		return ""
	}

	index := rand.Intn(len(b.architectures))
	return b.architectures[index]
}

// AddTarget Echo requires this method for dynamic load-balancing.
// It simply inserts a new node in the respective ring.
func (b *GeneralLoadBalancer) AddTarget(t *middleware.ProxyTarget) bool {
	// Depending on the machine_tag, the node is placed in the correct ring.
	// If the ring does not yet exist, it is created lazily.
	tag := getTargetMachineTag(t)
	if tag == "" {
		logging.L().Warn("cannot add target; missing machine_tag and arch metadata", "node", t.Name)
		return false
	}

	arch := getTargetArch(t)
	if arch == "" {
		logging.L().Warn("cannot add target; missing arch metadata", "node", t.Name)
		return false
	}

	// Poll /status outside b.mu so freshly started workers finish binding HTTP before
	// being added to the hash ring and waking scale-to-zero held requests.
	nodeInfo := GetSingleTargetInfo(t)

	b.mu.Lock()
	defer b.mu.Unlock()

	// Every time we add a node, we set the information about its available memory.
	if nodeInfo != nil {
		// Update will update the freeMemory only if the information in nodeInfo is fresher
		// than what we already have in the NodeMetrics cache.
		NodeMetrics.Update(
			t.Name,
			nodeInfo.AvailableMemory,
			nodeInfo.TotalMemory,
			nodeInfo.LastUpdateTime,
			nodeInfo.TotalCPU-nodeInfo.UsedCPU,
		)

	}

	if _, exists := b.rings[tag]; !exists {
		b.rings[tag] = NewHashRing(b.replicas)
		b.architectures = append(b.architectures, tag)
		b.rrIndexes[tag] = 0
		RingTelemetry.EnsureRing(tag)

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
func (b *GeneralLoadBalancer) RemoveTarget(name string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()

	NodeMetrics.mu.Lock()
	delete(NodeMetrics.metrics, name)
	NodeMetrics.mu.Unlock()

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

// getCandidateFromTag tries to select a concrete target from a specific ring/tag.
func (b *GeneralLoadBalancer) getCandidateFromTag(tag string, fun *function.Function) *middleware.ProxyTarget {
	if tag == "" {
		return nil
	}

	ring := b.rings[tag]
	if ring == nil || ring.Size() == 0 {
		return nil
	}

	return ring.Get(fun)
}

// getCandidateFromFallbackTags iterates through the other compatible rings in a
// deterministic order and returns the first candidate that can execute the function.
func (b *GeneralLoadBalancer) getCandidateFromFallbackTags(selectedTag string, compatibleTags []string, fun *function.Function) *middleware.ProxyTarget {
	for _, tag := range b.architectures {
		if tag == selectedTag {
			continue // already tried
		}

		if !containsString(compatibleTags, tag) {
			continue
		}

		candidate := b.getCandidateFromTag(tag, fun)
		if candidate != nil {
			logging.L().Debug("using fallback ring", "fallback_ring", tag, "selected_ring", selectedTag)
			return candidate
		}
	}

	return nil
}

// getTargetMachineTag returns the machine_tag associated with a target.
//
// Backward compatibility:
// if machine_tag is missing, the function falls back to arch.
// This preserves the old behavior where one ring was created for ARM and one for x86.
func getTargetMachineTag(t *middleware.ProxyTarget) string {
	if t == nil || t.Meta == nil {
		return ""
	}

	if tag, ok := t.Meta["machine_tag"].(string); ok && tag != "" {
		return tag
	}

	if arch, ok := t.Meta["arch"].(string); ok && arch != "" {
		return arch
	}

	return ""
}

// getTargetArch returns the physical/runtime architecture associated with a target.
func getTargetArch(t *middleware.ProxyTarget) string {
	if t == nil || t.Meta == nil {
		return ""
	}

	if arch, ok := t.Meta["arch"].(string); ok && arch != "" {
		return arch
	}

	return ""
}

// getTargetWeight returns the positive integer weight associated with a target (defaults to 1).
func getTargetWeight(t *middleware.ProxyTarget) int {
	if t == nil || t.Meta == nil {
		return 1
	}

	if w, ok := t.Meta["weight"].(int); ok && w > 0 {
		return w
	}

	return 1
}

func containsString(values []string, target string) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}

// matchesPattern is used to check whether a node tag is compatible with the specified
// function criteria.
//
// Empty pattern means that any tag is acceptable.
func matchesPattern(tag string, pattern string) bool {
	return mab.MachineTagMatchesRequirement(tag, pattern)
}

func getFunctionTagPattern(fun *function.Function) string {
	if fun == nil {
		return ""
	}

	return fun.TagPattern
}

func normalizeTagPattern(pattern string) string {
	if pattern == "" {
		return ""
	}

	// If it already looks like a regex, keep it.
	if strings.HasPrefix(pattern, "^") ||
		strings.HasSuffix(pattern, "$") ||
		strings.Contains(pattern, ".*") {
		return pattern
	}

	escaped := regexp.QuoteMeta(pattern)
	escaped = strings.ReplaceAll(escaped, `\*`, ".*")

	return "^" + escaped + "$"
}
