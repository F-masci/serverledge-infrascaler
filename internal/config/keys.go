package config

// the machine tag used to associate the node with the correct ring
const MACHINE_TAG = "node.machine_tag"

// used to specify the type of architecture on which to run
const FUNCTION_TAG_PATTERN = "function.tag_pattern"

// Etcd server hostname
const ETCD_ADDRESS = "etcd.address"

// exposed port for serverledge APIs
const API_PORT = "api.port"
const API_IP = "api.ip"

// Forces runtime container images to be pulled the first time they are used,
// even if they are locally available (true/false).
const FACTORY_REFRESH_IMAGES = "factory.images.refresh"

// Amount of memory available for the container pool (in MB)
const POOL_MEMORY_MB = "container.pool.memory"

// CPUs available for the container pool (1.0 = 1 core)
const POOL_CPUS = "container.pool.cpus"

// periodically janitor wakes up and deletes expired containers
const POOL_CLEANUP_PERIOD = "janitor.interval"

// container expiration time
const CONTAINER_EXPIRATION_TIME = "container.expiration"

// offloading cache validity time for EdgeOnlypolicy
const OFFLOADING_CACHE_VALIDITY = "offloading.cache.validity"

// local CPU architecture (optional; auto-detected otherwise)
const NODE_ARCHITECTURE = "node.architecture"

// relative capacity weight for weighted consistent hashing and quota accounting (default 1)
const NODE_WEIGHT = "node.weight"

// optional flavor name identifying the node size profile within its ring
const NODE_FLAVOR = "node.flavor"

// maximum time (seconds) to wait for in-flight requests during graceful drain
const NODE_DRAIN_TIMEOUT_S = "node.drain.timeout"

// cache capacity
const CACHE_SIZE = "cache.size"

// cache janitor interval (Seconds) : deletes expired items
const CACHE_CLEANUP = "cache.cleanup"

// default expiration time assigned to a cache item (Seconds)
const CACHE_ITEM_EXPIRATION = "cache.expiration"

// the area wich the server belongs to
const REGISTRY_AREA = "registry.area"

// (optional) ID of this node (must be unique in the area!)
const REGISTRY_NODE_ID = "registry.node.id"

// the area that acts as "remote cloud" for this node
const REGISTRY_REMOTE_AREA = "registry.remote.area"

// short period: retrieve information about nearby edge-servers
const REG_NEARBY_INTERVAL = "registry.nearby.interval"
const REG_NEIGHBORS_COUNT = "registry.neighbors.count"

// long period for general monitoring inside the area
const REG_MONITORING_INTERVAL = "registry.monitoring.interval"

// ArchitectureAwareLb: number of replicas in the HashRing for each physical node
const REPLICAS = "lb.replicas"

// LoadBalancer refresh interval (in seconds)
const LB_REFRESH_INTERVAL = "lb.refresh_interval"

// LoadBalancer working mode (i.e.: "MAB" or "RoundRobin")
const LB_MODE = "lb.mode"

// Scale-to-zero request holding timeout in seconds (0 = disabled)
const LB_HOLD_TIMEOUT_S = "lb.hold_timeout_s"

// Select if the load balancer is architecture aware (useful for experiments)
const Arch_AWARENESS = "lb.arch_awareness"

// Policy for the Multi Armed Bandit (MAB) (i.e.: "LinUCB", "UCB1" or "UCB1Decoupled")
const MAB_POLICY = "mab.policy"

// C value for the UCB1 policy
const MAB_UCB1_C = "mab.ucb1.c"

// Aplha value for the LinUCB policy
const MAB_LINUCB_ALPHA = "mab.linucb.alpha"

// Constant synthetic reward assigned to the arm selected by the MAB when
// that arm cannot serve the request and a fallback is required.
const MAB_FALLBACK_PENALTY = "mab.fallback.penalty"

// Controls how cold-start feedback affects MAB learning.
//
// Supported values:
//   - "skip": preserve the legacy behavior and ignore cold-start samples;
//   - "execution": learn from DurationMs while excluding initialization,
//     queueing and offloading overheads.
const MAB_COLD_START_MODE = "mab.cold_start.mode"

// Enables the experimental load-balancer control endpoint used to initialize
// a fresh target MAB from a donor-selection artifact. Disabled by default.
const MAB_TRANSFER_CONTROL_ENABLED = "mab.transfer.control.enabled"

const MAB_REWARD_MODE = "mab.reward.mode"

// Selects the Kepler energy zone to use when an energy-based MAB reward is
// enabled. The zone must be explicitly configured so that Serverledge never
// assumes that different Kepler/RAPL domains can be combined or substituted.
const MAB_REWARD_KEPLER_ZONE = "mab.reward.kepler.zone"

// port for udp status listener
const LISTEN_UDP_PORT = "registry.udp.port"

// Timing window size and maximum number of timing functions
// Set to zero to disable periodic live host and container measurements.
const RESOURCE_SAMPLE_MS = "monitoring.resource_sample_ms"
const CONTAINER_READ_LIMIT = "monitoring.container_reads_per_sample"

const TIMING_WINDOW_SIZE = "monitoring.timing_window_size"
const MAX_TIMING_FUNCTIONS = "monitoring.max_timing_functions"

// enable metrics system
const METRICS_ENABLED = "metrics.enabled"

// Port used by Prometheus server
const METRICS_PROMETHEUS_PORT = "metrics.prometheus.port"

// Prometheus IP address / hostname
const METRICS_PROMETHEUS_HOST = "metrics.prometheus.host"

// Port used by optional Prometheus Pushgateway
const METRICS_PROMETHEUS_PUSHGATEWAY_PORT = "metrics.prometheus.pushgateway.port"

// Prometheus optional Pushgateway IP address / hostname
const METRICS_PROMETHEUS_PUSHGATEWAY_HOST = "metrics.prometheus.pushgateway.host"

// Interval (in seconds) for metrics retriever
const METRICS_RETRIEVER_INTERVAL = "metrics.retriever.interval"

// Filename to dump retrieved metrics as JSON
const METRICS_DUMP_JSON_FILE = "metrics.dump.json.file"

// Filename to load metrics from JSON
const METRICS_LOAD_JSON_FILE = "metrics.load.json.file"

// Enables per-invocation Docker resource profiling.
//
// Profiling is disabled by default because every profiled invocation requires
// two Docker statistics reads.
const FUNCTION_PROFILING_ENABLED = "profiling.enabled"

// Enables append-only JSON Lines export for per-invocation profiling samples.
const FUNCTION_PROFILING_EXPORT_ENABLED = "profiling.export.enabled"

// Output path for the versioned profiling JSONL dataset.
const FUNCTION_PROFILING_EXPORT_PATH = "profiling.export.path"

// Enables optional Kepler-based energy profiling.
//
// Kepler metrics are observability data by default. They become the MAB reward
// only when mab.reward.mode is set to kepler_energy, which selects
// RewardModeKeplerEnergy; in every other mode they do not influence arm
// selection nor the contextual features.
const FUNCTION_PROFILING_KEPLER_ENABLED = "profiling.kepler.enabled"

// Prometheus exposition endpoint exported by the node-local Kepler instance.
const FUNCTION_PROFILING_KEPLER_URL = "profiling.kepler.url"

// HTTP timeout used when reading the Kepler metrics endpoint.
const FUNCTION_PROFILING_KEPLER_TIMEOUT_MS = "profiling.kepler.timeout_ms"

// FUNCTION_PROFILING_KEPLER_POLL_INTERVAL_MS controls how often Serverledge
// polls Kepler while waiting for the exporter to account for a completed
// invocation.
const FUNCTION_PROFILING_KEPLER_POLL_INTERVAL_MS = "profiling.kepler.poll_interval_ms"

// FUNCTION_PROFILING_KEPLER_REFRESH_TIMEOUT_MS is the maximum amount of time
// Serverledge waits for the cumulative Kepler counter of a container to advance
// after an invocation has completed.
const FUNCTION_PROFILING_KEPLER_REFRESH_TIMEOUT_MS = "profiling.kepler.refresh_timeout_ms"

// Scheduling policy to use
// Possible values: "qosaware", "default", "cloudonly"
const SCHEDULING_POLICY = "scheduler.policy"

// If "edgeonly" policy is set, tries to execute the offloadable functions locally in the case
// where all neighbors won't support the function's runtime architecture
const SCHEDULING_FALLBACK_LOCAL = "scheduler.fallback.local"

// Capacity of the queue (possibly) used by the scheduler
const SCHEDULER_QUEUE_CAPACITY = "scheduler.queue.capacity"

// Enables tracing
const TRACING_ENABLED = "tracing.enabled"

// Custom output file for traces
const TRACING_OUTFILE = "tracing.outfile"

const WORKFLOW_ALWAYS_SAVE_PROGRESS = "workflow.always_save_progress"

// Workflow offloading policy to use
// Possible values: "disable", "ilp"
const WORKFLOW_OFFLOADING_POLICY = "workflow.offloading.policy"

// Port used by ILP Offloading Policy for solving the ILP formulation
const WORKFLOW_OFFLOADING_POLICY_OPTIMIZER_PORT = "workflow.offloading.policy.optimizer.port"

// IP address / hostname used by ILP Offloading Policy for solving the ILP formulation
const WORKFLOW_OFFLOADING_POLICY_OPTIMIZER_HOST = "workflow.offloading.policy.optimizer.host"

// Number of times a scheduling plan can be reused before being re-computed
const WORKFLOW_OFFLOADING_POLICY_ILP_PLACEMENT_TTL = "workflow.offloading.policy.ilp.placement.ttl"

// Monetary computation cost per region (Map: string -> float)
const WORKFLOW_OFFLOADING_POLICY_REGION_COST = "workflow.offloading.policy.region.cost"

// Weight of objective terms in the ILP offloading policy
const WORKFLOW_OFFLOADING_POLICY_ILP_OBJ_WEIGHT_VIOLATIONS = "workflow.offloading.policy.ilp.obj.violations"
const WORKFLOW_OFFLOADING_POLICY_ILP_OBJ_WEIGHT_DATA_TRANSFERS = "workflow.offloading.policy.ilp.obj.data"
const WORKFLOW_OFFLOADING_POLICY_ILP_OBJ_WEIGHT_COST = "workflow.offloading.policy.ilp.obj.cost"
const WORKFLOW_OFFLOADING_POLICY_ILP_OBJ_WEIGHT_RECLAIMED_MEMORY = "workflow.offloading.policy.ilp.obj.reclaimed"

// Estimated bandwidth between the current node and the data store
const WORKFLOW_OFFLOADING_POLICY_NODE_TO_DATA_STORE_BANDWIDTH = "workflow.offloading.policy.node2datastore.bandwidth"

// Estimated bandwidth between cloud nodes and the data store
const WORKFLOW_OFFLOADING_POLICY_CLOUD_TO_DATA_STORE_BANDWIDTH = "workflow.offloading.policy.cloud2datastore.bandwidth"

// Utilization threshold for the threshold-based offloading policy
const WORKFLOW_THRESHOLD_BASED_POLICY_THRESHOLD = "workflow.offloading.policy.threshold"

// Max number of tasks offloaded at once in the threshold-based offloading policy
const WORKFLOW_THRESHOLD_BASED_POLICY_MAX_OFFLOADED = "workflow.offloading.policy.threshold.offloaded.max"

// For profiling: save function input to file
const WORKFLOW_SAVE_FUNCTION_INPUT_TO_FILE = "workflow.profiling.saveinput"

const LOAD_BALANCER_POLICY = "loadbalancer.policy"
const LOAD_BALANCER_TARGET_UPDATE_INTERVAL = "loadbalancer.targets.interval"

// Worker node power consumption metering/estimation settings.
const POWER_ENABLED = "power.enabled"
const POWER_METHOD = "power.method"                   // ccf (default) | auto | rapl | specpower | nonlinear | linear | resource
const POWER_FALLBACK_METHOD = "power.fallback_method" // used by auto when RAPL is unavailable (default: ccf)
const POWER_PROFILE = "power.profile"                 // gcp:n2, gcp:n2-ice-lake, gcp:n2-standard-4, custom
const POWER_RAPL_PATH = "power.rapl_path"             // Linux sysfs RAPL domain directory
const POWER_SAMPLE_MS = "power.sample_ms"             // fallback sampler interval when resource_sample_ms == 0
const POWER_PUE = "power.pue"                         // datacenter PUE multiplier (default: 1.0)
const POWER_IDLE_WATTS = "power.idle_watts"
const POWER_BUSY_WATTS = "power.busy_watts"
const POWER_EXPONENT_R = "power.exponent_r"
const POWER_BASE_WATTS = "power.base_watts"
const POWER_CPU_WATTS_PER_UTIL = "power.cpu_watts_per_util"
const POWER_MEM_WATTS_PER_GB = "power.mem_watts_per_gb"
const POWER_DISK_WATTS_PER_MBPS = "power.disk_watts_per_mbps"
const POWER_VCPUS = "power.vcpus"
