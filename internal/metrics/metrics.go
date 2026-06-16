package metrics

import (
	"net/http"
	"strconv"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
	// NodeRole indicates the current state/role of the Raft node (0=Follower, 1=Candidate, 2=Leader)
	NodeRole = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "raft_node_role",
		Help: "Current Raft state/role of the node (0=Follower, 1=Candidate, 2=Leader)",
	})

	// CurrentTerm exposes the active consensus term
	CurrentTerm = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "raft_current_term",
		Help: "Current consensus term of the Raft node",
	})

	// CommitIndex tracks the committed log index
	CommitIndex = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "raft_commit_index",
		Help: "Index of highest log entry known to be committed",
	})

	// LastApplied tracks the index applied to the state machine
	LastApplied = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "raft_last_applied",
		Help: "Index of highest log entry applied to the state machine",
	})

	// ProposalsCounter counts total client write proposals received
	ProposalsCounter = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "raft_proposals_total",
		Help: "Total number of client write proposals proposed to Raft",
	})

	// RequestLatency tracks gRPC RPC call latency
	RequestLatency = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "raft_grpc_latency_seconds",
		Help:    "Latency of inter-node and client gRPC requests in seconds",
		Buckets: prometheus.DefBuckets,
	}, []string{"method", "status"})
)

func init() {
	prometheus.MustRegister(NodeRole)
	prometheus.MustRegister(CurrentTerm)
	prometheus.MustRegister(CommitIndex)
	prometheus.MustRegister(LastApplied)
	prometheus.MustRegister(ProposalsCounter)
	prometheus.MustRegister(RequestLatency)
}

// StartMetricsServer runs a background HTTP server on the specified port to expose Prometheus metrics.
func StartMetricsServer(port int) {
	http.Handle("/metrics", promhttp.Handler())
	addr := ":" + strconv.Itoa(port)
	go func() {
		_ = http.ListenAndServe(addr, nil)
	}()
}
