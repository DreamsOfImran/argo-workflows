package metrics

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"

	"go.opentelemetry.io/otel/metric"
	"k8s.io/client-go/tools/cache"

	"github.com/argoproj/argo-workflows/v4/util/telemetry"
)

// Act as the metrics provider for client-go's informers. Only informers built
// with a reserved name (cache.NewInformerName) publish metrics, under that name.
var _ cache.InformerMetricsProvider = &Metrics{}

// NOTE: like work_queue.go, this implements client-go interfaces with fixed
// method signatures, so the metrics capture the informer's identity and call
// the type-safe helpers.

func addInformerMetrics(_ context.Context, m *Metrics) error {
	for _, inst := range []telemetry.BuiltinInstrument{
		telemetry.InstrumentInformerQueuedItems,
		telemetry.InstrumentInformerProcessingLatency,
	} {
		if err := m.CreateBuiltinInstrument(inst); err != nil {
			return err
		}
	}
	queued := m.GetInstrument(telemetry.InstrumentInformerQueuedItems.Name())
	return queued.RegisterCallback(m.Metrics, m.informerQueues.observe(m.ObserveInformerQueuedItems))
}

// informerQueues holds the latest depth of each informer's queue, for the
// informer_queued_items gauge to observe.
type informerQueues struct {
	mu     sync.Mutex
	queues []*informerQueuedItems
}

// informerQueuedItems is the queued items metric of one informer.
type informerQueuedItems struct {
	id    cache.InformerNameAndResource
	depth atomic.Int64
}

func (q *informerQueuedItems) Set(val float64) {
	if q.id.Reserved() {
		q.depth.Store(int64(val))
	}
}

func (qs *informerQueues) add(id cache.InformerNameAndResource) *informerQueuedItems {
	q := &informerQueuedItems{id: id}
	qs.mu.Lock()
	defer qs.mu.Unlock()
	qs.queues = append(qs.queues, q)
	return q
}

// observe returns the gauge's callback. It drops the queues of informers
// whose names were released, so a stopped informer's series disappears.
func (qs *informerQueues) observe(observe func(context.Context, metric.Observer, int64, string)) metric.Callback {
	return func(ctx context.Context, o metric.Observer) error {
		qs.mu.Lock()
		defer qs.mu.Unlock()
		qs.queues = slices.DeleteFunc(qs.queues, func(q *informerQueuedItems) bool { return !q.id.Reserved() })
		for _, q := range qs.queues {
			observe(ctx, o, q.depth.Load(), q.id.Name())
		}
		return nil
	}
}

// informerProcessingLatency is the processing latency metric of one informer.
type informerProcessingLatency struct {
	id     cache.InformerNameAndResource
	record func(ctx context.Context, val float64, informerName string)
}

func (l informerProcessingLatency) Observe(val float64) {
	if l.id.Reserved() {
		l.record(context.Background(), val, l.id.Name())
	}
}

// NewQueuedItemMetric returns the informer_queued_items gauge of the informer id.
func (m *Metrics) NewQueuedItemMetric(id cache.InformerNameAndResource) cache.GaugeMetric {
	return m.informerQueues.add(id)
}

// NewProcessingLatencyMetric returns the informer_processing_latency histogram
// of the informer id.
func (m *Metrics) NewProcessingLatencyMetric(id cache.InformerNameAndResource) cache.HistogramMetric {
	return informerProcessingLatency{id: id, record: m.RecordInformerProcessingLatency}
}

// NewStoreResourceVersionMetric publishes nothing. The store's resource
// version follows lists and bookmarks only with client-go's beta AtomicFIFO
// feature gate on; without it, it is just the last object written.
func (m *Metrics) NewStoreResourceVersionMetric(cache.InformerNameAndResource) cache.GaugeMetric {
	return noopGauge{}
}

type noopGauge struct{}

func (noopGauge) Set(float64) {}
