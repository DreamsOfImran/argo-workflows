package informer

import (
	"context"
	"sync"

	"k8s.io/client-go/tools/cache"

	"github.com/argoproj/argo-workflows/v4/util/logging"
)

// The names of the workflow controller's informers. client-go's informer
// metrics carry them as the informer_name attribute, and client-go refuses a
// name that is already reserved in the process, so each must be unique.
const (
	NameArtifactGCTasks          = "artifact_gc_tasks"
	NameClusterWorkflowTemplates = "cluster_workflow_templates"
	NameConfigMaps               = "config_maps"
	NameControllerConfigMap      = "controller_config_map"
	NameCronControllerWorkflows  = "cron_controller_workflows"
	NameCronWorkflows            = "cron_workflows"
	NameNamespaces               = "namespaces"
	NamePods                     = "pods"
	NamePoolDeployments          = "pool_deployments"
	NamePoolPods                 = "pool_pods"
	NamePooledTaskSets           = "pooled_task_sets"
	NameSemaphoreConfigMaps      = "semaphore_config_maps"
	NameWorkflowActions          = "workflow_actions"
	NameWorkflowTaskResults      = "workflow_task_results"
	NameWorkflowTaskSets         = "workflow_task_sets"
	NameWorkflowTemplates        = "workflow_templates"
	NameWorkflows                = "workflows"
)

// Names reserves the client-go informer names (cache.NewInformerName) that
// one run of a controller uses. An informer publishes client-go's informer
// metrics only if it was built with a reserved name. Release gives them all
// back when the run ends, so that a later run in the same process, as after
// regaining leadership, can reserve them again.
//
// A nil *Names reserves nothing, so informers built without one publish no
// metrics. Tests that build several controllers in one process rely on this.
type Names struct {
	mu    sync.Mutex
	names []*cache.InformerName
}

// Reserve reserves name and returns it, for an informer's options or factory.
// If client-go refuses it, because it is empty or already reserved in this
// process, Reserve logs why and returns nil: the informer works as before,
// without metrics.
func (n *Names) Reserve(ctx context.Context, name string) *cache.InformerName {
	if n == nil {
		return nil
	}
	reserved, err := cache.NewInformerName(name)
	if err != nil {
		logging.RequireLoggerFromContext(ctx).WithError(err).WithField("informer", name).
			Warn(ctx, "Couldn't reserve the informer's name: it publishes no informer metrics")
		return nil
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	n.names = append(n.names, reserved)
	return reserved
}

// Release releases every name Reserve returned. The informers built with
// them stop updating their metrics.
func (n *Names) Release() {
	if n == nil {
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, name := range n.names {
		name.Release()
	}
	n.names = nil
}
