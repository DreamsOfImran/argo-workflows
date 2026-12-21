package informer

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/argoproj/argo-workflows/v4/util/logging"
)

// TestControllerInformerNames checks that the workflow controller's informer
// names can all be reserved together, as client-go refuses a duplicate, and
// reserved again once released, as on regaining leadership.
func TestControllerInformerNames(t *testing.T) {
	ctx := logging.TestContext(t.Context())
	all := []string{
		NameArtifactGCTasks,
		NameClusterWorkflowTemplates,
		NameConfigMaps,
		NameControllerConfigMap,
		NameCronControllerWorkflows,
		NameCronWorkflows,
		NameNamespaces,
		NamePods,
		NamePoolDeployments,
		NamePoolPods,
		NamePooledTaskSets,
		NameSemaphoreConfigMaps,
		NameWorkflowActions,
		NameWorkflowTaskResults,
		NameWorkflowTaskSets,
		NameWorkflowTemplates,
		NameWorkflows,
	}
	for range 2 {
		names := &Names{}
		for _, name := range all {
			reserved := names.Reserve(ctx, name)
			require.NotNil(t, reserved, name)
			assert.Equal(t, name, reserved.Name())
		}
		names.Release()
	}
}

func TestNamesReserve(t *testing.T) {
	ctx := logging.TestContext(t.Context())
	names := &Names{}
	defer names.Release()

	first := names.Reserve(ctx, "test_names_reserve")
	require.NotNil(t, first)
	assert.Nil(t, names.Reserve(ctx, "test_names_reserve"), "a duplicate is refused")
	assert.Nil(t, (&Names{}).Reserve(ctx, "test_names_reserve"), "even from other Names")
	assert.Nil(t, names.Reserve(ctx, ""), "an empty name is refused")

	names.Release()
	assert.False(t, first.WithResource(podsGVR).Reserved(), "a released name publishes nothing")
	assert.NotNil(t, names.Reserve(ctx, "test_names_reserve"), "a released name can be reserved again")
}

func TestNilNames(t *testing.T) {
	ctx := logging.TestContext(t.Context())
	var names *Names
	assert.Nil(t, names.Reserve(ctx, "test_nil_names"))
	names.Release()
	reserved := (&Names{}).Reserve(ctx, "test_nil_names")
	require.NotNil(t, reserved, "a nil Names reserves nothing")
	reserved.Release()
}
