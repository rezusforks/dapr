/*
Copyright 2026 The Dapr Authors
Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at
    http://www.apache.org/licenses/LICENSE-2.0
Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package activity

import (
	"testing"

	"github.com/stretchr/testify/assert"
<<<<<<< HEAD
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	workflowacl "github.com/dapr/dapr/pkg/acl/workflow"
	actorapi "github.com/dapr/dapr/pkg/actors/api"
	"github.com/dapr/durabletask-go/api/protos"
)

// The result of an Execute is delivered to the app named by
// Router.SourceAppID. A caller from another app may only name itself; the
// local app (and a call with no caller identity) is not bound.
func Test_handleInvoke_resultDestinationBoundToCaller(t *testing.T) {
	t.Parallel()
=======
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	workflowacl "github.com/dapr/dapr/pkg/acl/workflow"
	internalsv1pb "github.com/dapr/dapr/pkg/proto/internals/v1"
	"github.com/dapr/durabletask-go/api/protos"
)

func Test_checkResultDestination(t *testing.T) {
	a := &activity{factory: &factory{appID: "testapp"}, actorID: "wf::3::0"}
>>>>>>> upstream/release-1.18

	tests := map[string]struct {
		caller  string
		source  *string
		expCode codes.Code
	}{
		"other app naming itself is allowed":       {caller: "other", source: new("other"), expCode: codes.OK},
		"other app naming this app is denied":      {caller: "other", source: new("testapp"), expCode: codes.PermissionDenied},
		"other app naming a third app is denied":   {caller: "other", source: new("victim"), expCode: codes.PermissionDenied},
		"other app without a router is denied":     {caller: "other", source: nil, expCode: codes.PermissionDenied},
		"this app naming another app is allowed":   {caller: "testapp", source: new("victim"), expCode: codes.OK},
		"no caller identity naming another app ok": {caller: "", source: new("victim"), expCode: codes.OK},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
<<<<<<< HEAD
			t.Parallel()
			h := newDriveHarness(t)
			a := h.fact.GetOrCreate("wf::3::0").(*activity)

			invocation := testInvocation()
			if tc.source != nil {
				invocation.HistoryEvent.Router = &protos.TaskRouter{SourceAppID: *tc.source}
			}
			data, err := proto.Marshal(invocation)
			require.NoError(t, err)

			req := newInvokeReq(nil).WithActor(h.fact.actorType, a.actorID).WithData(data)
			workflowacl.SetCallerIdentity(req, tc.caller, "default")

			_, err = a.handleInvoke(t.Context(), req)
			assert.Equal(t, tc.expCode, status.Code(err), "%v", err)
			if tc.expCode == codes.OK {
				assert.Len(t, h.sched.snapshotCreates(), 1, "an allowed Execute arms the run-activity reminder")
			} else {
				require.ErrorContains(t, err, "does not match caller app 'other'")
				assert.Empty(t, h.sched.snapshotCreates(), "a denied Execute must not arm the run-activity reminder")
			}
		})
	}
}

// A run-activity reminder forwarded by another app never passed Execute, so
// it is dropped before its invocation is read. Reminders from this app (or
// with no creator, as synthesised by the local drive) are executed.
func Test_handleReminder_dropsOtherAppsReminder(t *testing.T) {
	t.Parallel()

	h := newDriveHarness(t)
	a := h.fact.GetOrCreate("wf::3::0").(*activity)
	garbage, err := anypb.New(&protos.TaskRouter{SourceAppID: "x"})
	require.NoError(t, err)

	for _, source := range []string{"", "testapp"} {
		err = a.handleReminder(t.Context(), &actorapi.Reminder{Name: activityReminderName, Data: garbage, SourceAppID: source})
		require.ErrorContains(t, err, "failed to decode activity reminder", "source %q must reach the invocation", source)
	}
	require.NoError(t, a.handleReminder(t.Context(), &actorapi.Reminder{Name: activityReminderName, Data: garbage, SourceAppID: "other"}))
}
=======
			invocation := &protos.ActivityInvocation{HistoryEvent: new(protos.HistoryEvent)}
			if tc.source != nil {
				invocation.HistoryEvent.Router = &protos.TaskRouter{SourceAppID: *tc.source}
			}

			req := internalsv1pb.NewInternalInvokeRequest("Execute")
			if tc.caller != "" {
				workflowacl.SetCallerIdentity(req, tc.caller, "default")
			}

			err := a.checkResultDestination(invocation, req.GetMetadata())
			assert.Equal(t, tc.expCode, status.Code(err), "%v", err)
		})
	}
}
>>>>>>> upstream/release-1.18
