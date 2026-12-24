/*
Copyright 2026 The Kubeflow Authors.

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

package controller

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	apiruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/events"
	"k8s.io/klog/v2/ktesting"
	clocktesting "k8s.io/utils/clock/testing"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	jobsetconsts "sigs.k8s.io/jobset/pkg/constants"

	trainer "github.com/kubeflow/trainer/v2/pkg/apis/trainer/v1alpha1"
	"github.com/kubeflow/trainer/v2/pkg/constants"
	jobruntimes "github.com/kubeflow/trainer/v2/pkg/runtime"
	utiltesting "github.com/kubeflow/trainer/v2/pkg/util/testing"
)

var (
	suspendedCond = metav1.Condition{
		Type:    trainer.TrainJobSuspended,
		Status:  metav1.ConditionTrue,
		Reason:  trainer.TrainJobSuspendedReason,
		Message: constants.TrainJobSuspendedMessage,
	}
	resumedCond = metav1.Condition{
		Type:    trainer.TrainJobSuspended,
		Status:  metav1.ConditionFalse,
		Reason:  trainer.TrainJobResumedReason,
		Message: constants.TrainJobResumedMessage,
	}
	completeCond = metav1.Condition{
		Type:    trainer.TrainJobComplete,
		Status:  metav1.ConditionTrue,
		Reason:  jobsetconsts.AllJobsCompletedReason,
		Message: jobsetconsts.AllJobsCompletedMessage,
	}
	failedCond = metav1.Condition{
		Type:    trainer.TrainJobFailed,
		Status:  metav1.ConditionTrue,
		Reason:  jobsetconsts.FailedJobsReason,
		Message: jobsetconsts.FailedJobsMessage,
	}
	deadlineExceededCond = metav1.Condition{
		Type:    trainer.TrainJobFailed,
		Status:  metav1.ConditionTrue,
		Reason:  trainer.TrainJobDeadlineExceededReason,
		Message: constants.TrainJobDeadlineExceededMessage,
	}
)

func TestConditionTransitionEvents(t *testing.T) {
	cases := map[string]struct {
		prev []metav1.Condition
		cur  []metav1.Condition
		want []conditionTransitionEvent
	}{
		"no conditions yield no Event": {},
		"condition added as True yields a Normal Event": {
			cur: []metav1.Condition{suspendedCond},
			want: []conditionTransitionEvent{{
				eventType: corev1.EventTypeNormal,
				reason:    trainer.TrainJobSuspendedReason,
				note:      constants.TrainJobSuspendedMessage,
			}},
		},
		"condition changed from True to False yields a Normal Event": {
			prev: []metav1.Condition{suspendedCond},
			cur:  []metav1.Condition{resumedCond},
			want: []conditionTransitionEvent{{
				eventType: corev1.EventTypeNormal,
				reason:    trainer.TrainJobResumedReason,
				note:      constants.TrainJobResumedMessage,
			}},
		},
		"condition changed from False to True yields a Normal Event": {
			prev: []metav1.Condition{resumedCond},
			cur:  []metav1.Condition{suspendedCond},
			want: []conditionTransitionEvent{{
				eventType: corev1.EventTypeNormal,
				reason:    trainer.TrainJobSuspendedReason,
				note:      constants.TrainJobSuspendedMessage,
			}},
		},
		"Complete condition added as True yields a Normal Event with the condition reason": {
			prev: []metav1.Condition{resumedCond},
			cur:  []metav1.Condition{resumedCond, completeCond},
			want: []conditionTransitionEvent{{
				eventType: corev1.EventTypeNormal,
				reason:    jobsetconsts.AllJobsCompletedReason,
				note:      jobsetconsts.AllJobsCompletedMessage,
			}},
		},
		"Failed condition added as True yields a Warning Event with the condition reason and message": {
			cur: []metav1.Condition{failedCond},
			want: []conditionTransitionEvent{{
				eventType: corev1.EventTypeWarning,
				reason:    jobsetconsts.FailedJobsReason,
				note:      jobsetconsts.FailedJobsMessage,
			}},
		},
		"Failed condition for an exceeded deadline yields a DeadlineExceeded Warning Event": {
			cur: []metav1.Condition{deadlineExceededCond},
			want: []conditionTransitionEvent{{
				eventType: corev1.EventTypeWarning,
				reason:    trainer.TrainJobDeadlineExceededReason,
				note:      constants.TrainJobDeadlineExceededMessage,
			}},
		},
		"unchanged conditions yield no Event": {
			prev: []metav1.Condition{resumedCond, completeCond},
			cur:  []metav1.Condition{resumedCond, completeCond},
		},
		"condition added as False yields no Event": {
			cur: []metav1.Condition{resumedCond},
		},
		"reason and message changed without a status change yield no Event": {
			prev: []metav1.Condition{failedCond},
			cur:  []metav1.Condition{deadlineExceededCond},
		},
		"removed condition yields no Event": {
			prev: []metav1.Condition{suspendedCond},
		},
		"condition changed from True to False without the Resumed reason yields no Event": {
			prev: []metav1.Condition{completeCond},
			cur: []metav1.Condition{{
				Type:   trainer.TrainJobComplete,
				Status: metav1.ConditionFalse,
				Reason: jobsetconsts.AllJobsCompletedReason,
			}},
		},
		"condition of another type becoming True yields no Event": {
			cur: []metav1.Condition{{
				Type:   "RuntimeResourcesReady",
				Status: metav1.ConditionTrue,
				Reason: "RuntimeResourcesCreated",
			}},
		},
		"Suspended condition changed from Unknown to False with the Resumed reason yields no Event": {
			prev: []metav1.Condition{{
				Type:   trainer.TrainJobSuspended,
				Status: metav1.ConditionUnknown,
				Reason: trainer.TrainJobSuspendedReason,
			}},
			cur: []metav1.Condition{resumedCond},
		},
		"several transitions yield one Event each, in the order of the conditions": {
			prev: []metav1.Condition{suspendedCond},
			cur:  []metav1.Condition{resumedCond, failedCond},
			want: []conditionTransitionEvent{
				{
					eventType: corev1.EventTypeNormal,
					reason:    trainer.TrainJobResumedReason,
					note:      constants.TrainJobResumedMessage,
				},
				{
					eventType: corev1.EventTypeWarning,
					reason:    jobsetconsts.FailedJobsReason,
					note:      jobsetconsts.FailedJobsMessage,
				},
			},
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			got := conditionTransitionEvents(tc.prev, tc.cur)
			if diff := cmp.Diff(tc.want, got, cmp.AllowUnexported(conditionTransitionEvent{})); len(diff) != 0 {
				t.Errorf("Unexpected Events (-want, +got): \n%s", diff)
			}
		})
	}
}

func TestTruncateEventNote(t *testing.T) {
	cases := map[string]struct {
		note string
		want string
	}{
		"short note is unchanged": {
			note: "jobset failed",
			want: "jobset failed",
		},
		"note of the maximum length is unchanged": {
			note: strings.Repeat("a", maxEventNoteLength),
			want: strings.Repeat("a", maxEventNoteLength),
		},
		"longer note is truncated to the maximum length": {
			note: strings.Repeat("a", maxEventNoteLength+1),
			want: strings.Repeat("a", maxEventNoteLength-4) + " ...",
		},
		"truncation does not split a multi-byte character": {
			// "é" is two bytes, so the cut at maxEventNoteLength-4 falls inside the last one kept.
			note: "a" + strings.Repeat("é", maxEventNoteLength),
			want: "a" + strings.Repeat("é", (maxEventNoteLength-5)/2) + " ...",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			got := truncateEventNote(tc.note)
			if diff := cmp.Diff(tc.want, got); len(diff) != 0 {
				t.Errorf("Unexpected note (-want, +got): \n%s", diff)
			}
			if len(got) > maxEventNoteLength {
				t.Errorf("Note length %d exceeds the maximum %d", len(got), maxEventNoteLength)
			}
			if !utf8.ValidString(got) {
				t.Errorf("Note is not valid UTF-8: %q", got)
			}
		})
	}
}

func TestRecordConditionTransitions(t *testing.T) {
	trainJob := utiltesting.MakeTrainJobWrapper(metav1.NamespaceDefault, "test-trainjob").
		Conditions(resumedCond, failedCond).
		Obj()
	recorder := events.NewFakeRecorder(10)
	r := &TrainJobReconciler{recorder: recorder}

	r.recordConditionTransitions(trainJob, []metav1.Condition{suspendedCond})

	want := []string{
		"Normal Resumed " + constants.TrainJobResumedMessage,
		"Warning FailedJobs " + jobsetconsts.FailedJobsMessage,
	}
	if diff := cmp.Diff(want, drainEvents(recorder)); len(diff) != 0 {
		t.Errorf("Unexpected Events (-want, +got): \n%s", diff)
	}
}

// TestReconcileConditionTransitionEvents covers the Events recorded by Reconcile. Each
// case reconciles the TrainJob twice: the first reconciliation records the Events of the
// transition, and the second, which observes no new transition, must record none.
func TestReconcileConditionTransitionEvents(t *testing.T) {
	errStatusPatch := errors.New("status patch failed")
	errStatusConflict := apierrors.NewConflict(trainer.Resource("trainjobs"), "test-trainjob", errors.New("the object has been modified"))

	cases := map[string]struct {
		trainJob *trainer.TrainJob
		// runtimeConditions are the conditions the runtime adds to the TrainJob status.
		runtimeConditions []metav1.Condition
		statusPatchErr    error

		wantEvents []string
		wantErr    error
	}{
		"TrainJob created suspended records a Suspended Event": {
			trainJob: utiltesting.MakeTrainJobWrapper(metav1.NamespaceDefault, "test-trainjob").
				Suspend(true).
				Obj(),
			wantEvents: []string{"Normal Suspended " + constants.TrainJobSuspendedMessage},
		},
		"TrainJob resumed records a Resumed Event": {
			trainJob: utiltesting.MakeTrainJobWrapper(metav1.NamespaceDefault, "test-trainjob").
				Suspend(false).
				Conditions(suspendedCond).
				Obj(),
			wantEvents: []string{"Normal Resumed " + constants.TrainJobResumedMessage},
		},
		"TrainJob completed records a Normal Event": {
			trainJob: utiltesting.MakeTrainJobWrapper(metav1.NamespaceDefault, "test-trainjob").
				Conditions(resumedCond).
				Obj(),
			runtimeConditions: []metav1.Condition{completeCond},
			wantEvents:        []string{"Normal AllJobsCompleted " + jobsetconsts.AllJobsCompletedMessage},
		},
		"TrainJob failed records a Warning Event": {
			trainJob:          utiltesting.MakeTrainJobWrapper(metav1.NamespaceDefault, "test-trainjob").Obj(),
			runtimeConditions: []metav1.Condition{failedCond},
			wantEvents:        []string{"Warning FailedJobs " + jobsetconsts.FailedJobsMessage},
		},
		"running TrainJob without conditions records no Event": {
			trainJob: utiltesting.MakeTrainJobWrapper(metav1.NamespaceDefault, "test-trainjob").Obj(),
		},
		"finished TrainJob records no Event again": {
			trainJob: utiltesting.MakeTrainJobWrapper(metav1.NamespaceDefault, "test-trainjob").
				Conditions(resumedCond, completeCond).
				Obj(),
			runtimeConditions: []metav1.Condition{completeCond},
		},
		"failed status update records no Event": {
			trainJob: utiltesting.MakeTrainJobWrapper(metav1.NamespaceDefault, "test-trainjob").
				Suspend(true).
				Obj(),
			statusPatchErr: errStatusPatch,
			wantErr:        errStatusPatch,
		},
		"conflicting status update of a stale TrainJob records no Event": {
			trainJob: utiltesting.MakeTrainJobWrapper(metav1.NamespaceDefault, "test-trainjob").
				Suspend(true).
				Obj(),
			statusPatchErr: errStatusConflict,
			wantErr:        errStatusConflict,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, ctx := ktesting.NewTestContext(t)
			ctx, cancel := context.WithCancel(ctx)
			t.Cleanup(cancel)

			cli := utiltesting.NewClientBuilder().
				WithObjects(tc.trainJob).
				WithStatusSubresource(tc.trainJob).
				WithInterceptorFuncs(interceptor.Funcs{
					SubResourcePatch: func(ctx context.Context, c client.Client, subResourceName string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
						if tc.statusPatchErr != nil {
							return tc.statusPatchErr
						}
						return c.SubResource(subResourceName).Patch(ctx, obj, patch, opts...)
					},
				}).
				Build()
			recorder := events.NewFakeRecorder(10)
			r := &TrainJobReconciler{
				client:   cli,
				recorder: recorder,
				clock:    clocktesting.NewFakePassiveClock(time.Now()),
				runtimes: map[string]jobruntimes.Runtime{
					jobruntimes.RuntimeRefToRuntimeRegistryKey(tc.trainJob.Spec.RuntimeRef): &fakeStatusRuntime{
						conditions: tc.runtimeConditions,
					},
				},
			}
			req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(tc.trainJob)}

			_, err := r.Reconcile(ctx, req)
			if diff := cmp.Diff(tc.wantErr, err, cmpopts.EquateErrors()); len(diff) != 0 {
				t.Errorf("Unexpected error (-want, +got): %s", diff)
			}
			if diff := cmp.Diff(tc.wantEvents, drainEvents(recorder)); len(diff) != 0 {
				t.Errorf("Unexpected Events (-want, +got): \n%s", diff)
			}

			_, err = r.Reconcile(ctx, req)
			if diff := cmp.Diff(tc.wantErr, err, cmpopts.EquateErrors()); len(diff) != 0 {
				t.Errorf("Unexpected error on the second reconciliation (-want, +got): %s", diff)
			}
			if got := drainEvents(recorder); len(got) != 0 {
				t.Errorf("Expected no Event on the reconciliation without a transition, got: %v", got)
			}
		})
	}
}

// fakeStatusRuntime is a minimal jobruntimes.Runtime stub that materializes no object and
// reports the TrainJob status with the given conditions set.
type fakeStatusRuntime struct {
	// Embedded so only the methods Reconcile calls are implemented; any other call panics.
	jobruntimes.Runtime

	conditions []metav1.Condition
}

func (f *fakeStatusRuntime) NewObjects(context.Context, *trainer.TrainJob) ([]apiruntime.ApplyConfiguration, error) {
	return nil, nil
}

func (f *fakeStatusRuntime) DeleteObjects(context.Context, *trainer.TrainJob) ([]client.Object, error) {
	return nil, nil
}

func (f *fakeStatusRuntime) TrainJobStatus(_ context.Context, trainJob *trainer.TrainJob) (*trainer.TrainJobStatus, error) {
	status := trainJob.Status.DeepCopy()
	for _, cond := range f.conditions {
		meta.SetStatusCondition(&status.Conditions, cond)
	}
	return status, nil
}

// drainEvents returns the Events recorded so far by the fake recorder.
func drainEvents(recorder *events.FakeRecorder) []string {
	var got []string
	for {
		select {
		case e := <-recorder.Events:
			got = append(got, e)
		default:
			return got
		}
	}
}
