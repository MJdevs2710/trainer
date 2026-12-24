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
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"
	jobsetconsts "sigs.k8s.io/jobset/pkg/constants"

	trainer "github.com/kubeflow/trainer/v2/pkg/apis/trainer/v1alpha1"
	"github.com/kubeflow/trainer/v2/pkg/constants"
	testingutil "github.com/kubeflow/trainer/v2/pkg/util/testing"
	"github.com/kubeflow/trainer/v2/test/integration/framework"
	"github.com/kubeflow/trainer/v2/test/util"
)

// trainJobEvent is the part of a recorded Event the lifecycle Events tests assert on.
// Count is the number of times the Event was recorded: an Event recorded again is
// aggregated into an Event series rather than created anew.
type trainJobEvent struct {
	Type   string
	Reason string
	Note   string
	Count  int32
}

var _ = ginkgo.Describe("TrainJob controller lifecycle Events", ginkgo.Ordered, func() {
	var (
		ns              *corev1.Namespace
		trainingRuntime *trainer.TrainingRuntime
		trainJob        *trainer.TrainJob
		trainJobKey     client.ObjectKey
	)

	ginkgo.BeforeAll(func() {
		fwk = &framework.Framework{}
		cfg = fwk.Init()
		ctx, k8sClient = fwk.RunManager(cfg, true)
	})
	ginkgo.AfterAll(func() {
		fwk.Teardown()
	})

	ginkgo.BeforeEach(func() {
		ns = &corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				GenerateName: "trainjob-events-",
			},
		}
		gomega.Expect(k8sClient.Create(ctx, ns)).To(gomega.Succeed())

		trainingRuntime = testingutil.MakeTrainingRuntimeWrapper(ns.Name, "alpha").Obj()
		gomega.Expect(k8sClient.Create(ctx, trainingRuntime)).To(gomega.Succeed())
		trainJob = testingutil.MakeTrainJobWrapper(ns.Name, "alpha").
			RuntimeRef(trainer.GroupVersion.WithKind(trainer.TrainingRuntimeKind), trainingRuntime.Name).
			Obj()
		trainJobKey = client.ObjectKeyFromObject(trainJob)
	})
	ginkgo.AfterEach(func() {
		gomega.Expect(k8sClient.DeleteAllOf(ctx, &trainer.TrainJob{}, client.InNamespace(ns.Name))).To(gomega.Succeed())
		gomega.Expect(k8sClient.DeleteAllOf(ctx, &trainer.TrainingRuntime{}, client.InNamespace(ns.Name))).To(gomega.Succeed())
	})

	// getTrainJobEvents returns the Events recorded for the TrainJob.
	getTrainJobEvents := func(g gomega.Gomega) []trainJobEvent {
		var eventList eventsv1.EventList
		g.Expect(k8sClient.List(ctx, &eventList, client.InNamespace(trainJobKey.Namespace))).To(gomega.Succeed())
		var got []trainJobEvent
		for _, e := range eventList.Items {
			if e.Regarding.Kind != trainer.TrainJobKind || e.Regarding.Name != trainJobKey.Name {
				continue
			}
			count := int32(1)
			if e.Series != nil {
				count = e.Series.Count
			}
			got = append(got, trainJobEvent{Type: e.Type, Reason: e.Reason, Note: e.Note, Count: count})
		}
		return got
	}

	// expectTrainJobEvents waits until exactly the given Events are recorded for the TrainJob.
	expectTrainJobEvents := func(want ...trainJobEvent) {
		ginkgo.GinkgoHelper()
		gomega.Eventually(func(g gomega.Gomega) {
			g.Expect(getTrainJobEvents(g)).To(gomega.ConsistOf(want))
		}, util.Timeout, util.Interval).Should(gomega.Succeed())
	}

	// expectNoMoreTrainJobEvents updates the TrainJob, which triggers reconciliations
	// without any condition transition, and checks that no Event is recorded again.
	expectNoMoreTrainJobEvents := func(want ...trainJobEvent) {
		ginkgo.GinkgoHelper()
		gomega.Eventually(func(g gomega.Gomega) {
			gotTrainJob := &trainer.TrainJob{}
			g.Expect(k8sClient.Get(ctx, trainJobKey, gotTrainJob)).To(gomega.Succeed())
			metav1.SetMetaDataLabel(&gotTrainJob.ObjectMeta, "testingKey", "testingVal")
			g.Expect(k8sClient.Update(ctx, gotTrainJob)).To(gomega.Succeed())
		}, util.Timeout, util.Interval).Should(gomega.Succeed())
		gomega.Consistently(func(g gomega.Gomega) {
			g.Expect(getTrainJobEvents(g)).To(gomega.ConsistOf(want))
		}, util.ConsistentDuration, util.Interval).Should(gomega.Succeed())
	}

	waitForJobSet := func() {
		ginkgo.GinkgoHelper()
		gomega.Eventually(func(g gomega.Gomega) {
			g.Expect(k8sClient.Get(ctx, trainJobKey, &jobsetv1alpha2.JobSet{})).To(gomega.Succeed())
		}, util.Timeout, util.Interval).Should(gomega.Succeed())
	}

	updateJobSetCondition := func(cond metav1.Condition) {
		ginkgo.GinkgoHelper()
		gomega.Eventually(func(g gomega.Gomega) {
			jobSet := &jobsetv1alpha2.JobSet{}
			g.Expect(k8sClient.Get(ctx, trainJobKey, jobSet)).To(gomega.Succeed())
			meta.SetStatusCondition(&jobSet.Status.Conditions, cond)
			g.Expect(k8sClient.Status().Update(ctx, jobSet)).To(gomega.Succeed())
		}, util.Timeout, util.Interval).Should(gomega.Succeed())
	}

	suspendedEvent := trainJobEvent{
		Type:   corev1.EventTypeNormal,
		Reason: trainer.TrainJobSuspendedReason,
		Note:   constants.TrainJobSuspendedMessage,
		Count:  1,
	}
	resumedEvent := trainJobEvent{
		Type:   corev1.EventTypeNormal,
		Reason: trainer.TrainJobResumedReason,
		Note:   constants.TrainJobResumedMessage,
		Count:  1,
	}

	ginkgo.It("Should record the Suspended, Resumed and Complete Events once each", func() {
		ginkgo.By("Creating a suspended TrainJob")
		trainJob.Spec.Suspend = ptr.To(true)
		gomega.Expect(k8sClient.Create(ctx, trainJob)).To(gomega.Succeed())
		waitForJobSet()

		ginkgo.By("Checking the Suspended Event")
		expectTrainJobEvents(suspendedEvent)

		ginkgo.By("Resuming the TrainJob and checking the Resumed Event")
		gomega.Eventually(func(g gomega.Gomega) {
			gotTrainJob := &trainer.TrainJob{}
			g.Expect(k8sClient.Get(ctx, trainJobKey, gotTrainJob)).To(gomega.Succeed())
			gotTrainJob.Spec.Suspend = ptr.To(false)
			g.Expect(k8sClient.Update(ctx, gotTrainJob)).To(gomega.Succeed())
		}, util.Timeout, util.Interval).Should(gomega.Succeed())
		expectTrainJobEvents(suspendedEvent, resumedEvent)

		ginkgo.By("Completing the JobSet and checking the Complete Event")
		updateJobSetCondition(metav1.Condition{
			Type:    string(jobsetv1alpha2.JobSetCompleted),
			Status:  metav1.ConditionTrue,
			Reason:  jobsetconsts.AllJobsCompletedReason,
			Message: jobsetconsts.AllJobsCompletedMessage,
		})
		completeEvent := trainJobEvent{
			Type:   corev1.EventTypeNormal,
			Reason: jobsetconsts.AllJobsCompletedReason,
			Note:   jobsetconsts.AllJobsCompletedMessage,
			Count:  1,
		}
		expectTrainJobEvents(suspendedEvent, resumedEvent, completeEvent)

		ginkgo.By("Checking that reconciliations without a transition record no Event")
		expectNoMoreTrainJobEvents(suspendedEvent, resumedEvent, completeEvent)
	})

	ginkgo.It("Should record a Warning Event with the failure reason and message", func() {
		ginkgo.By("Creating a TrainJob")
		gomega.Expect(k8sClient.Create(ctx, trainJob)).To(gomega.Succeed())
		waitForJobSet()

		ginkgo.By("Failing the JobSet and checking the Failed Event")
		updateJobSetCondition(metav1.Condition{
			Type:    string(jobsetv1alpha2.JobSetFailed),
			Status:  metav1.ConditionTrue,
			Reason:  jobsetconsts.FailedJobsReason,
			Message: jobsetconsts.FailedJobsMessage,
		})
		failedEvent := trainJobEvent{
			Type:   corev1.EventTypeWarning,
			Reason: jobsetconsts.FailedJobsReason,
			Note:   jobsetconsts.FailedJobsMessage,
			Count:  1,
		}
		expectTrainJobEvents(failedEvent)

		ginkgo.By("Checking that reconciliations without a transition record no Event")
		expectNoMoreTrainJobEvents(failedEvent)
	})

	ginkgo.It("Should record a DeadlineExceeded Warning Event when the active deadline expires", func() {
		ginkgo.By("Creating a TrainJob with a 1s active deadline")
		trainJob.Spec.ActiveDeadlineSeconds = 1
		gomega.Expect(k8sClient.Create(ctx, trainJob)).To(gomega.Succeed())

		ginkgo.By("Checking the DeadlineExceeded Event")
		deadlineExceededEvent := trainJobEvent{
			Type:   corev1.EventTypeWarning,
			Reason: trainer.TrainJobDeadlineExceededReason,
			Note:   constants.TrainJobDeadlineExceededMessage,
			Count:  1,
		}
		expectTrainJobEvents(deadlineExceededEvent)

		ginkgo.By("Checking that reconciliations without a transition record no Event")
		expectNoMoreTrainJobEvents(deadlineExceededEvent)
	})

	ginkgo.It("Should record no Event for a running TrainJob without a condition transition", func() {
		ginkgo.By("Creating a TrainJob")
		gomega.Expect(k8sClient.Create(ctx, trainJob)).To(gomega.Succeed())
		waitForJobSet()

		ginkgo.By("Checking that reconciliations without a transition record no Event")
		expectNoMoreTrainJobEvents()
	})
})
