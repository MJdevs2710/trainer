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
	"slices"
	"unicode/utf8"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	trainer "github.com/kubeflow/trainer/v2/pkg/apis/trainer/v1alpha1"
)

const (
	// conditionTransitionEventAction is the action of the Events recorded for TrainJob
	// condition transitions. It matches the other Events of the TrainJob controller.
	conditionTransitionEventAction = "Reconciling"

	// maxEventNoteLength is the maximum length, in bytes, of an Event note accepted by
	// the events.k8s.io API.
	maxEventNoteLength = 1024
)

// lifecycleConditionTypes are the TrainJob condition types whose transitions are recorded
// as Events. Other condition types are ignored.
var lifecycleConditionTypes = []string{
	trainer.TrainJobSuspended,
	trainer.TrainJobComplete,
	trainer.TrainJobFailed,
}

// conditionTransitionEvent is an Event to record for a TrainJob condition transition.
type conditionTransitionEvent struct {
	eventType string
	reason    string
	note      string
}

// conditionTransitionEvents returns the Events to record for the conditions in cur that
// transitioned from prev. Only the Suspended, Complete and Failed conditions are
// considered. A condition transitions when it becomes True, or, for the Suspended
// condition, when it changes from True to False with the Resumed reason. A condition
// whose status is unchanged yields no Event, even if its reason or message changed,
// so each transition is recorded exactly once.
//
// The Event reason and note are the condition reason and message, so the Events reuse
// the condition vocabulary (e.g. Suspended, Resumed or DeadlineExceeded). A Failed
// condition that becomes True is recorded as a Warning, any other transition as Normal.
func conditionTransitionEvents(prev, cur []metav1.Condition) []conditionTransitionEvent {
	var events []conditionTransitionEvent
	for _, cond := range cur {
		if !slices.Contains(lifecycleConditionTypes, cond.Type) {
			continue
		}
		wasTrue := meta.IsStatusConditionTrue(prev, cond.Type)
		becameTrue := cond.Status == metav1.ConditionTrue && !wasTrue
		resumed := cond.Type == trainer.TrainJobSuspended && cond.Status == metav1.ConditionFalse &&
			cond.Reason == trainer.TrainJobResumedReason && wasTrue
		if !becameTrue && !resumed {
			continue
		}
		eventType := corev1.EventTypeNormal
		if cond.Type == trainer.TrainJobFailed {
			eventType = corev1.EventTypeWarning
		}
		events = append(events, conditionTransitionEvent{
			eventType: eventType,
			reason:    cond.Reason,
			note:      truncateEventNote(cond.Message),
		})
	}
	return events
}

// recordConditionTransitions records an Event for each condition of the TrainJob that
// transitioned from prev. It must only be called once the new conditions are persisted,
// so a failed status update, retried by the next reconciliation, records no duplicates.
func (r *TrainJobReconciler) recordConditionTransitions(trainJob *trainer.TrainJob, prev []metav1.Condition) {
	for _, e := range conditionTransitionEvents(prev, trainJob.Status.Conditions) {
		r.recorder.Eventf(trainJob, nil, e.eventType, e.reason, conditionTransitionEventAction, "%s", e.note)
	}
}

// truncateEventNote truncates the note to the maximum Event note length, without
// splitting a multi-byte character.
func truncateEventNote(note string) string {
	if len(note) <= maxEventNoteLength {
		return note
	}
	const suffix = " ..."
	cut := maxEventNoteLength - len(suffix)
	for cut > 0 && !utf8.RuneStart(note[cut]) {
		cut--
	}
	return note[:cut] + suffix
}
