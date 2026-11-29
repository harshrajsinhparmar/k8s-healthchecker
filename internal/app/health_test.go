package app

import (
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

func TestCrashLoopCandidateWaitsForGracePeriod(t *testing.T) {
	now := time.Now().UTC()

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "test-pod",
			Namespace:         "demo",
			UID:               "test-uid",
			CreationTimestamp: metav1.NewTime(now.Add(-10 * time.Minute)),
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			Conditions: []corev1.PodCondition{{
				Type:               corev1.PodReady,
				Status:             corev1.ConditionFalse,
				LastTransitionTime: metav1.NewTime(now.Add(-2 * time.Minute)),
			}},
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: "app",
				State: corev1.ContainerState{
					Waiting: &corev1.ContainerStateWaiting{
						Reason: "CrashLoopBackOff",
					},
				},
			}},
		},
	}

	beforeGrace := &Monitor{
		cfg:       Config{PodUnhealthyGrace: 5 * time.Minute},
		podHealth: make(map[types.UID]podHealthState),
	}

	beforeGrace.updatePodHealthState(pod, now.Add(-2*time.Minute))
	if _, candidate := beforeGrace.podActionCandidate(pod, now); candidate {
		t.Fatal("pod should not be a candidate before the grace period")
	}

	afterGrace := &Monitor{
		cfg:       Config{PodUnhealthyGrace: 5 * time.Minute},
		podHealth: make(map[types.UID]podHealthState),
	}
	
	afterGrace.updatePodHealthState(pod, now.Add(-6*time.Minute))
	reason, candidate := afterGrace.podActionCandidate(pod, now)
	if !candidate {
		t.Fatal("pod should be a candidate after the grace period")
	}
	if reason != "crash_loop_backoff" {
		t.Fatalf("unexpected reason %q", reason)
	}
}

func TestPodHealingRequiresOptInAndController(t *testing.T) {
	controller := true
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-pod",
			Namespace: "demo",
			Annotations: map[string]string{
				PodHealAnnotation: "true",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1",
				Kind:       "ReplicaSet",
				Name:       "test-rs",
				Controller: &controller,
			}},
		},
	}

	cfg := Config{
		AutoHeal:              true,
		AllowedHealNamespaces: map[string]struct{}{"demo": {}},
		ExcludedNamespaces:    map[string]struct{}{},
	}
	monitor := &Monitor{cfg: cfg}

	if !monitor.podEligible(pod) {
		t.Fatal("opted-in ReplicaSet pod should be eligible")
	}

	delete(pod.Annotations, PodHealAnnotation)
	if monitor.podEligible(pod) {
		t.Fatal("pod without the opt-in annotation must not be eligible")
	}
}
