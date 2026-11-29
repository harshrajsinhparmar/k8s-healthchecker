package app

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	corelisters "k8s.io/client-go/listers/core/v1"
)

const actionHistoryLimit = 100

type podHealthState struct {
	FirstUnhealthy time.Time
	HealthySince   time.Time
}

type Monitor struct {
	client  kubernetes.Interface
	cfg     Config
	metrics *Metrics
	logger  *slog.Logger

	stateMu       sync.RWMutex
	snapshot      Snapshot
	snapshotReady bool

	actionsMu sync.RWMutex
	actions   []ActionRecord

	// Only the monitor loop accesses these fields.
	lastAction map[string]time.Time
	podHealth  map[types.UID]podHealthState
}

func NewMonitor(
	client kubernetes.Interface,
	cfg Config,
	metrics *Metrics,
	logger *slog.Logger,
) *Monitor {
	if logger == nil {
		logger = slog.Default()
	}

	return &Monitor{
		client:     client,
		cfg:        cfg,
		metrics:    metrics,
		logger:     logger,
		lastAction: make(map[string]time.Time),
		podHealth:  make(map[types.UID]podHealthState),
	}
}

func (m *Monitor) Run(
	ctx context.Context,
	podLister corelisters.PodLister,
	nodeLister corelisters.NodeLister,
) {
	ticker := time.NewTicker(m.cfg.PollInterval)
	defer ticker.Stop()

	for {
		if err := m.scan(ctx, podLister, nodeLister); err != nil {
			m.metrics.RecordScanFailure()
			m.logger.Error("health scan failed", "error", err)
		}

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (m *Monitor) scan(
	ctx context.Context,
	podLister corelisters.PodLister,
	nodeLister corelisters.NodeLister,
) error {
	nodes, err := nodeLister.List(labels.Everything())
	if err != nil {
		return fmt.Errorf("read nodes from informer cache: %w", err)
	}

	pods, err := podLister.List(labels.Everything())
	if err != nil {
		return fmt.Errorf("read pods from informer cache: %w", err)
	}

	sort.Slice(nodes, func(i, j int) bool {
		return nodes[i].Name < nodes[j].Name
	})
	
	sort.Slice(pods, func(i, j int) bool {
		if pods[i].Namespace == pods[j].Namespace {
			return pods[i].Name < pods[j].Name
		}
		return pods[i].Namespace < pods[j].Namespace
	})

	now := time.Now().UTC()
	seenPods := make(map[types.UID]struct{}, len(pods))
	for _, pod := range pods {
		m.updatePodHealthState(pod, now)
		seenPods[podStateKey(pod)] = struct{}{}
	}

	snapshot := Snapshot{
		GeneratedAt: now,
		Nodes:       make([]NodeStatus, 0, len(nodes)),
		Pods:        make([]PodStatus, 0, len(pods)),
	}

	for _, node := range nodes {
		status := m.buildNodeStatus(node)
		snapshot.Nodes = append(snapshot.Nodes, status)
		snapshot.NodeSummary.Total++
		if status.Ready {
			snapshot.NodeSummary.Ready++
		}
		if status.Unhealthy {
			snapshot.NodeSummary.Unhealthy++
		}
		if status.Unschedulable {
			snapshot.NodeSummary.Cordoned++
		}
	}

	for _, pod := range pods {
		status := m.buildPodStatus(pod, now)
		snapshot.Pods = append(snapshot.Pods, status)
		snapshot.PodSummary.Total++
		if status.Ready {
			snapshot.PodSummary.Ready++
		}
		if status.Unhealthy {
			snapshot.PodSummary.Unhealthy++
		}
	}

	m.metrics.RecordSnapshot(snapshot)

	m.stateMu.Lock()
	m.snapshot = snapshot
	m.snapshotReady = true
	m.stateMu.Unlock()

	actions := 0

	for _, node := range nodes {
		if actions >= m.cfg.MaxActionsPerCycle {
			break
		}
		if m.reconcileNode(ctx, node, now) {
			actions++
		}
	}

	for _, pod := range pods {
		if actions >= m.cfg.MaxActionsPerCycle {
			break
		}
		if m.reconcilePod(ctx, pod, now) {
			actions++
		}
	}

	m.pruneActionTimes(now)

	for key := range m.podHealth {
		if _, ok := seenPods[key]; !ok {
			delete(m.podHealth, key)
		}
	}

	m.logger.Debug(
		"health scan complete",
		"nodes", snapshot.NodeSummary.Total,
		"pods", snapshot.PodSummary.Total,
		"unhealthy_nodes", snapshot.NodeSummary.Unhealthy,
		"unhealthy_pods", snapshot.PodSummary.Unhealthy,
	)

	return nil
}

func (m *Monitor) buildNodeStatus(node *corev1.Node) NodeStatus {
	ready, _, conditionReason := nodeReadyInfo(node)

	reason := "ready"
	if !ready {
		reason = "not_ready"
		if conditionReason == string(corev1.ConditionUnknown) {
			reason = "ready_unknown"
		}
	} else if node.Spec.Unschedulable {
		reason = "cordoned"
	}

	return NodeStatus{
		Name:              node.Name,
		Ready:             ready,
		Unhealthy:         !ready,
		Unschedulable:     node.Spec.Unschedulable,
		AutoCordonEnabled: m.cfg.AutoCordonNodes && node.Annotations[NodeCordonAnnotation] == "true",
		Reason:            reason,
	}
}

func (m *Monitor) buildPodStatus(pod *corev1.Pod, now time.Time) PodStatus {
	ready := podIsReady(pod)
	reason := podIssue(pod)
	unhealthy := m.podUnhealthyBeyondGrace(pod, now)

	owner := ""
	if ref, ok := supportedController(pod); ok {
		owner = ref.Kind + "/" + ref.Name
	}

	return PodStatus{
		Namespace:       pod.Namespace,
		Name:            pod.Name,
		Phase:           string(pod.Status.Phase),
		Ready:           ready,
		Unhealthy:       unhealthy,
		Node:            pod.Spec.NodeName,
		Owner:           owner,
		Reason:          reason,
		AutoHealEnabled: m.podEligible(pod),
	}
}

func (m *Monitor) reconcilePod(
	ctx context.Context,
	pod *corev1.Pod,
	now time.Time,
) bool {
	if !m.podEligible(pod) {
		return false
	}

	reason, candidate := m.podActionCandidate(pod, now)
	if !candidate {
		return false
	}

	key := podCooldownKey(pod)
	if !m.canAttempt(key, now) {
		return false
	}
	m.lastAction[key] = now

	var (
		action string
		err    error
	)

	if pod.Status.Phase == corev1.PodFailed {
		action = "pod_delete"
		grace := int64(0)
		err = m.client.CoreV1().Pods(pod.Namespace).Delete(
			ctx,
			pod.Name,
			metav1.DeleteOptions{GracePeriodSeconds: &grace},
		)
	} else {
		action = "pod_eviction"
		grace := int64(30)
		eviction := &policyv1.Eviction{
			ObjectMeta: metav1.ObjectMeta{
				Name:      pod.Name,
				Namespace: pod.Namespace,
			},
			DeleteOptions: &metav1.DeleteOptions{
				GracePeriodSeconds: &grace,
			},
		}
		err = m.client.CoreV1().Pods(pod.Namespace).EvictV1(ctx, eviction)
	}

	record := ActionRecord{
		Timestamp: now,
		Action:    action,
		Reason:    reason,
		Namespace: pod.Namespace,
		Target:    pod.Name,
	}

	if err != nil {
		record.Result = "error"
		record.Message = fmt.Sprintf("Kubernetes API rejected the recovery request: %v", err)
	} else {
		record.Result = "success"
		if action == "pod_delete" {
			record.Message = "Failed pod deleted; its workload controller should replace it."
		} else {
			record.Message = "Eviction accepted; its workload controller should create a replacement."
		}
	}

	object := corev1.ObjectReference{
		APIVersion: "v1",
		Kind:       "Pod",
		Namespace:  pod.Namespace,
		Name:       pod.Name,
		UID:        pod.UID,
	}
	m.recordAction(ctx, record, object)
	return true
}

func (m *Monitor) reconcileNode(
	ctx context.Context,
	node *corev1.Node,
	now time.Time,
) bool {
	if !m.cfg.AutoCordonNodes || node.Annotations[NodeCordonAnnotation] != "true" {
		return false
	}

	ready, since, _ := nodeReadyInfo(node)

	if !ready &&
		!node.Spec.Unschedulable &&
		durationElapsed(now, since, m.cfg.NodeNotReadyGrace) {
		key := "node/" + node.Name + "/cordon"
		if !m.canAttempt(key, now) {
			return false
		}
		m.lastAction[key] = now

		patch, err := json.Marshal(map[string]any{
			"metadata": map[string]any{
				"annotations": map[string]any{
					NodeCordonOwnerAnnotation: "healthchecker",
				},
			},
			"spec": map[string]any{
				"unschedulable": true,
			},
		})
		if err == nil {
			_, err = m.client.CoreV1().Nodes().Patch(
				ctx,
				node.Name,
				types.MergePatchType,
				patch,
				metav1.PatchOptions{},
			)
		}

		record := ActionRecord{
			Timestamp: now,
			Action:    "node_cordon",
			Reason:    "node_not_ready",
			Target:    node.Name,
		}
		if err != nil {
			record.Result = "error"
			record.Message = fmt.Sprintf("Failed to cordon node: %v", err)
		} else {
			record.Result = "success"
			record.Message = "Node cordoned. Node replacement and workload migration remain the responsibility of Kubernetes and the cloud provider."
		}

		object := corev1.ObjectReference{
			APIVersion: "v1",
			Kind:       "Node",
			Name:       node.Name,
			UID:        node.UID,
		}
		m.recordAction(ctx, record, object)
		return true
	}

	if ready &&
		m.cfg.AutoUncordonNodes &&
		node.Spec.Unschedulable &&
		node.Annotations[NodeCordonOwnerAnnotation] == "healthchecker" &&
		durationElapsed(now, since, m.cfg.AutoUncordonAfter) {
		key := "node/" + node.Name + "/uncordon"
		if !m.canAttempt(key, now) {
			return false
		}
		m.lastAction[key] = now

		patch, err := json.Marshal(map[string]any{
			"metadata": map[string]any{
				"annotations": map[string]any{
					NodeCordonOwnerAnnotation: nil,
				},
			},
			"spec": map[string]any{
				"unschedulable": false,
			},
		})
		if err == nil {
			_, err = m.client.CoreV1().Nodes().Patch(
				ctx,
				node.Name,
				types.MergePatchType,
				patch,
				metav1.PatchOptions{},
			)
		}

		record := ActionRecord{
			Timestamp: now,
			Action:    "node_uncordon",
			Reason:    "node_recovered",
			Target:    node.Name,
		}
		if err != nil {
			record.Result = "error"
			record.Message = fmt.Sprintf("Failed to uncordon node: %v", err)
		} else {
			record.Result = "success"
			record.Message = "Node was Ready for the configured recovery interval and has been uncordoned."
		}

		object := corev1.ObjectReference{
			APIVersion: "v1",
			Kind:       "Node",
			Name:       node.Name,
			UID:        node.UID,
		}
		m.recordAction(ctx, record, object)
		return true
	}

	return false
}

func (m *Monitor) podEligible(pod *corev1.Pod) bool {
	if !m.cfg.AutoHeal ||
		pod.DeletionTimestamp != nil ||
		pod.Annotations[PodHealAnnotation] != "true" {
		return false
	}

	if _, excluded := m.cfg.ExcludedNamespaces[pod.Namespace]; excluded {
		return false
	}
	if len(m.cfg.AllowedHealNamespaces) > 0 {
		if _, allowed := m.cfg.AllowedHealNamespaces[pod.Namespace]; !allowed {
			return false
		}
	}

	// Static/mirror pods and standalone pods do not have a safe controller
	// that can replace them.
	if _, isMirrorPod := pod.Annotations["kubernetes.io/config.mirror"]; isMirrorPod {
		return false
	}

	_, supported := supportedController(pod)
	return supported
}

func supportedController(pod *corev1.Pod) (metav1.OwnerReference, bool) {
	for _, owner := range pod.OwnerReferences {
		if owner.Controller == nil || !*owner.Controller {
			continue
		}

		switch owner.Kind {
		case "ReplicaSet", "StatefulSet", "ReplicationController":
			return owner, true
		}
	}
	return metav1.OwnerReference{}, false
}

func podCooldownKey(pod *corev1.Pod) string {
	if owner, ok := supportedController(pod); ok {
		// Keying by workload controller prevents a replacement pod from
		// triggering an endless sequence of evictions.
		return "pod/" + pod.Namespace + "/" + owner.Kind + "/" + owner.Name
	}
	return "pod/" + pod.Namespace + "/" + pod.Name
}

func podStateKey(pod *corev1.Pod) types.UID {
	if pod.UID != "" {
		return pod.UID
	}
	return types.UID(pod.Namespace + "/" + pod.Name)
}

func podRawUnhealthy(pod *corev1.Pod) bool {
	switch podIssue(pod) {
	case "failed", "evicted", "unknown", "not_ready", "crash_loop_backoff":
		return true
	default:
		return false
	}
}

func (m *Monitor) updatePodHealthState(pod *corev1.Pod, now time.Time) {
	if pod.DeletionTimestamp != nil {
		return
	}

	key := podStateKey(pod)
	state := m.podHealth[key]

	if podRawUnhealthy(pod) {
		if state.FirstUnhealthy.IsZero() {
			state.FirstUnhealthy = now
		}
		state.HealthySince = time.Time{}
	} else {
		if state.HealthySince.IsZero() {
			state.HealthySince = now
		}

		// Do not reset a crash-loop timer during a brief Running/Ready window.
		if !state.FirstUnhealthy.IsZero() &&
			now.Sub(state.HealthySince) >= m.cfg.PodUnhealthyGrace {
			state.FirstUnhealthy = time.Time{}
			state.HealthySince = time.Time{}
		}
	}

	if state.FirstUnhealthy.IsZero() && state.HealthySince.IsZero() {
		delete(m.podHealth, key)
		return
	}
	m.podHealth[key] = state
}

func (m *Monitor) podUnhealthyBeyondGrace(pod *corev1.Pod, now time.Time) bool {
	if !podRawUnhealthy(pod) {
		return false
	}

	state, ok := m.podHealth[podStateKey(pod)]
	if !ok || state.FirstUnhealthy.IsZero() {
		return false
	}
	return now.Sub(state.FirstUnhealthy) >= m.cfg.PodUnhealthyGrace
}

func (m *Monitor) podActionCandidate(pod *corev1.Pod, now time.Time) (string, bool) {
	if pod.DeletionTimestamp != nil ||
		pod.Status.Phase == corev1.PodSucceeded ||
		pod.Status.Phase == corev1.PodPending {
		return "", false
	}

	reason := podIssue(pod)
	switch reason {
	case "failed", "evicted", "unknown", "not_ready", "crash_loop_backoff":
	default:
		return "", false
	}

	state, ok := m.podHealth[podStateKey(pod)]
	if !ok || state.FirstUnhealthy.IsZero() {
		return reason, false
	}
	if now.Sub(state.FirstUnhealthy) < m.cfg.PodUnhealthyGrace {
		return reason, false
	}
	return reason, true
}

func podIssue(pod *corev1.Pod) string {
	switch pod.Status.Phase {
	case corev1.PodSucceeded:
		return "completed"
	case corev1.PodFailed:
		if strings.EqualFold(pod.Status.Reason, "Evicted") {
			return "evicted"
		}
		return "failed"
	case corev1.PodUnknown:
		return "unknown"
	}

	if podHasCrashLoop(pod) {
		return "crash_loop_backoff"
	}

	if pod.Status.Phase == corev1.PodPending {
		for _, condition := range pod.Status.Conditions {
			if condition.Type == corev1.PodScheduled &&
				condition.Status == corev1.ConditionFalse &&
				condition.Reason == "Unschedulable" {
				return "unschedulable"
			}
		}
		return "pending"
	}

	if !podIsReady(pod) {
		return "not_ready"
	}

	return ""
}

func podHasCrashLoop(pod *corev1.Pod) bool {
	for _, status := range pod.Status.ContainerStatuses {
		if status.State.Waiting != nil &&
			status.State.Waiting.Reason == "CrashLoopBackOff" {
			return true
		}
	}

	for _, status := range pod.Status.InitContainerStatuses {
		if status.State.Waiting != nil &&
			status.State.Waiting.Reason == "CrashLoopBackOff" {
			return true
		}
	}

	return false
}

func podIsReady(pod *corev1.Pod) bool {
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodReady {
			return condition.Status == corev1.ConditionTrue
		}
	}
	return false
}

func nodeReadyInfo(node *corev1.Node) (bool, time.Time, string) {
	for _, condition := range node.Status.Conditions {
		if condition.Type != corev1.NodeReady {
			continue
		}

		since := condition.LastTransitionTime.Time
		if since.IsZero() {
			since = node.CreationTimestamp.Time
		}

		return condition.Status == corev1.ConditionTrue, since, string(condition.Status)
	}

	return false, node.CreationTimestamp.Time, "missing"
}

func durationElapsed(now, since time.Time, duration time.Duration) bool {
	if since.IsZero() || now.Before(since) {
		return false
	}
	return now.Sub(since) >= duration
}

func (m *Monitor) canAttempt(key string, now time.Time) bool {
	if last, exists := m.lastAction[key]; exists {
		if now.Sub(last) < m.cfg.ActionCooldown {
			return false
		}
	}
	return true
}

func (m *Monitor) pruneActionTimes(now time.Time) {
	maxAge := 24 * time.Hour
	if configured := m.cfg.ActionCooldown * 2; configured > maxAge {
		maxAge = configured
	}

	for key, timestamp := range m.lastAction {
		if now.Sub(timestamp) > maxAge {
			delete(m.lastAction, key)
		}
	}
}

func (m *Monitor) recordAction(
	ctx context.Context,
	record ActionRecord,
	object corev1.ObjectReference,
) {
	m.metrics.RecordAction(record.Action, record.Result, record.Reason)

	m.actionsMu.Lock()
	m.actions = append(m.actions, record)
	if len(m.actions) > actionHistoryLimit {
		m.actions = append([]ActionRecord(nil), m.actions[len(m.actions)-actionHistoryLimit:]...)
	}
	m.actionsMu.Unlock()

	m.logger.Info(
		"self-healing action",
		"action", record.Action,
		"result", record.Result,
		"reason", record.Reason,
		"namespace", record.Namespace,
		"target", record.Target,
		"message", record.Message,
	)

	m.createEvent(ctx, record, object)
}

func (m *Monitor) createEvent(
	ctx context.Context,
	record ActionRecord,
	object corev1.ObjectReference,
) {
	eventNamespace := record.Namespace
	if eventNamespace == "" {
		eventNamespace = m.cfg.ControllerNamespace
	}
	if eventNamespace == "" {
		eventNamespace = "default"
	}

	eventType := corev1.EventTypeNormal
	if record.Result == "error" {
		eventType = corev1.EventTypeWarning
	}

	target := record.Target
	if record.Namespace != "" {
		target = record.Namespace + "/" + record.Target
	}

	message := record.Action + " on " + target + ": " + record.Message
	if len(message) > 1000 {
		message = message[:1000]
	}

	event := &corev1.Event{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:    eventNamespace,
			GenerateName: "healthchecker-",
		},
		InvolvedObject: object,
		Reason:         eventReason(record.Action),
		Message:        message,
		Type:           eventType,
		Source: corev1.EventSource{
			Component: "k8s-healthchecker",
		},
		FirstTimestamp: metav1.NewTime(record.Timestamp),
		LastTimestamp:  metav1.NewTime(record.Timestamp),
		Count:          1,
	}

	if _, err := m.client.CoreV1().Events(eventNamespace).Create(
		ctx,
		event,
		metav1.CreateOptions{},
	); err != nil {
		m.logger.Warn(
			"failed to write Kubernetes Event",
			"namespace", eventNamespace,
			"action", record.Action,
			"error", err,
		)
	}
}

func eventReason(action string) string {
	switch action {
	case "pod_eviction":
		return "HealthcheckerPodEviction"
	case "pod_delete":
		return "HealthcheckerPodCleanup"
	case "node_cordon":
		return "HealthcheckerNodeCordon"
	case "node_uncordon":
		return "HealthcheckerNodeUncordon"
	default:
		return "HealthcheckerAction"
	}
}

func (m *Monitor) Status() (Snapshot, bool) {
	m.stateMu.RLock()
	defer m.stateMu.RUnlock()

	if !m.snapshotReady {
		return Snapshot{}, false
	}

	result := m.snapshot
	result.Nodes = append([]NodeStatus(nil), m.snapshot.Nodes...)
	result.Pods = append([]PodStatus(nil), m.snapshot.Pods...)
	return result, true
}

func (m *Monitor) RecentActions(limit int) []ActionRecord {
	if limit < 1 {
		limit = 20
	}
	if limit > actionHistoryLimit {
		limit = actionHistoryLimit
	}

	m.actionsMu.RLock()
	defer m.actionsMu.RUnlock()

	count := len(m.actions)
	if count > limit {
		count = limit
	}

	result := make([]ActionRecord, 0, count)
	for i := len(m.actions) - 1; i >= 0 && len(result) < count; i-- {
		result = append(result, m.actions[i])
	}
	return result
}
