package app

import "time"

type ResourceSummary struct {
	Total     int `json:"total"`
	Ready     int `json:"ready"`
	Unhealthy int `json:"unhealthy"`
	Cordoned  int `json:"cordoned,omitempty"`
}

type NodeStatus struct {
	Name              string `json:"name"`
	Ready             bool   `json:"ready"`
	Unhealthy         bool   `json:"unhealthy"`
	Unschedulable     bool   `json:"unschedulable"`
	AutoCordonEnabled bool   `json:"autoCordonEnabled"`
	Reason            string `json:"reason,omitempty"`
}

type PodStatus struct {
	Namespace       string `json:"namespace"`
	Name            string `json:"name"`
	Phase           string `json:"phase"`
	Ready           bool   `json:"ready"`
	Unhealthy       bool   `json:"unhealthy"`
	Node            string `json:"node,omitempty"`
	Owner           string `json:"owner,omitempty"`
	Reason          string `json:"reason,omitempty"`
	AutoHealEnabled bool   `json:"autoHealEnabled"`
}

type Snapshot struct {
	GeneratedAt time.Time       `json:"generatedAt"`
	NodeSummary ResourceSummary `json:"nodeSummary"`
	PodSummary  ResourceSummary `json:"podSummary"`
	Nodes       []NodeStatus    `json:"nodes"`
	Pods        []PodStatus     `json:"pods"`
}

type ActionRecord struct {
	Timestamp time.Time `json:"timestamp"`
	Action    string    `json:"action"`
	Result    string    `json:"result"`
	Reason    string    `json:"reason"`
	Namespace string    `json:"namespace,omitempty"`
	Target    string    `json:"target"`
	Message   string    `json:"message"`
}
