package app

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	PodHealAnnotation         = "healthchecker.example.com/auto-heal"
	NodeCordonAnnotation      = "healthchecker.example.com/auto-cordon"
	NodeCordonOwnerAnnotation = "healthchecker.example.com/cordoned-by"
)

type Config struct {
	HTTPAddr              string
	PollInterval          time.Duration
	PodUnhealthyGrace     time.Duration
	NodeNotReadyGrace     time.Duration
	ActionCooldown        time.Duration
	AutoUncordonAfter     time.Duration
	MaxActionsPerCycle    int
	AutoHeal              bool
	AutoCordonNodes       bool
	AutoUncordonNodes     bool
	ControllerNamespace   string
	AllowedHealNamespaces map[string]struct{}
	ExcludedNamespaces    map[string]struct{}
}

func LoadConfig() (Config, error) {
	cfg := Config{
		HTTPAddr:            envString("HTTP_ADDR", ":8080"),
		ControllerNamespace: envString("POD_NAMESPACE", "default"),
	}

	var err error

	if cfg.PollInterval, err = envDuration("POLL_INTERVAL", "30s"); err != nil {
		return Config{}, err
	}
	if cfg.PodUnhealthyGrace, err = envDuration("POD_UNHEALTHY_GRACE", "5m"); err != nil {
		return Config{}, err
	}
	if cfg.NodeNotReadyGrace, err = envDuration("NODE_NOT_READY_GRACE", "5m"); err != nil {
		return Config{}, err
	}
	if cfg.ActionCooldown, err = envDuration("ACTION_COOLDOWN", "10m"); err != nil {
		return Config{}, err
	}
	if cfg.AutoUncordonAfter, err = envDuration("AUTO_UNCORDON_AFTER", "5m"); err != nil {
		return Config{}, err
	}
	if cfg.MaxActionsPerCycle, err = envInt("MAX_ACTIONS_PER_CYCLE", 5); err != nil {
		return Config{}, err
	}
	if cfg.AutoHeal, err = envBool("AUTO_HEAL", false); err != nil {
		return Config{}, err
	}
	if cfg.AutoCordonNodes, err = envBool("AUTO_CORDON_NODES", false); err != nil {
		return Config{}, err
	}
	if cfg.AutoUncordonNodes, err = envBool("AUTO_UNCORDON_NODES", false); err != nil {
		return Config{}, err
	}

	if cfg.PollInterval <= 0 {
		return Config{}, fmt.Errorf("POLL_INTERVAL must be greater than zero")
	}
	if cfg.PodUnhealthyGrace < 0 || cfg.NodeNotReadyGrace < 0 {
		return Config{}, fmt.Errorf("grace periods must not be negative")
	}
	if cfg.ActionCooldown < 0 || cfg.AutoUncordonAfter < 0 {
		return Config{}, fmt.Errorf("cooldown and uncordon periods must not be negative")
	}
	if cfg.MaxActionsPerCycle < 1 {
		return Config{}, fmt.Errorf("MAX_ACTIONS_PER_CYCLE must be at least 1")
	}

	cfg.AllowedHealNamespaces = parseSet(os.Getenv("HEAL_NAMESPACES"))

	if raw, exists := os.LookupEnv("EXCLUDED_NAMESPACES"); exists {
		cfg.ExcludedNamespaces = parseSet(raw)
	} else {
		cfg.ExcludedNamespaces = parseSet("kube-system,kube-public,kube-node-lease")
	}

	return cfg, nil
}

func envString(name, fallback string) string {
	value := strings.TrimSpace(os.Getenv(name))
	if value == "" {
		return fallback
	}
	return value
}
	
func envDuration(name, fallback string) (time.Duration, error) {
	value := envString(name, fallback)
	duration, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("invalid %s value %q: %w", name, value, err)
	}
	return duration, nil
}

func envInt(name string, fallback int) (int, error) {
	value := strings.TrimSpace(os.Getenv(name))
	if value == "" {
		return fallback, nil
	}
	result, err := strconv.Atoi(value)
	if err != nil {
		return 0, fmt.Errorf("invalid %s value %q: %w", name, value, err)
	}
	return result, nil
}

func envBool(name string, fallback bool) (bool, error) {
	value := strings.TrimSpace(os.Getenv(name))
	if value == "" {
		return fallback, nil
	}
	result, err := strconv.ParseBool(value)
	if err != nil {
		return false, fmt.Errorf("invalid %s value %q: %w", name, value, err)
	}
	return result, nil
}


func parseSet(value string) map[string]struct{} {
	result := make(map[string]struct{})
	for _, item := range strings.Split(value, ",") {
		item = strings.TrimSpace(item)
		if item != "" {
			result[item] = struct{}{}
		}
	}
	return result
}
