package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/example/k8s-healthchecker/internal/app"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/clientcmd"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := app.LoadConfig()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))

	var restConfig *rest.Config
	if kubeconfig := os.Getenv("KUBECONFIG"); kubeconfig != "" {
		restConfig, err = clientcmd.BuildConfigFromFlags("", kubeconfig)
	} else {
		restConfig, err = rest.InClusterConfig()
	}
	if err != nil {
		return fmt.Errorf("load Kubernetes config: %w", err)
	}

	restConfig.UserAgent = "k8s-healthchecker/0.1.0"
	restConfig.QPS = 20
	restConfig.Burst = 40

	client, err := kubernetes.NewForConfig(restConfig)
	if err != nil {
		return fmt.Errorf("create Kubernetes client: %w", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Informers perform an initial list and then watch for changes. The checker
	// reads their local caches instead of listing every pod on every poll.
	factory := informers.NewSharedInformerFactory(client, 0)
	podInformer := factory.Core().V1().Pods()
	nodeInformer := factory.Core().V1().Nodes()

	// Calling Informer() registers the informer with the factory.
	podInformers := podInformer.Informer()
	nodeInformers := nodeInformer.Informer()

	factory.Start(ctx.Done())
	if !cache.WaitForCacheSync(
		ctx.Done(),
		podInformers.HasSynced,
		nodeInformers.HasSynced,
	) {
		return errors.New("timed out waiting for Kubernetes informer caches to sync")
	}

	metrics, metricsHandler := app.NewMetrics()
	monitor := app.NewMonitor(client, cfg, metrics, logger)

	go monitor.Run(ctx, podInformer.Lister(), nodeInformer.Lister())

	mux := app.NewHTTPHandler(monitor, metricsHandler)
	server := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	serverErrors := make(chan error, 1)
	go func() {
		logger.Info("HTTP server starting", "address", cfg.HTTPAddr)
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErrors <- err
		}
	}()

	var serverErr error
	select {
	case <-ctx.Done():
	case serverErr = <-serverErrors:
		stop()
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := server.Shutdown(shutdownCtx); err != nil && serverErr == nil {
		serverErr = err
	}

	return serverErr
}

