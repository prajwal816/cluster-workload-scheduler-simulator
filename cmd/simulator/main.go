package main

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/prajwal816/cluster-workload-scheduler-simulator/internal/api"
	"github.com/prajwal816/cluster-workload-scheduler-simulator/internal/generator"
	"github.com/prajwal816/cluster-workload-scheduler-simulator/internal/metrics"
	"github.com/prajwal816/cluster-workload-scheduler-simulator/internal/models"
	"github.com/prajwal816/cluster-workload-scheduler-simulator/internal/simulation"
)

// AppConfig is the top-level deserialized config.yaml structure.
type AppConfig struct {
	Server struct {
		Port int `yaml:"port"`
	} `yaml:"server"`
	Cluster struct {
		NodeCount int     `yaml:"node_count"`
		CPUPerNode float64 `yaml:"cpu_per_node_millicores"`
		MemPerNode float64 `yaml:"mem_per_node_mib"`
	} `yaml:"cluster"`
	Generator struct {
		Enabled   bool          `yaml:"enabled"`
		BurstSize int           `yaml:"burst_size"`
		Interval  time.Duration `yaml:"interval"`
		Seed      int64         `yaml:"seed"`
	} `yaml:"generator"`
	Simulation simulation.Config `yaml:"simulation"`
}

func main() {
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	})))

	cfg, err := loadConfig("config/config.yaml")
	if err != nil {
		slog.Warn("could not load config.yaml, using defaults", "err", err)
		cfg = defaultAppConfig()
	}

	// Build the 10-node cluster.
	nodes := buildNodes(cfg)

	// Wire metrics + engine.
	m := metrics.New()
	engine := simulation.New(cfg.Simulation, nodes, m)

	// Auto-start the simulation.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := engine.Start(ctx); err != nil {
		slog.Error("failed to start simulation", "err", err)
		os.Exit(1)
	}

	// Optionally start the workload generator.
	var gen *generator.Generator
	if cfg.Generator.Enabled {
		gen = generator.New(engine, cfg.Generator.Seed, cfg.Generator.BurstSize, cfg.Generator.Interval)
		gen.Start()
		slog.Info("workload generator started",
			"burst_size", cfg.Generator.BurstSize,
			"interval", cfg.Generator.Interval)
	}

	// Start the REST API.
	srv := &http.Server{
		Addr:         fmt.Sprintf(":%d", cfg.Server.Port),
		Handler:      api.New(engine, m),
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 10 * time.Second,
	}

	go func() {
		slog.Info("API server listening", "addr", srv.Addr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			slog.Error("server error", "err", err)
			os.Exit(1)
		}
	}()

	// Graceful shutdown on SIGINT/SIGTERM.
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit
	slog.Info("shutting down...")

	if gen != nil {
		gen.Stop()
	}
	engine.Stop()

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		slog.Error("server forced to shutdown", "err", err)
	}
	slog.Info("shutdown complete")
}

// loadConfig reads and parses the YAML config file.
func loadConfig(path string) (AppConfig, error) {
	var cfg AppConfig
	data, err := os.ReadFile(path)
	if err != nil {
		return cfg, err
	}
	return cfg, yaml.Unmarshal(data, &cfg)
}

// defaultAppConfig returns sensible defaults.
func defaultAppConfig() AppConfig {
	var cfg AppConfig
	cfg.Server.Port = 8080
	cfg.Cluster.NodeCount = 10
	cfg.Cluster.CPUPerNode = 8000   // 8 vCPUs
	cfg.Cluster.MemPerNode = 16384  // 16 GiB
	cfg.Generator.Enabled = true
	cfg.Generator.BurstSize = 2
	cfg.Generator.Interval = 2 * time.Second
	cfg.Generator.Seed = 42
	cfg.Simulation = simulation.DefaultConfig()
	return cfg
}

// buildNodes initialises the cluster with the configured number of nodes.
func buildNodes(cfg AppConfig) []*models.Node {
	count := cfg.Cluster.NodeCount
	if count <= 0 {
		count = 10
	}
	nodes := make([]*models.Node, count)
	for i := 0; i < count; i++ {
		id := fmt.Sprintf("node-%02d", i+1)
		nodes[i] = models.NewNode(id, id,
			cfg.Cluster.CPUPerNode,
			cfg.Cluster.MemPerNode)
	}
	return nodes
}
