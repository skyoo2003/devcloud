// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"syscall"
	"time"

	"github.com/skyoo2003/devcloud/internal/admin"
	"github.com/skyoo2003/devcloud/internal/config"
	"github.com/skyoo2003/devcloud/internal/gateway"
	"github.com/skyoo2003/devcloud/internal/plugin"
	iamsvc "github.com/skyoo2003/devcloud/internal/services/iam"
	"github.com/skyoo2003/devcloud/internal/shared/crud"
	"github.com/skyoo2003/devcloud/internal/storage/sqlite"
)

// initOrder lists the services that must come up for DevCloud to be useful, in
// dependency order — sts borrows iam's store, so iam precedes it. A failure
// here is fatal; every other registered service only warns, and
// creates its database on first use.
var initOrder = []string{
	"s3", "sqs", "dynamodb", "iam", "sts", "identity", "lambda",
	"kms", "sns", "secretsmanager", "ssm", "cloudwatchlogs", "cloudwatch",
	"eventbridge", "ec2", "ecs", "ecr", "route53", "acm",
}

func main() {
	cfgPath := flag.String("config", "", "Path to config file (optional; uses ./devcloud.yaml if present, else embedded defaults)")
	resetData := flag.Bool("reset-data", false, "Delete all local DevCloud data and exit")
	flag.Parse()

	var (
		cfg      *config.Config
		warnings []string
		err      error
	)
	if *cfgPath != "" {
		// Explicit --config flag: the file must exist.
		cfg, warnings, err = config.Load(*cfgPath)
	} else {
		// No flag: prefer ./devcloud.yaml in the working directory; fall back to embedded defaults.
		cfg, warnings, err = config.LoadOrDefault("devcloud.yaml")
	}
	if err != nil {
		// Load failed, so there is no logging config to honor; fall back to the
		// default handler and surface the error.
		setupLogging(config.LoggingConfig{})
		slog.Error("failed to load config", "error", err)
		os.Exit(1)
	}

	// Config warnings are returned rather than logged by the config package so
	// they honor logging.format / logging.level.
	setupLogging(cfg.Logging)
	for _, w := range warnings {
		slog.Warn(w)
	}

	// Held until the process exits: another DevCloud on the same directory would
	// lose updates, and a reset would delete files that a server has open.
	if err := sqlite.LockFile(filepath.Join(cfg.DataDir(), "devcloud.lock")); err != nil {
		slog.Error("failed to lock the data directory", "data_dir", cfg.DataDir(), "error", err)
		os.Exit(1)
	}

	registry := plugin.DefaultRegistry
	if *resetData {
		if err := resetAllData(cfg, registry); err != nil {
			slog.Error("failed to reset local data", "error", err)
			os.Exit(1)
		}
		slog.Info("local DevCloud data reset")
		return
	}
	if err := crud.Open(filepath.Join(cfg.DataDir(), "devcloud.db")); err != nil {
		slog.Error("failed to open DevCloud data store", "error", err)
		os.Exit(1)
	}
	defer func() {
		if err := crud.Close(); err != nil {
			slog.Error("failed to close DevCloud data store", "error", err)
		}
	}()

	// A service's provider comes from the plugin itself, so config resolution is
	// provider-aware without the config package needing to know which services
	// exist. Construct builds an instance without Init, which is all the
	// metadata methods need.
	providerOf := func(name string) string {
		p, ok := registry.Construct(name)
		if !ok {
			return plugin.DefaultProvider
		}
		return plugin.ProviderOf(p)
	}

	initService := func(name string, fatal bool) error {
		svcCfg := cfg.ProviderService(providerOf(name), name)
		if !svcCfg.Enabled {
			return nil
		}
		pluginCfg := plugin.PluginConfig{
			DataDir: svcCfg.DataDir,
			Options: buildOptions(name, cfg, registry),
		}
		sqlite.DeferOpen(!slices.Contains(initOrder, name))
		if _, err := registry.Init(name, pluginCfg); err != nil {
			if fatal {
				slog.Error("failed to init service", "service", name, "error", err)
				os.Exit(1)
			}
			slog.Warn("service init failed", "service", name, "error", err)
			return err
		}
		slog.Info("service initialized", "service", name)
		return nil
	}

	startServices := func(fatal bool) error {
		var errs []error
		for _, name := range initOrder {
			errs = append(errs, initService(name, fatal))
		}
		// RegisteredServices() is sorted, so the long tail starts in a reproducible
		// order. Services in initOrder are skipped.
		for _, name := range registry.RegisteredServices() {
			if !slices.Contains(initOrder, name) {
				errs = append(errs, initService(name, false))
			}
		}
		return errors.Join(errs...)
	}
	_ = startServices(true)

	// A services block is authoritative and `enabled` defaults to Go's false,
	// so `services:\n  s3:\n` (or a typo'd DEVCLOUD_SERVICES) silently brings up
	// nothing. Serving zero services is never what an operator wanted.
	if len(registry.ActiveServices()) == 0 {
		slog.Warn("no services enabled; a 'services' block only starts what it lists, and each entry still needs 'enabled: true' — also check DEVCLOUD_SERVICES")
	}

	// Admin API: build the REST handler only when the operator opted in via
	// admin.enabled. Otherwise expose a 404 handler so the admin routes don't
	// leak service internals. This binary serves no web UI; the dashboard
	// frontend lives in a separate repository and talks to this API.
	// The log collector is only built when admin is enabled; otherwise no
	// consumer can ever read it, so a nil collector keeps Add off the request
	// hot path (see gateway.New).
	// unroutedCollector follows the same rule and answers a different question:
	// which services was this DevCloud asked for that it does not register. Its
	// cap has headroom over the upstream model count — a real deployment cannot
	// name more distinct AWS services than AWS publishes, so reaching it means
	// something is sending junk, and the report says so rather than truncating
	// in silence.
	var logCollector *admin.LogCollector
	var unroutedCollector *admin.UnroutedCollector
	adminHandler := http.NotFoundHandler()
	var gw *gateway.Gateway
	if cfg.Admin.Enabled {
		logCollector = admin.NewLogCollector(1000)
		unroutedCollector = admin.NewUnroutedCollector(1000)
		resetter := func(ctx context.Context) (int, error) {
			if gw == nil {
				return 0, errors.New("gateway is not initialized")
			}
			// Every step runs even if an earlier one failed. Stopping halfway
			// would leave DevCloud without services until it is restarted.
			resetErr := gw.WithMaintenance(func() error {
				return errors.Join(
					registry.ShutdownAll(ctx),
					crud.Close(),
					resetAllData(cfg, registry),
					crud.Open(filepath.Join(cfg.DataDir(), "devcloud.db")),
					startServices(false),
				)
			})
			if resetErr != nil {
				return 0, resetErr
			}
			return len(registry.ActiveServices()), nil
		}
		adminHandler = admin.NewAPI(registry, logCollector, unroutedCollector, resetter).Handler()
		slog.Info("admin API enabled")
	}
	gw = gateway.New(cfg.Server.Port, registry, adminHandler, logCollector, unroutedCollector)

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		<-sigCh
		slog.Info("shutting down (timeout 15s, send again to force)...")
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()

		go func() {
			<-sigCh
			slog.Error("forced shutdown")
			os.Exit(1)
		}()

		// The gateway goes first: a request still running needs its service.
		if err := gw.Shutdown(ctx); err != nil {
			slog.Error("gateway shutdown error", "error", err)
		}
		// A new deadline, so that services can clean up after a slow request.
		servicesCtx, cancelServices := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancelServices()
		if err := registry.ShutdownAll(servicesCtx); err != nil {
			slog.Error("service shutdown error", "error", err)
		}
	}()

	slog.Info("DevCloud ready", "port", cfg.Server.Port, "services", registry.ActiveServices())
	if err := gw.Start(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		slog.Error("server error", "error", err)
		os.Exit(1)
	}
	// Start returns as soon as shutdown begins, not when it is done.
	<-stopped
}

// resetAllData removes the shared database and the directory of every
// configured service. It leaves the data directory itself and anything else in
// it, because DEVCLOUD_DATA_DIR can name a directory that holds other files.
func resetAllData(cfg *config.Config, registry *plugin.Registry) error {
	db := filepath.Join(cfg.DataDir(), "devcloud.db")
	paths := []string{db, db + "-wal", db + "-shm"}
	for _, id := range registry.RegisteredServices() {
		p, ok := registry.Construct(id)
		if !ok {
			continue
		}
		// Empty when a services block leaves this service out.
		dir := cfg.ProviderService(plugin.ProviderOf(p), id).DataDir
		if dir == "" {
			continue
		}
		if err := checkResettable(dir, cfg.DataDir()); err != nil {
			return err
		}
		paths = append(paths, dir)
	}
	var errs []error
	for _, path := range paths {
		if err := os.RemoveAll(path); err != nil {
			errs = append(errs, fmt.Errorf("remove %s: %w", path, err))
		}
	}
	return errors.Join(errs...)
}

// checkResettable refuses a service directory that contains the data directory,
// the working directory or the home directory.
func checkResettable(dir, dataDir string) error {
	keep := []string{dataDir, "."}
	if home, err := os.UserHomeDir(); err == nil {
		keep = append(keep, home)
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		return err
	}
	for _, k := range keep {
		if k, err = filepath.Abs(k); err != nil {
			return err
		}
		if rel, err := filepath.Rel(abs, k); err == nil && filepath.IsLocal(rel) {
			return fmt.Errorf("refusing to reset unsafe data path %q: it contains %s", dir, k)
		}
	}
	return nil
}

func buildOptions(serviceID string, cfg *config.Config, registry *plugin.Registry) map[string]any {
	// server_port is passed to every service so URL-building providers
	// (SQS, ECR, CloudFormation, S3, Lambda, etc.) can construct
	// endpoint-accurate response URLs without hardcoding 4747. Services
	// that don't need it simply ignore the key.
	opts := map[string]any{
		"server_port": cfg.Server.Port,
	}
	if serviceID == "sts" {
		if iamPlugin, ok := registry.Get("iam"); ok {
			if iamProv, ok := iamPlugin.(*iamsvc.IAMProvider); ok {
				opts["iam_store"] = iamProv.Store().SQLiteStore()
			} else {
				slog.Warn("iam plugin cast failed; sts will start without shared iam_store",
					"iam_type", "unexpected")
			}
		}
	}
	return opts
}

func setupLogging(cfg config.LoggingConfig) {
	level := slog.LevelInfo
	switch cfg.Level {
	case "debug":
		level = slog.LevelDebug
	case "warn":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	}

	var handler slog.Handler
	if cfg.Format == "json" {
		handler = slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: level})
	} else {
		handler = slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: level})
	}
	slog.SetDefault(slog.New(handler))
}
