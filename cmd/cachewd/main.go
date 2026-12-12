package main

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	_ "net/http/pprof" //nolint:gosec
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/alecthomas/chroma/v2/quick"
	"github.com/alecthomas/errors"
	"github.com/alecthomas/hcl/v2"
	"github.com/alecthomas/kong"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"

	"github.com/tenstorrent/internal-cachew/internal/cache"
	"github.com/tenstorrent/internal-cachew/internal/config"
	"github.com/tenstorrent/internal-cachew/internal/gitclone"
	"github.com/tenstorrent/internal-cachew/internal/githubapp"
	"github.com/tenstorrent/internal-cachew/internal/jobscheduler"
	"github.com/tenstorrent/internal-cachew/internal/logging"
	"github.com/tenstorrent/internal-cachew/internal/metadatadb"
	metadatas3 "github.com/tenstorrent/internal-cachew/internal/metadatadb/s3"
	"github.com/tenstorrent/internal-cachew/internal/metrics"
	"github.com/tenstorrent/internal-cachew/internal/opa"
	"github.com/tenstorrent/internal-cachew/internal/reaper"
	"github.com/tenstorrent/internal-cachew/internal/repoauthz"
	"github.com/tenstorrent/internal-cachew/internal/s3client"
	"github.com/tenstorrent/internal-cachew/internal/strategy"
	"github.com/tenstorrent/internal-cachew/internal/strategy/git"
	"github.com/tenstorrent/internal-cachew/internal/strategy/gomod"
	"github.com/tenstorrent/internal-cachew/internal/tracing"
	"github.com/tenstorrent/internal-cachew/internal/transfer"
)

type GlobalConfig struct {
	State                  string        `hcl:"state" default:"./state" help:"Base directory for all state (git mirrors, cache, etc.)."`
	Bind                   string        `hcl:"bind" default:"127.0.0.1:8080" help:"Bind address for the server."`
	URL                    string        `hcl:"url" default:"http://127.0.0.1:8080/" help:"Base URL for cachewd."`
	ShutdownReadinessDelay time.Duration `hcl:"shutdown-readiness-delay,optional" default:"5s" help:"Delay between flipping readiness to 503 on SIGTERM and starting graceful shutdown."`
	// ShutdownTimeout must be less than the pod's terminationGracePeriodSeconds
	// (minus ShutdownReadinessDelay) or the kubelet will SIGKILL before Shutdown returns.
	ShutdownTimeout time.Duration `hcl:"shutdown-timeout,optional" default:"150s" help:"Maximum time to wait for in-flight requests to drain on graceful shutdown."`
	// RequiresAuthTTL is global rather than per-strategy: the git routes, the
	// object API and the module proxy share one Authorizer, so the verdict they
	// share can only have one lifetime.
	RequiresAuthTTL  time.Duration       `hcl:"requires-auth-ttl,optional" default:"15m" help:"How long the per-repo 'upstream requires authentication' verdict is cached before being re-probed anonymously."`
	SchedulerConfig  jobscheduler.Config `hcl:"scheduler,block"`
	LoggingConfig    logging.Config      `hcl:"log,block"`
	MetricsConfig    metrics.Config      `hcl:"metrics,block"`
	GitCloneConfig   gitclone.Config     `hcl:"git-clone,block"`
	S3Config         s3client.Config     `hcl:"s3,block,optional"`
	GithubAppConfigs []githubapp.Config  `hcl:"github-app,block,optional"`
	OPAConfig        opa.Config          `hcl:"opa,block"`
}

// Populated via -ldflags at build time.
//
//nolint:gochecknoglobals
var (
	version   = "dev"
	gitCommit = "unknown"
)

type CLI struct {
	Version kong.VersionFlag `help:"Print version information and quit."`

	Schema bool `help:"Print the configuration file schema." xor:"command"`

	Config *os.File `hcl:"-" help:"Configuration file path." required:"" default:"cachew.hcl"`

	// MutexProfileFraction sets the runtime mutex contention sample rate
	// (1/N events captured) so /debug/pprof/mutex returns useful data.
	// Set to 0 to disable mutex profiling. The /admin/pprof/* endpoints
	// are always mounted via net/http/pprof; this only controls sampling.
	MutexProfileFraction int `help:"Mutex contention profile sample rate (1/N events). 0 disables mutex profiling." env:"MUTEX_PROFILE_FRACTION" default:"100"`
}

func main() {
	var cli CLI
	kctx := kong.Parse(&cli, kong.DefaultEnvars("CACHEW"),
		kong.Vars{"version": fmt.Sprintf("%s (%s)", version, gitCommit)})

	defer cli.Config.Close()
	ast, err := hcl.Parse(cli.Config)
	kctx.FatalIfErrorf(err)

	globalConfigHCL, providersConfigHCL := config.Split[GlobalConfig](ast)

	globalConfig, envars, err := loadGlobalConfig(globalConfigHCL)
	kctx.FatalIfErrorf(err)

	ctx, stopSignals := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stopSignals()
	logger, ctx := setupLogging(ctx, kctx, globalConfig.LoggingConfig)

	// Flipped on SIGTERM so /_readiness fails before the listener closes.
	var shuttingDown atomic.Bool

	// Enable mutex contention sampling so /admin/pprof/mutex returns
	// useful data. The pprof endpoints themselves are mounted on the
	// main HTTP listener under /admin/pprof/* via the net/http/pprof
	// side-effect import; OPA gates external access.
	runtime.SetMutexProfileFraction(cli.MutexProfileFraction)

	// Register the OpenTelemetry tracer provider. tracing.New is a
	// no-op when OTEL_EXPORTER_OTLP_ENDPOINT is unset, so deployments
	// without an OTLP collector wired up are safe.
	stopTracing, err := tracing.New(ctx, tracing.Config{Enabled: true})
	fatalIfError(ctx, logger, err, "Failed to start tracer")
	defer stopTracing()

	reaper.Start(ctx)

	// Start initialising
	tokenManagerProvider := githubapp.NewTokenManagerProvider(globalConfig.GithubAppConfigs, logger)
	gitManagerProvider := gitclone.NewManagerProvider(ctx, globalConfig.GitCloneConfig, func() (gitclone.CredentialProvider, error) {
		return tokenManagerProvider()
	})
	s3ClientProvider := s3client.NewClientProvider(ctx, globalConfig.S3Config)

	// The scheduler gets its own context so workers keep running during
	// graceful shutdown while in-flight HTTP handlers drain. We cancel it
	// explicitly after server.Shutdown completes.
	schedulerCtx, cancelScheduler := context.WithCancel(context.WithoutCancel(ctx))
	schedulerProvider := jobscheduler.NewProvider(schedulerCtx, globalConfig.SchedulerConfig)

	cr, mr, sr := newRegistries(schedulerProvider, gitManagerProvider, tokenManagerProvider, s3ClientProvider,
		globalConfig.RequiresAuthTTL)

	// Commands
	switch { //nolint:gocritic
	case cli.Schema:
		printSchema(kctx, cr, mr, sr)
		return
	}

	// Before newMux, because that is what constructs the strategies, and a
	// strategy may record a measurement as soon as it is built. Synchronous
	// instruments created against the global provider before a real one is
	// installed are delegating stubs that DROP writes with no error (see
	// internal/metrics.NewConstGauge), so anything recorded ahead of this call is
	// lost. The git strategy's storage sampler does exactly that: it takes its
	// first sample immediately, which left cachew_storage_bytes and its
	// capacity/per-repo companions missing until the first storage-scan-interval
	// tick — 15 minutes of blank storage panels after every restart.
	telemetry := startTelemetry(ctx, logger, globalConfig)
	// Deferred so the final lifetime totals save runs after in-flight serves drain.
	defer telemetry.close(ctx, logger)

	mux, err := newMux(ctx, &shuttingDown, cr, mr, sr, providersConfigHCL, envars, telemetry.totals)
	fatalIfError(ctx, logger, err, "Failed to load config")

	// One compiled policy gates both listeners, so the metrics port cannot end
	// up on a different (or no) policy from the main mux.
	authorizer, err := opa.New(ctx, globalConfig.OPAConfig)
	fatalIfError(ctx, logger, err, "Failed to initialise OPA middleware")

	fatalIfError(ctx, logger, telemetry.metrics.ServeMetrics(ctx, authorizer.Middleware), "Failed to start metrics server")

	runOPATests(ctx, logger, globalConfig.OPAConfig)

	logger.InfoContext(ctx, "Starting cachewd", "bind", globalConfig.Bind)

	server := newServer(
		ctx,
		mux,
		globalConfig.Bind,
		globalConfig.MetricsConfig,
		authorizer,
		globalConfig.LoggingConfig,
	)

	serverErr := make(chan error, 1)
	go func() {
		serverErr <- server.ListenAndServe()
	}()

	select {
	case err := <-serverErr:
		fatalIfError(ctx, logger, err, "Server stopped")
	case <-ctx.Done():
		// Restore default signal handling so a second signal force-exits.
		stopSignals()
	}

	// Stop scheduling new work once shutdown begins; cancelScheduler below
	// performs the hard teardown after in-flight jobs drain.
	drainSchedulerIntake(schedulerProvider)

	gracefulShutdown(ctx, logger, server, &shuttingDown, globalConfig.ShutdownReadinessDelay, globalConfig.ShutdownTimeout)

	cancelScheduler()
	drainScheduler(ctx, logger, schedulerProvider)
}

// lifetimeTotalsFile is where the byte totals that outlive the process are
// kept, relative to the state directory.
const lifetimeTotalsFile = "lifetime-totals.json"

// lifetimeTotalsSaveInterval bounds how much of the lifetime totals a crash
// can lose.
const lifetimeTotalsSaveInterval = 30 * time.Second

// telemetry is the metrics client and the lifetime totals it publishes, which
// are saved periodically until close.
type telemetry struct {
	metrics    *metrics.Client
	totals     *transfer.Totals
	stopSaving func()
}

func startTelemetry(ctx context.Context, logger *slog.Logger, cfg GlobalConfig) *telemetry {
	totals := openTotals(ctx, logger, cfg.State)
	return &telemetry{
		metrics:    startMetrics(ctx, logger, cfg.MetricsConfig),
		totals:     totals,
		stopSaving: saveTotalsPeriodically(ctx, logger, totals),
	}
}

func (t *telemetry) close(ctx context.Context, logger *slog.Logger) {
	t.stopSaving()
	if err := t.totals.Save(); err != nil {
		logger.ErrorContext(ctx, "Failed to save lifetime totals", "error", err)
	}
	if err := t.metrics.Close(); err != nil {
		logger.ErrorContext(ctx, "Failed to close metrics client", "error", err)
	}
}

func openTotals(ctx context.Context, logger *slog.Logger, state string) *transfer.Totals {
	path := filepath.Join(state, lifetimeTotalsFile)
	totals, reset, err := transfer.OpenTotals(path)
	fatalIfError(ctx, logger, err, "Failed to open lifetime totals")
	if reset {
		logger.WarnContext(ctx, "Lifetime totals file was corrupt; moved aside and restarted from zero", "path", path)
	}
	totals.Install()
	return totals
}

// saveTotalsPeriodically saves totals until the returned stop is called, and
// stop waits for any save in progress.
func saveTotalsPeriodically(ctx context.Context, logger *slog.Logger, totals *transfer.Totals) (stop func()) {
	done := make(chan struct{})
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		ticker := time.NewTicker(lifetimeTotalsSaveInterval)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				if err := totals.Save(); err != nil {
					logger.ErrorContext(ctx, "Failed to save lifetime totals", "error", err)
				}
			}
		}
	}()
	return func() {
		close(done)
		<-stopped
	}
}

// gracefulShutdown fails readiness, waits readinessDelay for load balancers
// to drain, then runs http.Server.Shutdown bounded by shutdownTimeout.
func gracefulShutdown(
	ctx context.Context,
	logger *slog.Logger,
	server *http.Server,
	shuttingDown *atomic.Bool,
	readinessDelay time.Duration,
	shutdownTimeout time.Duration,
) {
	logger.InfoContext(ctx, "Shutdown signal received, draining",
		"readiness_delay", readinessDelay,
		"shutdown_timeout", shutdownTimeout)

	shuttingDown.Store(true)
	time.Sleep(readinessDelay)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		logger.ErrorContext(shutdownCtx, "Server shutdown error", "error", err)
	} else {
		logger.InfoContext(shutdownCtx, "Server shut down cleanly")
	}
}

func drainSchedulerIntake(provider jobscheduler.Provider) {
	scheduler, err := provider()
	if err != nil {
		return
	}
	scheduler.Drain()
}

const schedulerDrainTimeout = 10 * time.Second

func drainScheduler(ctx context.Context, logger *slog.Logger, provider jobscheduler.Provider) {
	scheduler, err := provider()
	if err != nil {
		return
	}
	done := make(chan struct{})
	go func() {
		scheduler.Wait()
		close(done)
	}()
	select {
	case <-done:
		logger.InfoContext(ctx, "Scheduler drained cleanly")
	case <-time.After(schedulerDrainTimeout):
		logger.WarnContext(ctx, "Scheduler drain timed out, exiting with in-flight jobs")
	}
}

func newRegistries(
	scheduler jobscheduler.Provider,
	cloneManagerProvider gitclone.ManagerProvider,
	tokenManagerProvider githubapp.TokenManagerProvider,
	s3ClientProvider s3client.ClientProvider,
	requiresAuthTTL time.Duration,
) (
	*cache.Registry,
	*metadatadb.Registry,
	*strategy.Registry,
) {
	// One Authorizer for every strategy that authorizes repository reads. The
	// git routes, the module proxy and the object API decide about the same
	// repositories by the same means, so separate instances would probe upstream,
	// and cache the resulting visibility verdict, once per entry point rather
	// than once.
	repoAuthorizer := repoauthz.NewAuthorizer(nil, requiresAuthTTL)

	cr := cache.NewRegistry()
	cache.RegisterMemory(cr)
	cache.RegisterDisk(cr)
	cache.RegisterS3(cr, s3ClientProvider)

	mr := metadatadb.NewRegistry()
	metadatadb.RegisterMemory(mr)
	metadatas3.Register(mr, s3ClientProvider)

	sr := strategy.NewRegistry()
	strategy.RegisterAPIV1(sr, repoAuthorizer)
	strategy.RegisterArtifactory(sr)
	strategy.RegisterGitHubReleases(sr, tokenManagerProvider)
	strategy.RegisterHermit(sr)
	strategy.RegisterHost(sr)
	strategy.RegisterHTTPProxy(sr)
	git.Register(sr, scheduler, cloneManagerProvider, tokenManagerProvider, repoAuthorizer)
	gomod.Register(sr, cloneManagerProvider, repoAuthorizer)

	return cr, mr, sr
}

func printSchema(kctx *kong.Context, cr *cache.Registry, mr *metadatadb.Registry, sr *strategy.Registry) {
	schema := config.Schema[GlobalConfig](cr, mr, sr)
	text, err := hcl.MarshalAST(schema)
	kctx.FatalIfErrorf(err)

	if fileInfo, err := os.Stdout.Stat(); err == nil && (fileInfo.Mode()&os.ModeCharDevice) != 0 {
		err = quick.Highlight(os.Stdout, string(text), "terraform", "terminal256", "solarized")
		kctx.FatalIfErrorf(err)
	} else {
		fmt.Printf("%s\n", text) //nolint:forbidigo
	}
}

func newMux(ctx context.Context, shuttingDown *atomic.Bool, cr *cache.Registry, mr *metadatadb.Registry, sr *strategy.Registry, providersConfigHCL *hcl.AST, vars map[string]string, totals *transfer.Totals) (http.Handler, error) {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /_liveness", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("OK")) //nolint:errcheck
	})

	// readiers is populated by config.Load below. The /_readiness handler
	// reads it through this closure so the slice is in scope before the
	// HTTP server starts accepting connections.
	var readiers []strategy.Readier
	mux.HandleFunc("GET /_readiness", func(w http.ResponseWriter, _ *http.Request) {
		if shuttingDown.Load() {
			http.Error(w, "shutting down", http.StatusServiceUnavailable)
			return
		}
		for _, r := range readiers {
			if !r.Ready() {
				http.Error(w, "warming up", http.StatusServiceUnavailable)
				return
			}
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("OK")) //nolint:errcheck
	})

	mux.HandleFunc("GET /admin/log/level", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprintln(w, logging.GetLevel().String())
	})

	mux.HandleFunc("PUT /admin/log/level", func(w http.ResponseWriter, r *http.Request) {
		var level slog.Level
		if err := level.UnmarshalText([]byte(strings.TrimSpace(r.FormValue("level")))); err != nil {
			http.Error(w, fmt.Sprintf("invalid level: %s", err), http.StatusBadRequest)
			return
		}
		logging.SetLevel(level)
		logging.FromContext(r.Context()).InfoContext(r.Context(), "Log level changed", "level", level)
		_, _ = fmt.Fprintln(w, logging.GetLevel().String())
	})

	handleLifetimeTotals(mux, totals)

	mux.Handle("/admin/pprof/", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.URL.Path = "/debug/pprof/" + r.URL.Path[len("/admin/pprof/"):]
		http.DefaultServeMux.ServeHTTP(w, r)
	}))

	handler, loaded, err := config.Load(ctx, cr, mr, sr, providersConfigHCL, mux, vars)
	if err != nil {
		return nil, errors.Errorf("load config: %w", err)
	}
	readiers = loaded

	return handler, nil
}

// runOPATests executes the configured OPA policy tests at startup, exiting if any fail.
func runOPATests(ctx context.Context, logger *slog.Logger, cfg opa.Config) {
	passed, err := opa.RunTests(ctx, cfg)
	fatalIfError(ctx, logger, err, "OPA tests failed")
	if passed > 0 {
		logger.InfoContext(ctx, "OPA tests passed", "count", passed)
	}
}

// setupLogging configures logging, exiting via kong if the configured level is
// invalid. Logging is not yet available at this point, so failures must be
// reported through kong rather than the logger being constructed.
func setupLogging(ctx context.Context, kctx *kong.Context, cfg logging.Config) (*slog.Logger, context.Context) {
	logger, ctx, err := logging.Configure(ctx, cfg)
	kctx.FatalIfErrorf(err)
	return logger, ctx
}

func startMetrics(ctx context.Context, logger *slog.Logger, cfg metrics.Config) *metrics.Client {
	client, err := metrics.New(ctx, cfg)
	fatalIfError(ctx, logger, err, "Failed to create metrics client")
	metrics.RegisterBuildInfo(version, gitCommit)
	return client
}

func fatalIfError(ctx context.Context, logger *slog.Logger, err error, msg string) {
	if err == nil {
		return
	}
	logger.ErrorContext(ctx, msg, "error", err)
	os.Exit(1)
}

// extractPathPrefix extracts the strategy name, path prefix from a request path.
// Examples: /git/... -> "git", /gomod/... -> "gomod", /api/v1/... -> "api".
func extractPathPrefix(path string) string {
	if path == "" || path == "/" {
		return ""
	}
	trimmed := strings.TrimPrefix(path, "/")
	prefix, _, _ := strings.Cut(trimmed, "/")
	return prefix
}

func newServer(
	ctx context.Context,
	muxHandler http.Handler,
	bind string,
	metricsConfig metrics.Config,
	authorizer *opa.Authorizer,
	logConfig logging.Config,
) *http.Server {
	var handler http.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		labeler, _ := otelhttp.LabelerFromContext(r.Context())
		labeler.Add(attribute.String("cachew.http.path.prefix", extractPathPrefix(r.URL.Path)))
		muxHandler.ServeHTTP(w, r)
	})

	// Probes and admin calls are not content served to clients.
	handler = transfer.CountServed(handler, func(r *http.Request) string { return extractPathPrefix(r.URL.Path) },
		"_liveness", "_readiness", "admin")

	handler = authorizer.Middleware(handler)

	// Add standard otelhttp middleware
	handler = otelhttp.NewMiddleware(metricsConfig.ServiceName,
		otelhttp.WithMeterProvider(otel.GetMeterProvider()),
		otelhttp.WithTracerProvider(otel.GetTracerProvider()),
	)(handler)

	handler = logging.Middleware(handler, logConfig)

	logger := logging.FromContext(ctx)
	// Strip cancellation so SIGTERM doesn't abort in-flight handlers via
	// r.Context(); Server.Shutdown is what waits for them to finish.
	baseCtx := context.WithoutCancel(ctx)
	return &http.Server{
		Addr:              bind,
		Handler:           handler,
		ReadTimeout:       30 * time.Minute,
		WriteTimeout:      30 * time.Minute,
		ReadHeaderTimeout: 30 * time.Second,
		BaseContext: func(net.Listener) context.Context {
			return baseCtx
		},
		ConnContext: func(ctx context.Context, c net.Conn) context.Context {
			return logging.ContextWithLogger(ctx, logger.With("client", c.RemoteAddr().String()))
		},
	}
}

// loadGlobalConfig unmarshals the global config from HCL, using a two-pass
// approach so that the "state" field is resolved first and then injected as
// CACHEW_STATE for expansion in other defaults (e.g. mirror-root, disk root).
func loadGlobalConfig(ast *hcl.AST) (GlobalConfig, map[string]string, error) {
	var cfg GlobalConfig
	schema, err := hcl.Schema(&cfg)
	if err != nil {
		return cfg, nil, errors.Errorf("global config schema: %w", err)
	}
	envars := parseEnvars()
	config.InjectEnvars(schema, ast, "CACHEW", envars)

	// First pass: preserve unknown ${VAR} references so we can extract "state".
	preserving := hcl.WithDefaultTransformer(func(s string) string {
		return os.Expand(s, func(key string) string {
			if v, ok := envars[key]; ok {
				return v
			}
			return "${" + key + "}"
		})
	})
	if err := hcl.UnmarshalAST(ast, &cfg, hcl.HydratedImplicitBlocks(true), preserving); err != nil {
		return cfg, nil, errors.Errorf("load global config: %w", err)
	}

	// Inject state directory as CACHEW_STATE for provider config expansion.
	envars["CACHEW_STATE"] = cfg.State
	// Also inject CACHEW_URL
	if envars["CACHEW_URL"] == "" {
		envars["CACHEW_URL"] = cfg.URL
	}

	// Second pass: re-expand now that CACHEW_STATE is available.
	cfg = GlobalConfig{}
	expanding := hcl.WithDefaultTransformer(func(s string) string {
		return os.Expand(s, func(key string) string { return envars[key] })
	})
	if err := hcl.UnmarshalAST(ast, &cfg, hcl.HydratedImplicitBlocks(true), expanding); err != nil {
		return cfg, nil, errors.Errorf("load global config: %w", err)
	}

	return cfg, envars, nil
}

func parseEnvars() map[string]string {
	envars := map[string]string{}
	for _, env := range os.Environ() {
		if key, value, ok := strings.Cut(env, "="); ok {
			envars[key] = value
		}
	}
	return envars
}
