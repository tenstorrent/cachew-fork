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
	"github.com/tenstorrent/internal-cachew/internal/httputil"
	"github.com/tenstorrent/internal-cachew/internal/jobscheduler"
	"github.com/tenstorrent/internal-cachew/internal/logging"
	"github.com/tenstorrent/internal-cachew/internal/metadatadb"
	metadatas3 "github.com/tenstorrent/internal-cachew/internal/metadatadb/s3"
	"github.com/tenstorrent/internal-cachew/internal/metrics"
	"github.com/tenstorrent/internal-cachew/internal/opa"
	"github.com/tenstorrent/internal-cachew/internal/reaper"
	"github.com/tenstorrent/internal-cachew/internal/repoauthz"
	"github.com/tenstorrent/internal-cachew/internal/s3client"
	"github.com/tenstorrent/internal-cachew/internal/spool"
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
	UpstreamBackoff        time.Duration `hcl:"upstream-backoff,optional" default:"1m" help:"Cooldown after an upstream 429 with missing or invalid Retry-After; must be positive."`
	UpstreamBackoffMax     time.Duration `hcl:"upstream-backoff-max,optional" default:"15m" help:"Longest cooldown after an upstream 429, whatever its Retry-After; raised to upstream-backoff when lower."`
	ShutdownReadinessDelay time.Duration `hcl:"shutdown-readiness-delay,optional" default:"5s" help:"Delay between flipping readiness to 503 on SIGTERM and starting graceful shutdown."`
	// ShutdownTimeout must be less than terminationGracePeriodSeconds minus ShutdownReadinessDelay.
	//
	// Otherwise the kubelet sends SIGKILL before Shutdown returns.
	ShutdownTimeout time.Duration `hcl:"shutdown-timeout,optional" default:"150s" help:"Maximum time to wait for in-flight requests to drain on graceful shutdown."`
	// RequiresAuthTTL is global rather than per-strategy: the git routes, the
	// object API and the module proxy share one Authorizer, so the verdict they
	// share can only have one lifetime.
	RequiresAuthTTL  time.Duration       `hcl:"requires-auth-ttl,optional" default:"15m" help:"How long the per-repo 'upstream requires authentication' verdict is cached before being re-probed anonymously."`
	SchedulerConfig  jobscheduler.Config `hcl:"scheduler,block"`
	LoggingConfig    logging.Config      `hcl:"log,block"`
	MetricsConfig    metrics.Config      `hcl:"metrics,block"`
	GitCloneConfig   gitclone.Config     `hcl:"git-clone,block"`
	SpoolConfig      spool.Config        `hcl:"spool,block"`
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

	// MutexProfileFraction sets the mutex contention sample rate (1/N events) for /debug/pprof/mutex.
	//
	// 0 disables sampling. It only controls sampling; Pprof decides whether /admin/pprof/* is mounted.
	MutexProfileFraction int `help:"Mutex contention profile sample rate (1/N events). 0 disables mutex profiling." env:"MUTEX_PROFILE_FRACTION" default:"100"`

	// Pprof mounts the /admin/pprof/* profiling endpoints on the main listener.
	//
	// Off by default: nothing cachew itself serves or calls needs them, and they expose runtime internals.
	Pprof bool `help:"Mount the /admin/pprof/ profiling endpoints on the main listener." env:"CACHEW_PPROF" default:"false"`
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

	configureProcess(logger, cli.MutexProfileFraction, globalConfig.UpstreamBackoff, globalConfig.UpstreamBackoffMax)

	// tracing.New is a no-op when OTEL_EXPORTER_OTLP_ENDPOINT is unset, so it is safe without a collector.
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

	// The scheduler has its own context so workers keep running while HTTP handlers drain on shutdown.
	//
	// It is cancelled explicitly after server.Shutdown completes.
	schedulerCtx, cancelScheduler := context.WithCancel(context.WithoutCancel(ctx))
	schedulerProvider := jobscheduler.NewProvider(schedulerCtx, globalConfig.SchedulerConfig)

	spoolProvider := spool.NewProvider(ctx, globalConfig.SpoolConfig, func(err error) {
		logger.WarnContext(ctx, "Failed to release spooled response", "error", err)
	})

	cr, mr, sr := newRegistries(schedulerProvider, gitManagerProvider, tokenManagerProvider, s3ClientProvider,
		globalConfig.RequiresAuthTTL, spoolProvider)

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

	fatalIfError(ctx, logger, checkHermitForwardTarget(providersConfigHCL, envars, globalConfig.Bind), "Failed to load config")

	mux, err := newMux(ctx, &shuttingDown, cr, mr, sr, providersConfigHCL, envars, telemetry.totals, cli.Pprof)
	fatalIfError(ctx, logger, err, "Failed to load config")

	// One compiled policy gates both listeners, so the metrics port cannot end
	// up on a different (or no) policy from the main mux.
	authorizer, err := opa.New(ctx, globalConfig.OPAConfig)
	fatalIfError(ctx, logger, err, "Failed to initialise OPA middleware")

	fatalIfError(ctx, logger, telemetry.metrics.ServeMetrics(ctx, authorizer.Middleware), "Failed to start metrics server")
	fatalIfError(ctx, logger, startGitHubAppPollers(ctx, tokenManagerProvider), "Failed to start GitHub App pollers")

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

	// Stop new work at shutdown; cancelScheduler below tears down after in-flight jobs drain.
	drainSchedulerIntake(schedulerProvider)

	gracefulShutdown(ctx, logger, server, &shuttingDown, spoolProvider, globalConfig.ShutdownReadinessDelay,
		globalConfig.ShutdownTimeout)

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

// gracefulShutdown fails readiness and waits readinessDelay for load balancers to drain.
//
// It then runs http.Server.Shutdown bounded by shutdownTimeout.
func gracefulShutdown(
	ctx context.Context,
	logger *slog.Logger,
	server *http.Server,
	shuttingDown *atomic.Bool,
	spools spool.Provider,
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
	// Spool fills feed in-flight responses, so they are only cancelled once the server has drained.
	if registry, err := spools(); err == nil {
		registry.Close()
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
	spoolProvider spool.Provider,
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
	strategy.RegisterArtifactory(sr, spoolProvider)
	strategy.RegisterGitHubReleases(sr, tokenManagerProvider, spoolProvider)
	strategy.RegisterHermit(sr, spoolProvider)
	strategy.RegisterHost(sr, spoolProvider)
	strategy.RegisterHTTPProxy(sr, spoolProvider)
	strategy.RegisterOCI(sr, spoolProvider)
	git.Register(sr, scheduler, cloneManagerProvider, tokenManagerProvider, spoolProvider, repoAuthorizer)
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

func newMux(ctx context.Context, shuttingDown *atomic.Bool, cr *cache.Registry, mr *metadatadb.Registry, sr *strategy.Registry, providersConfigHCL *hcl.AST, vars map[string]string, totals *transfer.Totals, pprofEnabled bool) (http.Handler, error) {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /_liveness", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("OK")) //nolint:errcheck
	})

	// readiers is filled by config.Load below; the /_readiness closure captures it before the server starts.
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

	if pprofEnabled {
		handlePprof(mux)
	}

	handler, loaded, err := config.Load(ctx, cr, mr, sr, providersConfigHCL, mux, vars)
	if err != nil {
		return nil, errors.Errorf("load config: %w", err)
	}
	readiers = loaded

	return handler, nil
}

func handlePprof(mux *http.ServeMux) {
	mux.Handle("/admin/pprof/", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.URL.Path = "/debug/pprof/" + r.URL.Path[len("/admin/pprof/"):]
		http.DefaultServeMux.ServeHTTP(w, r)
	}))
}

// A default hermit forward reaches whatever holds 127.0.0.1:8080, so refuse to start when that is not this server.
func checkHermitForwardTarget(providers *hcl.AST, vars map[string]string, bind string) error {
	for _, entry := range providers.Entries {
		block, ok := entry.(*hcl.Block)
		if !ok || block.Name != "strategy" || len(block.Labels) == 0 || block.Labels[0] != "hermit" {
			continue
		}
		if hermitGitHubBaseURL(block, vars) != strategy.DefaultHermitGitHubBaseURL || bindServesLoopback8080(bind) {
			continue
		}
		return errors.Errorf("%s: strategy hermit forwards GitHub release requests to %s, but bind is %q; "+
			"set github-base-url to a URL that reaches this server's /github.com route",
			block.Pos, strategy.DefaultHermitGitHubBaseURL, bind)
	}
	return nil
}

func hermitGitHubBaseURL(block *hcl.Block, vars map[string]string) string {
	baseURL := strategy.DefaultHermitGitHubBaseURL
	for _, entry := range block.Body {
		attr, ok := entry.(*hcl.Attribute)
		if !ok || attr.Key != "github-base-url" {
			continue
		}
		baseURL = ""
		if value, ok := attr.Value.(*hcl.String); ok {
			baseURL = os.Expand(value.Str, func(key string) string { return vars[key] })
		}
	}
	return baseURL
}

// Unparseable binds and host names count as serving it: the listener reports those itself.
func bindServesLoopback8080(bind string) bool { //nolint:privatedoc // explains why unknowns pass
	host, port, err := net.SplitHostPort(bind)
	if err != nil {
		return true
	}
	if port != "8080" {
		return false
	}
	if host == "" || host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip == nil || ip.IsUnspecified() || ip.Equal(net.IPv4(127, 0, 0, 1))
}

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

func extractPathPrefix(path string) string {
	if path == "" || path == "/" {
		return ""
	}
	trimmed := strings.TrimPrefix(path, "/")
	prefix, _, _ := strings.Cut(trimmed, "/")
	return prefix
}

// startGitHubAppPollers refreshes GitHub App installations and polls the rate limit in the background, when a GitHub
// App is configured.
func startGitHubAppPollers(ctx context.Context, provider githubapp.TokenManagerProvider) error {
	manager, err := provider()
	if err != nil {
		return errors.Wrap(err, "create GitHub App token manager")
	}
	if manager != nil {
		go manager.RunInstallationRefresh(ctx, func(err error) {
			logging.FromContext(ctx).WarnContext(ctx, "Failed to refresh GitHub App installations", "error", err)
		})
		go githubapp.NewRateLimitPoller(manager, 0).Run(ctx, func(err error) {
			logging.FromContext(ctx).WarnContext(ctx, "Failed to poll GitHub rate limit", "error", err)
		})
	}
	return nil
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

	// Reject before OPA so policies can't be bypassed with encoded dot segments.
	handler = httputil.RejectTraversal(handler)

	// Add standard otelhttp middleware
	handler = otelhttp.NewMiddleware(metricsConfig.ServiceName,
		otelhttp.WithMeterProvider(otel.GetMeterProvider()),
		otelhttp.WithTracerProvider(otel.GetTracerProvider()),
	)(handler)

	handler = logging.Middleware(handler, logConfig)

	logger := logging.FromContext(ctx)
	// Strip cancellation so SIGTERM doesn't abort in-flight handlers; Server.Shutdown waits for them.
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

func configureProcess(logger *slog.Logger, mutexProfileFraction int, upstreamBackoff, upstreamBackoffMax time.Duration) {
	// Enable mutex sampling for /admin/pprof/mutex.
	//
	// With --pprof the endpoints are mounted on the main listener via net/http/pprof; OPA gates external access.
	runtime.SetMutexProfileFraction(mutexProfileFraction)

	// All strategies using http.DefaultTransport share per-host and per-credential 429 cooldowns.
	//
	// Origin metrics sit below the cooldowns so requests rejected during a cooldown are not counted.
	http.DefaultTransport = httputil.NewBackoffTransport(metrics.NewOriginTransport(http.DefaultTransport), upstreamBackoff, upstreamBackoffMax, logger) //nolint:reassign
}

// loadGlobalConfig unmarshals the global config from HCL in two passes.
//
// The first resolves "state", which is injected as CACHEW_STATE to expand other defaults such as mirror-root.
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
	if cfg.UpstreamBackoff <= 0 {
		return cfg, nil, errors.New("upstream-backoff must be positive")
	}
	// Keeps configs that set only a long upstream-backoff valid.
	cfg.UpstreamBackoffMax = max(cfg.UpstreamBackoffMax, cfg.UpstreamBackoff)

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
