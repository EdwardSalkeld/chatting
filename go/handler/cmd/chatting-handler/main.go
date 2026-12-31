package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/EdwardSalkeld/chatting/go/handler/internal/bbmb"
	handlerconfig "github.com/EdwardSalkeld/chatting/go/handler/internal/config"
	githubconnector "github.com/EdwardSalkeld/chatting/go/handler/internal/connectors/github"
	"github.com/EdwardSalkeld/chatting/go/handler/internal/connectors/heartbeat"
	"github.com/EdwardSalkeld/chatting/go/handler/internal/connectors/imap"
	"github.com/EdwardSalkeld/chatting/go/handler/internal/connectors/maintenance"
	reminderconnector "github.com/EdwardSalkeld/chatting/go/handler/internal/connectors/reminder"
	"github.com/EdwardSalkeld/chatting/go/handler/internal/connectors/schedule"
	"github.com/EdwardSalkeld/chatting/go/handler/internal/connectors/telegram"
	"github.com/EdwardSalkeld/chatting/go/handler/internal/contracts"
	"github.com/EdwardSalkeld/chatting/go/handler/internal/dispatch"
	"github.com/EdwardSalkeld/chatting/go/handler/internal/egress"
	"github.com/EdwardSalkeld/chatting/go/handler/internal/metrics"
	"github.com/EdwardSalkeld/chatting/go/handler/internal/personalinbox"
	"github.com/EdwardSalkeld/chatting/go/handler/internal/reminders"
	handlerruntime "github.com/EdwardSalkeld/chatting/go/handler/internal/runtime"
	"github.com/EdwardSalkeld/chatting/go/handler/internal/schedules"
	"github.com/EdwardSalkeld/chatting/go/handler/internal/secrets"
	sqlitestate "github.com/EdwardSalkeld/chatting/go/handler/internal/state/sqlite"
	"github.com/EdwardSalkeld/chatting/go/handler/internal/webhooks"
	"github.com/EdwardSalkeld/chatting/go/handler/internal/workitems"
)

// Completed tasks keep their Telegram attachments this long before cleanup.
const telegramAttachmentCleanupGrace = 7 * 24 * time.Hour

// version is stamped by the Nix build with -X; other builds report "dev".
var version = "dev"

var ghLookPath = exec.LookPath

type runner interface {
	Run(ctx context.Context) error
}

type runnerFactory func(ctx context.Context, config handlerconfig.Config) (runner, error)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	os.Exit(runWithFactory(ctx, os.Args[1:], os.Stdout, os.Stderr, newRuntimeRunner))
}

func runWithFactory(ctx context.Context, args []string, stdout io.Writer, stderr io.Writer, newRunner runnerFactory) int {
	flags := flag.NewFlagSet("chatting-handler", flag.ContinueOnError)
	flags.SetOutput(stderr)
	showVersion := flags.Bool("version", false, "print version and exit")
	configPath := flags.String("config", "", "Path to JSON config file.")
	if err := flags.Parse(args); err != nil {
		return 2
	}

	if *showVersion {
		fmt.Fprintln(stdout, version)
		return 0
	}

	config, err := handlerconfig.LoadFile(*configPath)
	if err != nil {
		fmt.Fprintf(stderr, "config error: %v\n", err)
		return 2
	}
	if len(config.UnknownKeys) > 0 {
		log.Printf("ERROR handler_config_unknown_keys keys=%s: IGNORED. A mistyped key leaves its setting at the default; fix or remove these",
			strings.Join(config.UnknownKeys, ","))
	}

	runner, err := newRunner(ctx, config)
	if err != nil {
		fmt.Fprintf(stderr, "runtime setup error: %v\n", err)
		return 2
	}
	if err := runner.Run(ctx); err != nil {
		fmt.Fprintf(stderr, "runtime error: %v\n", err)
		return 1
	}
	return 0
}

func newRuntimeRunner(ctx context.Context, config handlerconfig.Config) (_ runner, err error) {
	adapter, err := bbmb.NewAdapter(config.BBMBAddress)
	if err != nil {
		return nil, err
	}
	var closers []closer
	defer func() {
		if err != nil {
			closeAll(closers)
		}
	}()
	store, err := sqlitestate.Open(ctx, config.DBPath)
	if err != nil {
		return nil, err
	}
	store.ResolveRunsWith(githubconnector.RunPullRequests(nil))
	closers = append(closers, store)
	personal, err := newPersonalInbox(config, adapter)
	if err != nil {
		return nil, err
	}
	if personal != nil {
		closers = append(closers, personal.Store)
	}
	dispatcher, emailSender, err := buildDispatcher(config)
	if err != nil {
		return nil, err
	}
	errorEmailRecipient := resolveErrorEmailRecipient(config)
	engine, err := egress.New(store, dispatcher, egress.Config{
		AllowedChannels: config.AllowedEgressChannels,
		OnCompletion: func(ctx context.Context, message contracts.EgressQueueMessage) error {
			if !config.TelegramEnabled {
				return nil
			}
			eligibleAfter := time.Now().UTC().Add(telegramAttachmentCleanupGrace)
			_, err := store.MarkTelegramTaskAttachmentsEligible(ctx, message.TaskID, eligibleAfter)
			return err
		},
		OnDrop: func(ctx context.Context, message contracts.EgressQueueMessage, reasonCode string) {
			// The engine already logs a loud line for every error-class drop; this hook
			// is only the operator alert. Correctable attachment validation failures
			// are returned synchronously to the executor and should not produce one
			// email per bad draft. It sends SMTP directly (not via the egress engine)
			// so it cannot recurse into another drop.
			if shouldNotifyEgressDrop(reasonCode) {
				sendEgressDispatchErrorEmail(ctx, emailSender, errorEmailRecipient, message, reasonCode)
			}
		},
	})
	if err != nil {
		return nil, err
	}
	metricRecorder := metrics.New(time.Time{}, nil)
	metricRecorder.SetSQLitePath(config.DBPath)
	metricRecorder.OldestOpenTaskAge = store.OldestOpenTaskAge
	connectors := []handlerruntime.Connector{heartbeat.New(nil)}
	var secretService *secrets.Service
	if config.SecretsWorkspaceRoot != "" || config.SecretsPublicBaseURL != "" {
		secretService, err = secrets.New(store, config.SecretsWorkspaceRoot, config.SecretsPublicBaseURL, config.SecretsWorkerURL)
		if err != nil {
			return nil, fmt.Errorf("secret requests: %w", err)
		}
		connectors = append(connectors, secretService)
	}
	if config.GitHubWebhookDeliveryEnabled {
		if os.Getenv(config.GitHubWebhookSecretEnv) == "" {
			return nil, fmt.Errorf("missing GitHub webhook secret env var: %s", config.GitHubWebhookSecretEnv)
		}
		connectors = append(connectors, webhooks.Connector{Store: store})
	}
	scheduleConnector, err := schedule.NewFromSource(schedule.NewStoreSource(store), nil)
	if err != nil {
		return nil, err
	}
	connectors = append(connectors, scheduleConnector)
	var imapConnector *imap.Connector
	if config.MaintenanceCron != "" {
		connector, err := maintenance.New(config.MaintenanceCron,
			config.RetentionDays,
			func(ctx context.Context) error {
				now := time.Now().UTC()
				cutoff := now.AddDate(0, 0, -config.RetentionDays)
				if imapConnector != nil {
					removed, err := imapConnector.PruneAttachments(cutoff)
					log.Printf("email_attachment_maintenance removed=%d err=%v", removed, err)
				}
				counts, err := store.PruneDiagnostics(ctx, cutoff)
				if err == nil {
					log.Printf("handler_database_maintenance counts=%v", counts)
				}
				return err
			}, nil)
		if err != nil {
			return nil, fmt.Errorf("maintenance schedule: %w", err)
		}
		connectors = append(connectors, connector)
	}
	reminderConnector, err := reminderconnector.New(
		reminderconnector.NewStoreSource(store),
		[]string{"This task was created as a one-off reminder. Carry out the stored prompt at the requested time and reply through the supplied channel."},
		nil,
		metricRecorder,
	)
	if err != nil {
		return nil, err
	}
	connectors = append(connectors, reminderConnector)
	if personal != nil && personal.Ledger != nil {
		connectors = append(connectors, personalinbox.CandidateConnector{Service: personal,
			BaseURL: fmt.Sprintf("http://127.0.0.1:%d", config.EgressHTTPPort)})
	}
	if config.IMAPHost != "" {
		password := os.Getenv(config.IMAPPasswordEnv)
		if password == "" {
			return nil, fmt.Errorf("missing IMAP password env var: %s", config.IMAPPasswordEnv)
		}
		connector, err := imap.New(imap.Config{
			Host:            config.IMAPHost,
			Port:            config.IMAPPort,
			Username:        config.IMAPUsername,
			Password:        password,
			Mailbox:         config.IMAPMailbox,
			SearchCriterion: config.IMAPSearch,
			AttachmentDir:   config.IMAPAttachmentDir,
			ContextRefs:     config.ContextRefs,
			UseSSL:          config.IMAPUseSSL,
		})
		if err != nil {
			return nil, err
		}
		connectors = append(connectors, connector)
		imapConnector = connector
	}
	if config.TelegramEnabled {
		token := os.Getenv(config.TelegramBotTokenEnv)
		if token == "" {
			return nil, fmt.Errorf("missing Telegram bot token env var: %s", config.TelegramBotTokenEnv)
		}
		telegramContextRefs := config.TelegramContextRefs
		if len(telegramContextRefs) == 0 {
			telegramContextRefs = config.ContextRefs
		}
		metricRecorder.EnableTelegram()
		connector, err := telegram.New(telegram.Config{
			BotToken:           token,
			APIBaseURL:         config.TelegramAPIBaseURL,
			PollTimeoutSeconds: config.TelegramPollTimeoutSeconds,
			AllowedChatIDs:     config.TelegramAllowedChatIDs,
			AllowedChannelIDs:  config.TelegramAllowedChannelIDs,
			ContextRefs:        telegramContextRefs,
			AttachmentRootDir:  config.TelegramAttachmentDir,
			ObserveChat:        store.RecordTelegramChat,
			ObservePoll:        metricRecorder.RecordTelegramPoll,
		})
		if err != nil {
			return nil, err
		}
		connectors = append(connectors, connector)
	}
	scheduleService := schedules.NewService(store)
	reminderService := reminders.NewService(store, metricRecorder)
	metricsServer, err := metrics.StartServer(metricRecorder, config.MetricsHost, config.MetricsPort, func(mux *http.ServeMux) {
		if secretService != nil {
			secretService.RegisterUI(mux)
		}
		schedules.RegisterRoutes(mux, scheduleService)
		schedules.RegisterUIRoutes(mux, scheduleService)
		reminders.RegisterRoutes(mux, reminderService)
		reminders.RegisterUIRoutes(mux, reminderService)
		// This server carries the handler's own pages as well as metrics, and
		// binds loopback. The page shows mail subjects, so that matters.
		if personal != nil {
			personalinbox.RegisterUIRoutes(mux, personal)
		}
	})
	if err != nil {
		return nil, err
	}
	closers = append(closers, metricsServer)
	// A dedicated loopback server for synchronous egress submits from the worker
	// reply script. Kept off the metrics mux on purpose: metrics may bind
	// 0.0.0.0 for scraping, but sending messages to the world must stay
	// loopback-only, like BBMB.
	egressServer, err := egress.StartHTTPServer("127.0.0.1", config.EgressHTTPPort, engine, func(result egress.Result) {
		metricRecorder.RecordEgressResult(result.Status, result.Reason)
	}, func(mux *http.ServeMux) {
		if secretService != nil {
			secretService.RegisterWorker(mux)
		}
		workitems.RegisterRoutes(mux, store)
		var creator workitems.TopicCreator
		if concrete, ok := dispatcher.(dispatch.Dispatcher); ok {
			creator, _ = concrete.TelegramSender.(workitems.TopicCreator)
		}
		(workitems.TelegramTopics{Store: store, Creator: creator,
			DefaultChatID:  config.TelegramWorkspaceForumChatID,
			AllowedChatIDs: config.TelegramAllowedChatIDs,
		}).RegisterRoutes(mux)
		webhooks.RegisterStatusRoutes(mux, store)
		webhooks.RegisterInstructionsRoutes(mux, store)
		if imapConnector != nil {
			imap.RegisterRetrieveRoute(mux, imapConnector)
		}
		if personal != nil {
			personal.RegisterRoutes(mux)
		}
	})
	if err != nil {
		return nil, err
	}
	closers = append(closers, egressServer)
	webhookServer, err := webhooks.StartServer(config.WebhookHTTPPort, []byte(os.Getenv(config.GitHubWebhookSecretEnv)), &webhooks.Filter{
		Store: store, Login: config.GitHubWebhookLogin, ReleaseRepositories: config.GitHubWebhookReleaseRepositories,
		SelfLogins:                config.GitHubWebhookSelfLogins,
		TrustedSenders:            config.GitHubWebhookTrustedSenders,
		DeliveryEnabled:           config.GitHubWebhookDeliveryEnabled,
		UnownedFailureAlertChatID: config.GitHubWebhookUnownedFailureAlertChatID,
		InstructionsRepository:    config.InstructionsRepository, InstructionsStore: store,
	})
	if err != nil {
		return nil, err
	}
	if webhookServer != nil {
		closers = append(closers, webhookServer)
	}
	runner, err := handlerruntime.NewRunner(config, adapter, store, connectors, metricRecorder)
	if err != nil {
		return nil, err
	}
	return &closingRunner{runner: runner, personal: personal, closers: closers}, nil
}

func buildDispatcher(config handlerconfig.Config) (egress.Dispatcher, dispatch.EmailSender, error) {
	dispatcher := dispatch.Dispatcher{}
	if config.SMTPHost != "" {
		password := ""
		if config.SMTPUsername != "" {
			password = os.Getenv(config.SMTPPasswordEnv)
			if password == "" {
				return nil, nil, fmt.Errorf("missing SMTP password env var: %s", config.SMTPPasswordEnv)
			}
		}
		sender, err := dispatch.NewSMTPEmailSender(dispatch.SMTPConfig{
			Host:        config.SMTPHost,
			Port:        config.SMTPPort,
			FromAddress: config.SMTPFrom,
			Username:    config.SMTPUsername,
			Password:    password,
			UseSSL:      config.SMTPUseSSL,
			StartTLS:    config.SMTPStartTLS,
			Timeout:     10 * time.Second,
		})
		if err != nil {
			return nil, nil, err
		}
		dispatcher.EmailSender = sender
	}
	if config.TelegramEnabled {
		token := os.Getenv(config.TelegramBotTokenEnv)
		if token == "" {
			return nil, nil, fmt.Errorf("missing Telegram bot token env var: %s", config.TelegramBotTokenEnv)
		}
		sender, err := dispatch.NewTelegramMessageSender(dispatch.TelegramConfig{
			BotToken:              token,
			APIBaseURL:            config.TelegramAPIBaseURL,
			Timeout:               10 * time.Second,
			AttachmentAllowedDirs: config.EgressAttachmentAllowedDirs,
		})
		if err != nil {
			return nil, nil, err
		}
		dispatcher.TelegramSender = sender
	}
	if _, err := ghLookPath("gh"); err == nil {
		dispatcher.GitHubSender = dispatch.NewGitHubIssueCommentSender(nil)
	}
	// A warning rather than a startup failure: the default allowlist names
	// channels most deployments never configure.
	if missing := dispatcher.UnconfiguredChannels(config.AllowedEgressChannels); len(missing) > 0 {
		log.Printf("handler_egress_channels_unconfigured channels=%s: allowed but no sender is configured; sends to them will be dropped as %s",
			strings.Join(missing, ","), dispatch.ReasonChannelNotConfigured)
	}
	return dispatcher, dispatcher.EmailSender, nil
}

func resolveErrorEmailRecipient(config handlerconfig.Config) string {
	for _, candidate := range []string{config.SMTPUsername, config.IMAPUsername} {
		if trimmed := strings.TrimSpace(candidate); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

// shouldNotifyEgressDrop avoids turning an executor-correctable attachment
// validation error into an operator email storm. The synchronous /egress
// response preserves the precise reason for the executor to act on.
func shouldNotifyEgressDrop(reasonCode string) bool {
	return !strings.HasPrefix(strings.TrimSpace(reasonCode), "telegram_attachment_")
}

// sendEgressDispatchErrorEmail notifies the operator that a single egress message was
// dropped (bad payload, unknown task, disallowed channel, or dispatch failure). The
// event has already been dropped so the handler keeps running; this is the visibility
// half of that trade-off.
func sendEgressDispatchErrorEmail(ctx context.Context, sender dispatch.EmailSender, recipient string, message contracts.EgressQueueMessage, reasonCode string) {
	if sender == nil || strings.TrimSpace(recipient) == "" {
		return
	}
	sequence := "None"
	if message.Sequence != nil {
		sequence = strconv.Itoa(*message.Sequence)
	}
	subject := "Chatting handler egress message dropped: " + reasonCode
	body := strings.Join([]string{
		"Message-handler dropped an egress message.",
		"task_id: " + message.TaskID,
		"envelope_id: " + message.EnvelopeID,
		"trace_id: " + message.TraceID,
		"event_id: " + message.EventID,
		"sequence: " + sequence,
		"event_kind: " + message.EventKind,
		"channel: " + message.Message.Channel,
		"target: " + message.Message.Target,
		"reason_code: " + reasonCode,
	}, "\n")
	if err := sender.Send(ctx, recipient, body, &subject); err != nil {
		log.Printf("egress_dispatch_error_email_failed task_id=%s event_id=%s reason=%s recipient=%s err=%v",
			message.TaskID, message.EventID, reasonCode, recipient, err)
	}
}

type closer interface {
	Close() error
}

// closeAll closes in reverse order of acquisition, so servers stop before the
// stores they read from.
func closeAll(closers []closer) {
	for i := len(closers) - 1; i >= 0; i-- {
		_ = closers[i].Close()
	}
}

type closingRunner struct {
	runner   runner
	personal *personalinbox.Service
	closers  []closer
}

func (runner *closingRunner) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stopped := make(chan struct{})
	if runner.personal != nil {
		go func() { defer close(stopped); runner.personal.Run(ctx) }()
	} else {
		close(stopped)
	}
	defer func() {
		cancel()
		<-stopped
		closeAll(runner.closers)
	}()
	return runner.runner.Run(ctx)
}
