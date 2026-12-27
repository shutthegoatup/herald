package heralddrover_test

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shutthegoatup/drover"
	"github.com/shutthegoatup/drover/drovermigrate"
	"github.com/shutthegoatup/drover/droverpg"

	"github.com/shutthegoatup/herald/email"
	"github.com/shutthegoatup/herald/heralddrover"
	"github.com/shutthegoatup/herald/smtp2go"
)

// A Mailer's sends run on a drover queue of their own, and smtp2go's events on another. The
// workers stop on SIGINT or SIGTERM: drover lets running sends finish for its
// ShutdownTimeout, and herald records each. An email is never sent twice; one cut short by
// a process that exits is unknown.
func Example_mailer() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	pool, err := pgxpool.New(ctx, "postgres://localhost/app")
	if err != nil {
		log.Fatal(err)
	}
	d, err := droverpg.New(pool, droverpg.Config{})
	if err != nil {
		log.Fatal(err)
	}
	dm, err := drovermigrate.New(pool, drovermigrate.Config{})
	if err != nil {
		log.Fatal(err)
	}
	if err := dm.Migrate(ctx); err != nil {
		log.Fatal(err)
	}
	sender, err := email.NewSender(email.Options{
		Host: "smtp.example.com", Username: "app", Password: os.Getenv("SMTP_PASSWORD"),
	})
	if err != nil {
		log.Fatal(err)
	}
	queue := heralddrover.NewEmail(d, heralddrover.Config{})
	events := heralddrover.NewEmailEvents(d, heralddrover.Config{})
	m, err := email.NewMailer(pool, email.MailerConfig{Queue: queue, EventQueue: events, Sender: sender})
	if err != nil {
		log.Fatal(err)
	}
	if err := m.Migrate(ctx); err != nil {
		log.Fatal(err)
	}
	if err := queue.Declare(ctx, m, heralddrover.DeclareOptions{RateLimit: 10, RatePeriod: time.Second}); err != nil {
		log.Fatal(err)
	}
	if err := events.Declare(ctx, m.EventApplier(), heralddrover.DeclareOptions{}); err != nil {
		log.Fatal(err)
	}
	// A send runs up to the Mailer's SendLimit, 2 minutes: let one under way finish on
	// shutdown, and then give the Mailer's ShutdownGrace and record room before exiting.
	worker := drover.NewWorker(d, drover.WorkerConfig{ShutdownTimeout: 2 * time.Minute, StuckTimeout: 30 * time.Second})
	queue.Register(worker, m)
	events.Register(worker, m.EventApplier())

	// smtp2go's webhook, set up with a bearer Authorization header holding the secret.
	callbacks, err := smtp2go.Handler(m, smtp2go.Config{Secret: os.Getenv("SMTP2GO_WEBHOOK_SECRET")})
	if err != nil {
		log.Fatal(err)
	}
	http.Handle("POST /callbacks/smtp2go", callbacks)
	go func() { log.Print(http.ListenAndServe(":8080", nil)) }()
	done := make(chan error, 1)
	go func() { done <- worker.Run(ctx) }()

	if _, err := m.Send(ctx, "acme", email.Message{
		From: "Alerts <alerts@example.com>", To: "ada@example.org", Subject: "Disk full", Text: "The disk is full.",
	}, email.SendOptions{}); err != nil {
		log.Fatal(err)
	}

	if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
}
