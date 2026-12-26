package heralddrover_test

import (
	"context"
	"errors"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shutthegoatup/drover"

	"github.com/shutthegoatup/herald"
	"github.com/shutthegoatup/herald/email"
	"github.com/shutthegoatup/herald/heralddrover"
)

// A Mailer's sends run on a drover queue of their own. The workers stop on SIGINT or
// SIGTERM: drover lets running sends finish for its ShutdownTimeout, and herald records
// each. An email is never sent twice; one cut short by a process that exits is unknown.
func Example_mailer() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	pool, err := pgxpool.New(ctx, "postgres://localhost/app")
	if err != nil {
		log.Fatal(err)
	}
	d, err := drover.New(pool, drover.Config{})
	if err != nil {
		log.Fatal(err)
	}
	if err := d.Migrate(ctx); err != nil {
		log.Fatal(err)
	}
	sender, err := email.NewSender(email.Options{
		Host: "smtp.example.com", Username: "app", Password: os.Getenv("SMTP_PASSWORD"),
	})
	if err != nil {
		log.Fatal(err)
	}
	queue := heralddrover.NewEmail(d, heralddrover.Config{})
	m, err := herald.NewMailer(pool, herald.MailerConfig{Queue: queue, Sender: sender})
	if err != nil {
		log.Fatal(err)
	}
	if err := m.Migrate(ctx); err != nil {
		log.Fatal(err)
	}
	if err := queue.DeclareEmail(ctx, m, 10, time.Second); err != nil {
		log.Fatal(err)
	}
	// A send runs up to the Mailer's SendLimit, 2 minutes: let one under way finish on
	// shutdown, and then give the Mailer's ShutdownGrace and record room before exiting.
	worker := drover.NewWorker(d, drover.WorkerConfig{ShutdownTimeout: 2 * time.Minute, StuckTimeout: 30 * time.Second})
	queue.Register(worker, m)
	done := make(chan error, 1)
	go func() { done <- worker.Run(ctx) }()

	if _, err := m.Send(ctx, "acme", email.Message{
		From: "Alerts <alerts@example.com>", To: "ada@example.org", Subject: "Disk full", Text: "The disk is full.",
	}, herald.SendOptions{}); err != nil {
		log.Fatal(err)
	}

	if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
}
