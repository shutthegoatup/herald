package postmark_test

import (
	"log"
	"net/http"
	"os"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/shutthegoatup/herald"
	"github.com/shutthegoatup/herald/email"
	"github.com/shutthegoatup/herald/postmark"
)

// Postmark's SMTP relay takes a server token as both username and password. Each email is
// sent through postmark.Sender, so that Postmark's webhooks name it.
func Example() {
	token := os.Getenv("POSTMARK_SERVER_TOKEN")
	relay, err := email.NewSender(email.Options{Host: "smtp.postmarkapp.com", Username: token, Password: token})
	if err != nil {
		log.Fatal(err)
	}
	var (
		pool          *pgxpool.Pool
		sends, events herald.Queue
	)
	// Unsuppress clears Postmark's suppression of an address with herald's, and Sweep asks
	// Postmark what came of an email whose webhooks were lost.
	api, err := postmark.NewAPI(postmark.APIConfig{Token: token})
	if err != nil {
		log.Fatal(err)
	}
	m, err := herald.NewMailer(pool, herald.MailerConfig{
		Queue: sends, EventQueue: events, Sender: postmark.Sender(relay), ProviderSuppressions: api, Lookup: api,
	})
	if err != nil {
		log.Fatal(err)
	}
	// The webhook's URL holds the secret as its password:
	// https://herald:<secret>@example.com/callbacks/postmark.
	callbacks, err := postmark.Handler(m, postmark.Config{Secret: os.Getenv("POSTMARK_WEBHOOK_SECRET")})
	if err != nil {
		log.Fatal(err)
	}
	http.Handle("POST /callbacks/postmark", callbacks)
}
