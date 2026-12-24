package webhooks_test

import (
	"context"
	"fmt"
	"time"

	"github.com/shutthegoatup/herald/webhooks"
)

func Example() {
	sender := webhooks.NewSender(webhooks.Options{UserAgent: "example-webhooks/1"})
	endpoint := webhooks.Endpoint{URL: "https://example.com/webhooks", Secrets: []string{webhooks.NewSecret()}}
	message := webhooks.Message{ID: "msg_1", Body: []byte(`{"type":"thing.created","data":{"id":"1"}}`)}

	for failures := 0; ; {
		res := sender.Send(context.Background(), endpoint, message)
		switch res.Outcome {
		case webhooks.Delivered:
			return
		case webhooks.Gone:
			// Disable the endpoint: it asked for no more.
			return
		case webhooks.Refused:
			// Tell whoever set the endpoint up; no retry can reach it.
			return
		case webhooks.Cancelled:
			// Shutting down: send it again later, without counting this attempt.
			return
		}
		failures++
		wait, ok := webhooks.DefaultRetry().Next(failures, res.RetryAfter)
		if !ok {
			// The schedule is spent: the message has failed.
			return
		}
		time.Sleep(wait) // A real sender schedules the attempt rather than sleeping.
	}
}

func ExampleSign() {
	h, err := webhooks.Sign("msg_p5jXN8AQM9LWM0D4loKWxJek", time.Unix(1614265330, 0), []byte(`{"test": 2432232314}`),
		[]string{"whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw"})
	if err != nil {
		panic(err)
	}
	fmt.Println(h.Get("webhook-signature"))
	// Output: v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE=
}
