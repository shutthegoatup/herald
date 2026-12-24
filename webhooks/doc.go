// Package webhooks sends webhooks as the Standard Webhooks specification describes:
// https://github.com/standard-webhooks/standard-webhooks/blob/main/spec/standard-webhooks.md
//
// [Sign] signs a message with the official library's symmetric (v1) scheme, once for each
// of an endpoint's secrets so that a consumer part-way through a rotation can verify it. A
// [Sender] posts it, connecting only to public addresses and following no redirect, and says
// what the answer means in the spec's terms: delivered, failed, throttled, or gone for good.
// [Retry] says when to try again, on the spec's schedule.
//
// The package keeps no state. Storing messages, attempts and endpoints is the caller's.
package webhooks
