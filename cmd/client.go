package cmd

import (
	"crypto/rand"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/spf13/cobra"

	"github.com/resonatehq/resonate-on-nats/internal"
)

const clientVersion = "2026-04-01"

type Envelope struct {
	Kind string          `json:"kind"`
	Head Head            `json:"head"`
	Data json.RawMessage `json:"data"`
}

type Head struct {
	CorrID  string `json:"corrId"`
	Version string `json:"version"`
	Auth    string `json:"auth,omitempty"`
	Origin  string `json:"resonate:origin,omitempty"`
	Status  int    `json:"status,omitempty"`
}

type clientAction struct {
	Kind string          `json:"kind"`
	Data json.RawMessage `json:"data"`
}

type clientValue struct {
	Headers map[string]string `json:"headers,omitempty"`
	Data    string            `json:"data,omitempty"`
}

func newClientCorrID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("%x", b)
}

func addClientFlags(cmd *cobra.Command) {
	cmd.PersistentFlags().String("nats-url", nats.DefaultURL, "NATS server URL")
	cmd.PersistentFlags().String("auth-token", "", "Bearer token")
	cmd.PersistentFlags().String("origin", "default", "Request origin")
}

func getClientFlags(cmd *cobra.Command) (natsURL, origin, authToken string) {
	natsURL, _ = cmd.Flags().GetString("nats-url")
	origin, _ = cmd.Flags().GetString("origin")
	authToken, _ = cmd.Flags().GetString("auth-token")
	return
}

// send publishes req to resonate.requests.{b64(origin)} and waits for a reply.
func send(natsURL, origin, authToken string, req Envelope) (Envelope, error) {
	nc, err := nats.Connect(natsURL)
	if err != nil {
		return Envelope{}, fmt.Errorf("connect: %w", err)
	}
	defer nc.Drain() //nolint:errcheck

	inbox := nats.NewInbox()
	sub, err := nc.SubscribeSync(inbox)
	if err != nil {
		return Envelope{}, err
	}
	defer sub.Unsubscribe() //nolint:errcheck

	req.Head.CorrID = newClientCorrID()
	req.Head.Version = clientVersion
	req.Head.Auth = authToken
	req.Head.Origin = origin

	body, err := json.Marshal(req)
	if err != nil {
		return Envelope{}, err
	}

	msg := &nats.Msg{
		Subject: internal.PublishSubject(origin),
		Data:    body,
		Header:  nats.Header{},
	}
	msg.Header.Set("Resonate-Reply-To", inbox)

	if err := nc.PublishMsg(msg); err != nil {
		return Envelope{}, err
	}

	resp, err := sub.NextMsg(30 * time.Second)
	if err != nil {
		return Envelope{}, err
	}

	var env Envelope
	if err := json.Unmarshal(resp.Data, &env); err != nil {
		return Envelope{}, err
	}

	if env.Head.Status >= 400 {
		return env, fmt.Errorf("server error: status %d", env.Head.Status)
	}

	return env, nil
}

func printResponse(resp Envelope, err error) error {
	if err != nil {
		if resp.Kind != "" {
			b, _ := json.MarshalIndent(resp, "", "  ")
			fmt.Fprintln(os.Stderr, string(b))
		}
		return err
	}
	b, _ := json.MarshalIndent(resp, "", "  ")
	fmt.Println(string(b))
	return nil
}

func parseKeyValues(ss []string) map[string]string {
	m := make(map[string]string)
	for _, s := range ss {
		k, v, _ := strings.Cut(s, "=")
		m[k] = v
	}
	return m
}
