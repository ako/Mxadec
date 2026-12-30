package cli

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/ako/mxadec/receiver"
)

func cmdReceive(env Env, args []string) error {
	fs := newFlagSet(env, "receive", "receive --out events.jsonl [--addr 127.0.0.1:8787] [--auth env:VAR] [--hmac env:VAR]")
	addr := fs.String("addr", "127.0.0.1:8787", "listen address")
	out := fs.String("out", "", "JSONL file to append received events to (required)")
	auth := fs.String("auth", "", "env:VAR holding the bearer token senders must present")
	hmacKey := fs.String("hmac", "", "env:VAR holding the key batches must be signed with")
	path := fs.String("path", "/v1/events", "URL path to accept events on")
	if _, err := parse(fs, args); err != nil {
		return err
	}
	if *out == "" {
		fs.Usage()
		return errUsage
	}
	r, err := receiver.New(*out)
	if err != nil {
		return err
	}
	if r.Token, err = fromEnvRef("--auth", *auth); err != nil {
		return err
	}
	key, err := fromEnvRef("--hmac", *hmacKey)
	if err != nil {
		return err
	}
	r.HMACKey = []byte(key)

	mux := http.NewServeMux()
	mux.Handle(*path, r)
	srv := &http.Server{Addr: *addr, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	ctx, stop := signal.NotifyContext(env.Ctx, syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		srv.Shutdown(sctx)
	}()
	fmt.Fprintf(env.Stderr, "adc receive: listening on http://%s%s, writing %s (%d events already there)\n", *addr, *path, *out, r.Seen())
	if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func fromEnvRef(flagName, ref string) (string, error) {
	if ref == "" {
		return "", nil
	}
	if !strings.HasPrefix(ref, "env:") {
		return "", fmt.Errorf("%s must be env:VAR, never the secret itself", flagName)
	}
	v := os.Getenv(strings.TrimPrefix(ref, "env:"))
	if v == "" {
		return "", fmt.Errorf("%s: environment variable %s is empty", flagName, strings.TrimPrefix(ref, "env:"))
	}
	return v, nil
}
