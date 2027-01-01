package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"time"

	"github.com/Toto0912/Flux-chain/panel/internal/cutover"
	"github.com/Toto0912/Flux-chain/panel/internal/settings"
)

func healthURL(bind string) (string, error) {
	host, port, err := net.SplitHostPort(bind)
	if err != nil {
		return "", err
	}
	switch ip := net.ParseIP(host); {
	case host == "" || ip.IsUnspecified() && ip.To4() != nil:
		host = "127.0.0.1"
	case ip.IsUnspecified():
		host = "::1"
	}
	u := url.URL{Scheme: "http", Host: net.JoinHostPort(host, port), Path: "/flow/test"}
	return u.String(), nil
}

func health() error {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	endpoint, err := healthURL(settings.ListenAddress())
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, endpoint, nil)
	if err != nil {
		return err
	}
	client := http.Client{
		Transport:     &http.Transport{Proxy: nil, DisableKeepAlives: true},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return fmt.Errorf("health HTTP %d", resp.StatusCode)
	}
	return nil
}
func readEvidence(dst any) error {
	b, e := io.ReadAll(io.LimitReader(os.Stdin, (16<<20)+1))
	if e != nil || len(b) > 16<<20 || wire.Strict(b, dst) != nil {
		return errors.New("缺少有效的逐机交接材料")
	}
	return nil
}
func control(ctx context.Context, cfg settings.Config, args []string) error {
	req := cutover.Request{Action: "status"}
	if len(args) > 0 {
		req.Action = args[0]
		args = args[1:]
	}
	fs := flag.NewFlagSet("cutover", flag.ContinueOnError)
	var evidence bool
	fs.BoolVar(&evidence, "evidence", false, "read host receipts from standard input")
	fs.BoolVar(&req.Verified, "verified", false, "verified local deployment and admission")
	fs.StringVar(&req.Batch, "batch", "", "batch from migrate apply")
	fs.StringVar(&req.Review, "review", "", "digest from cutover status")
	fs.StringVar(&req.Isolation, "isolated", "", "reference confirming all previous writers and ingress are isolated")
	fs.StringVar(&req.Flows, "flows", "", "reference to verified business flows and metering")
	fs.BoolVar(&req.Partial, "partial", false, "only admit verified independent dependencies")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("invalid cutover arguments")
	}
	if evidence {
		if err := readEvidence(&req.Records); err != nil {
			return err
		}
	}
	return cutover.Invoke(ctx, cfg, req)
}
