package service

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	wire "github.com/Toto0912/Flux-chain/shared/protocol"
	"github.com/go-gost/x/internal/util/panelurl"
)

var settlementClient = panelurl.NewHTTPClient(5 * time.Second)

// FitsSettlement measures the encrypted HTTP body, including the fresh
// transport envelope. A final check also runs when the request is sent.
func FitsSettlement(s wire.Settlement) bool {
	if httpAESCrypto == nil {
		return false
	}
	b, e := json.Marshal(s)
	if e != nil {
		return false
	}
	_, e = wire.Encode(httpAESCrypto, wire.NewReport("00000000000000000000000000000000", wire.Settle, b), wire.SettleLimit)
	return e == nil
}
func SendSettlement(ctx context.Context, s wire.Settlement) (wire.SettlementACK, error) {
	var zero wire.SettlementACK
	if httpAESCrypto == nil || s.Validate() != nil {
		return zero, wire.ErrInvalid
	}
	b, err := json.Marshal(s)
	if err != nil {
		return zero, err
	}
	req, err := buildReportRequest(ctx, wire.Settle, b, "FluxChain-Settlement/1")
	if err != nil {
		return zero, errReportUnconfirmed
	}
	resp, err := settlementClient.Do(req)
	if err != nil {
		return zero, errReportUnconfirmed
	}
	defer resp.Body.Close()
	if !confirmsReport(req, resp) || reportSession.Load() != req.Header.Get(wire.SessionHeader) {
		return zero, errReportUnconfirmed
	}
	if resp.StatusCode == http.StatusConflict && wire.Single(resp.Header, "X-FluxChain-Accounting") == "rolled-back" {
		return zero, errors.New("settlement rolled back")
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, wire.SettleLimit+1))
	var result wire.SettlementResult
	if err != nil || len(data) > wire.SettleLimit || resp.StatusCode != http.StatusOK || wire.Strict(data, &result) != nil || result.Reason != "" || result.ACK == nil || !result.ACK.Matches(s) {
		return zero, errReportUnconfirmed
	}
	return *result.ACK, nil
}
