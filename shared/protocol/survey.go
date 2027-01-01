package protocol

import (
	"encoding/json"
	"regexp"

	"github.com/Toto0912/Flux-chain/shared/protocol/nft"
)

// A survey is only requested during a version cutover. It is passed over the
// authenticated channel and kept in memory, never in a panel response or log.
// No plan secrets, probe keys, session credentials or netfilter tokens.
const BatchHeader = "X-FluxChain-Maintenance-Batch"

var validBatch = regexp.MustCompile("^[A-Za-z0-9_-]{1,64}$")

func ValidBatch(b string) bool { return validBatch.MatchString(b) }

type ArchiveProof struct {
	Batch    string `json:"batch"`
	Instance string `json:"instance"`
	Node     int64  `json:"node"`
	Digest   string `json:"digest"`
}
type Survey struct {
	Legacy                      *ArchiveProof `json:",omitempty"`
	Boot, Namespace, Capability string
	Addresses                   []string
	Problem                     string `json:",omitempty"`
	Configuration               string `json:",omitempty"`
	Items                       []SurveyItem
	Tail                        []nft.UsageBatch `json:",omitempty"`
	Floors                      map[string]Floor `json:",omitempty"`
}
type Floor struct{ Revision, Epoch int64 }
type SurveyItem struct {
	Archived              bool   `json:",omitempty"`
	LegacyBinding         string `json:",omitempty"`
	LegacyEpoch           int64  `json:",omitempty"`
	Resource              string
	Owner                 nft.OwnerRef
	Revision, Epoch       int64
	Family                int
	Listen                nft.EndpointAddr
	Protocol, Role, State string
	Hash                  string
	Kernel                string       `json:",omitempty"`
	Meter                 *SurveyMeter `json:",omitempty"`
}
type SurveyMeter struct {
	Binding              string
	Epoch, Last, Ack     int64
	D, U, ExtraD, ExtraU uint64
}

const surveyBytes = 72 << 10
const surveyLimit = 16 << 20

type SurveyPage struct {
	ID, Batch, Challenge string
	Offset, Size         int
	Body                 []byte
}

// Keep individual messages below the normal encrypted frame limit, including
// the two base64 encodings. A partial inventory has no decision authority.
func SendSurvey(h Hello, batch string, x *Survey, send func(any) error) error {
	if !ValidBatch(batch) || x == nil || h.ID == "" || h.Challenge == "" {
		return ErrInvalid
	}
	b, e := json.Marshal(x)
	if e != nil || len(b) > surveyLimit {
		return ErrInvalid
	}
	for i := 0; i < len(b); i += surveyBytes {
		if e = send(SurveyPage{h.ID, batch, h.Challenge, i, len(b), b[i:min(len(b), i+surveyBytes)]}); e != nil {
			return e
		}
	}
	return nil
}
func ReceiveSurvey(h Hello, batch string, read func(any) error) (*Survey, error) {
	if !ValidBatch(batch) || h.ID == "" || h.Challenge == "" {
		return nil, ErrInvalid
	}
	var b []byte
	size := 0
	for {
		var p SurveyPage
		if read(&p) != nil || p.ID != h.ID || p.Batch != batch || p.Challenge != h.Challenge || p.Offset != len(b) || p.Size < 1 || p.Size > surveyLimit || len(p.Body) != min(surveyBytes, p.Size-len(b)) || size > 0 && p.Size != size {
			return nil, ErrInvalid
		}
		size = p.Size
		b = append(b, p.Body...)
		if len(b) == size {
			break
		}
	}
	var v *Survey
	if Decode(b, &v) != nil || v == nil {
		return nil, ErrInvalid
	}
	return v, nil
}
