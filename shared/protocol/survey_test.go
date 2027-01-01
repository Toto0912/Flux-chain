package protocol

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestSurveyScope(t *testing.T) {
	h := Hello{Session: Session{ID: ID()}, Challenge: ID()}
	c, e := NewAESCrypto("survey")
	if e != nil {
		t.Fatal(e)
	}
	var pages []SurveyPage
	if err := SendSurvey(h, "maintenance-2", &Survey{Configuration: strings.Repeat("x", surveyBytes*2)}, func(x any) error {
		if _, err := Encode(c, x, ReplyLimit); err != nil {
			return err
		}
		pages = append(pages, x.(SurveyPage))
		return nil
	}); err != nil || len(pages) != 3 {
		t.Fatal(err)
	}
	for _, fault := range []string{"", "incomplete", "wrong challenge", "wrong batch", "out of order", "length", "other session"} {
		i := 0
		_, e := ReceiveSurvey(h, "maintenance-2", func(out any) error {
			if i >= len(pages) {
				return ErrInvalid
			}
			p := pages[i]
			if i == 1 {
				switch fault {
				case "incomplete":
					return ErrInvalid
				case "wrong challenge":
					p.Challenge = ID()
				case "wrong batch":
					p.Batch = "other"
				case "other session":
					p.ID = ID()
				case "length":
					p.Size++
				case "out of order":
					p = pages[0]
				}
			}
			i++
			b, _ := json.Marshal(p)
			return Decode(b, out)
		})
		if (e == nil) != (fault == "") {
			t.Fatal(fault, e)
		}
	}
}
