package auth

import (
	"strings"
	"testing"
	"time"
)

// Emitted by v1.2.7 on a disposable database. No live accounts or keys.
const SampleKey = "test-only-123456789-abcdefghijklmnopqrstuvwxyz"
const SamplePassword = "p2$tVk-hRfXRBJjsHklzqLDXQ$PMxJAGnnNLxGmR2_4TaqZTZKG-tP9fUyg6X6KsrwCWo"
const SampleToken = "eyJ0eXAiOiJKV1QiLCJhbGciOiJIbWFjU0hBMjU2In0.eyJzdWIiOiIxIiwiY3JlZGVudGlhbCI6IlA5elhLcXI3cFFsNldMcU8xaThIRldhd1YzM2pRLVJhdHBVRUh3dUYxbzAiLCJyb2xlX2lkIjowLCJuYW1lIjoiZml4dHVyZSIsImV4cCI6MTgwNTY4ODg0MCwiaWF0IjoxNzk3OTEyODQwLCJ1c2VyIjoiZml4dHVyZSJ9.HmhnoKDcEFOdkPo7d1D6qzYuxyFMYCfDI4LPJpJ197k"

func TestJavaCredentialInterop(t *testing.T) {
	k, e := New(SampleKey)
	if e != nil || !Matches("temporary-fixture", SamplePassword) || Matches("invalid", SamplePassword) {
		t.Fatal("old p2")
	}
	at := time.Unix(1797912841, 0)
	claims, err := k.Parse(SampleToken, at)
	if err != nil || claims.Credential != k.credential("1", SamplePassword) || *claims.Role != 0 || claims.Name != "fixture" {
		t.Fatal("legacy token", err)
	}
	if _, err := k.Parse(SampleToken, at.Add(90*24*time.Hour)); err == nil {
		t.Fatal("expired token")
	}
	bad, _ := New("different-fixture")
	if _, err := bad.Parse(SampleToken, at); err == nil {
		t.Fatal("wrong key")
	}
	if k.EchoKey() != "479b72167a60d6922a0c225a3058563fd92cdfcd52ba49466020c3b7ac3da4aa" {
		t.Fatal("UDP key incompatible")
	}
	bot, err := k.SealBot("test-token")
	if err != nil {
		t.Fatal(err)
	}
	if val, err := k.OpenBot(bot); err != nil || val != "test-token" {
		t.Fatal(err)
	}
	if _, err := bad.OpenBot(bot); err == nil {
		t.Fatal("wrong bot key")
	}
	if !Initial(0, "!bootstrap") || Matches("!bootstrap", "!bootstrap") || !Initial(0, "init:") || !LegacyAdmin(0, legacy("admin_user")) || !Matches("init!", "init:"+Digest("init!")) {
		t.Fatal("initial markers")
	}
	pass := Hash("合成密码")
	if !strings.HasPrefix(pass, "p2$") || !Matches("合成密码", pass) || Matches("other", pass) {
		t.Fatal("p2 mismatch")
	}
}
