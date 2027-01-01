package handoff

import (
	"testing"
	"time"
)

func testRelease() Release {
	v := Release{From: Source, Version: Version, Schema: Schema, Backend: Hash("go"), Frontend: Hash("vite"), Files: map[string]string{}}
	for _, f := range []string{"VERSION", "install.sh", "panel_install.sh", "docker-compose-v4.yml", "docker-compose-v6.yml", "gost.sql", "2.0.0.sql", "schema-1.9.9.tsv", "schema.tsv", "migration-2.0.0.json", "gost-linux-amd64", "gost-linux-arm64", "flux-migrate-linux-amd64", "flux-migrate-linux-arm64"} {
		v.Files[f] = Hash(f)
	}
	return v
}

func TestResumeOriginalStepAcrossWeekend(t *testing.T) {
	pkg := testRelease()
	s := Site{Batch: "change19", Deployment: Hash("site"), Release: Hash(pkg)}
	key := "test-node"
	q, e := s.Issue(key, 3, Ready, s.Deployment, s.Release)
	if e != nil {
		t.Fatal(e)
	}
	q.Sent = time.Now().Add(-72 * time.Hour).UnixMilli()
	q.Seal = q.seal(key)
	x, e := q.Answer(key, Hash("host"), "arm64", "instance", Hash("ready facts"), pkg)
	if e != nil || x.Check(key, pkg, q) != nil {
		t.Fatal("the same step is still current", e)
	}
	next, e := s.Issue(key, 3, Freeze, Hash(x), Hash("isolation"))
	if e != nil {
		t.Fatal(e)
	}
	y, e := next.Answer(key, Hash("host"), "arm64", "instance", Hash("stop facts"), pkg)
	if e != nil || !y.Follows(x) || x.Check(key, pkg, next) == nil {
		t.Fatal("wrong step admitted", e)
	}
	for _, field := range []string{"batch", "host", "instance", "arch", "input", "role", "step"} {
		t.Run(field, func(t *testing.T) {
			z := y
			switch field {
			case "batch":
				z.Request.Batch = "other"
			case "host":
				z.Host = Hash("another host")
			case "instance":
				z.Instance = "another"
			case "arch":
				z.Architecture = "amd64"
			case "input":
				z.Request.Input = Hash("stale")
			case "role":
				z.Request.Node = 4
			case "step":
				z.Request.Step = Commit
			}
			if z.Follows(x) || z.Check(key, pkg, next) == nil {
				t.Fatal("unexpected record accepted")
			}
		})
	}
}

func TestFrozenRequiresBothRolesAndEveryOriginal(t *testing.T) {
	pkg := testRelease()
	s := Site{Batch: "maintenance7", Deployment: Hash("installer"), Release: Hash(pkg)}
	keys := map[int64]string{0: "test-panel", 1: "test-local", 2: "test-exit"}
	f := Frozen{Site: s, Package: pkg, Database: "fixture", Server: "origin", Plan: Hash("plan"), Backup: Hash("backup"), Isolation: "isolate-70", Ready: map[int64]Result{}, Stopped: map[int64]Result{}}
	for n, key := range keys {
		host, arch := Hash("entry"), "amd64"
		if n == 2 {
			host = Hash("exit")
			arch = "arm64"
		}
		q, e := s.Issue(key, n, Ready, s.Deployment, s.Release)
		if e != nil {
			t.Fatal(e)
		}
		x, e := q.Answer(key, host, arch, "", Hash(n), pkg)
		if e != nil {
			t.Fatal(e)
		}
		f.Ready[n] = x
		q, e = s.Issue(key, n, Freeze, Hash(x), Hash(f.Isolation))
		if e != nil {
			t.Fatal(e)
		}
		f.Stopped[n], e = q.Answer(key, host, arch, "", Hash(n), pkg)
		if e != nil {
			t.Fatal(e)
		}
	}
	f.SealWith(keys[0])
	if e := f.Check(keys); e != nil {
		t.Fatal(e)
	}
	v := f.Stopped[2]
	f.Stopped[2] = f.Stopped[1]
	f.SealWith(keys[0])
	if f.Check(keys) == nil {
		t.Fatal("duplicates cannot stand in for a missing host")
	}
	f.Stopped[2] = v
	delete(f.Ready, 0)
	f.SealWith(keys[0])
	if f.Check(keys) == nil {
		t.Fatal("the colocated panel requires a separate record")
	}
}

func TestDifferentKitRequiresNewBatch(t *testing.T) {
	pkg := testRelease()
	s := Site{Batch: "case77", Deployment: Hash("deployment"), Release: Hash(pkg)}
	q, _ := s.Issue("key", 1, Ready, s.Deployment, s.Release)
	v, e := q.Answer("key", Hash("host"), "amd64", "", Hash("facts"), pkg)
	if e != nil {
		t.Fatal(e)
	}
	pkg.Files["install.sh"] = Hash("replacement")
	if v.Check("key", pkg, q) == nil {
		t.Fatal("same version, different files")
	}
	pkg = testRelease()
	pkg.Version = "2.0.1"
	if pkg.Check() == nil {
		t.Fatal("later minor upgrade accepted")
	}
}
