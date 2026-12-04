package redis

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	"github.com/alicebob/miniredis/v2"
	goredis "github.com/redis/go-redis/v9"
)

func TestServiceProbesAndLogsAFailedConnection(t *testing.T) {
	server := miniredis.RunT(t)
	host, port, _ := strings.Cut(server.Addr(), ":")
	number, _ := strconv.Atoi(port)
	container, err := build(t, &Config{Host: host, Port: uint16(number)}, &recordingLogger{}, Register(nil))
	if err != nil {
		t.Fatal(err)
	}
	service, err := gioc.Get[*Service](container, ServiceToken)
	if err != nil || service.Probe(t.Context()) != nil {
		t.Fatalf("service %v: %v", service, err)
	}
	var checker react.IHealthChecker = service
	server.Close()
	if checker.Probe(t.Context()) == nil {
		t.Fatal("a stopped server was healthy")
	}

	logger := &recordingLogger{}
	if _, err = build(t, &Config{Host: "127.0.0.1", Port: 1, Password: "top-secret", ConnectTimeout: react.Duration(time.Second)}, logger, Register(nil)); err == nil {
		t.Fatal("an unreachable server was accepted")
	}
	logged := logger.logged()
	if len(logged) != 1 || !strings.Contains(logged[0], "Redis connection failed") || strings.Contains(logged[0], "top-secret") {
		t.Fatalf("logged %v", logged)
	}
	if (*Service)(nil).Probe(t.Context()) == nil {
		t.Fatal("a nil service was healthy")
	}
}

func newMiniredisService(t *testing.T) (*miniredis.Miniredis, *Service) {
	t.Helper()
	server, container := newMiniredisContainer(t, nil)
	service, err := gioc.Get[*Service](container, ServiceToken)
	if err != nil {
		t.Fatal(err)
	}
	return server, service
}

func TestServiceReadsAndWritesStrings(t *testing.T) {
	server, service := newMiniredisService(t)
	ctx := t.Context()
	if err := service.Set(ctx, "greeting", "hello", time.Minute); err != nil {
		t.Fatal(err)
	}
	if value, found, err := service.Get(ctx, "greeting"); err != nil || !found || value != "hello" {
		t.Fatalf("Get = %q, %v, %v; want hello, true", value, found, err)
	}
	if ttl := server.TTL("greeting"); ttl != time.Minute {
		t.Fatalf("ttl %s, want 1m", ttl)
	}
	if value, found, err := service.Get(ctx, "absent"); err != nil || found || value != "" {
		t.Fatalf("Get of a missing key = %q, %v, %v; want not found", value, found, err)
	}
	if set, err := service.SetIfNotExists(ctx, "greeting", "other", 0); err != nil || set {
		t.Fatalf("SetIfNotExists of an existing key = %v, %v; want false", set, err)
	}
	if set, err := service.SetIfNotExists(ctx, "flag", true, 0); err != nil || !set {
		t.Fatalf("SetIfNotExists of a new key = %v, %v; want true", set, err)
	}
	if value, found, err := service.GetBool(ctx, "flag"); err != nil || !found || !value {
		t.Fatalf("GetBool = %v, %v, %v; want true, true", value, found, err)
	}
	if _, found, err := service.GetBool(ctx, "absent"); err != nil || found {
		t.Fatalf("GetBool of a missing key = %v, %v; want not found", found, err)
	}
	if _, _, err := service.GetBool(ctx, "greeting"); err == nil {
		t.Fatal("GetBool of a non-boolean succeeded")
	}
	if err := service.Delete(ctx, "greeting", "flag"); err != nil || server.Exists("greeting") || server.Exists("flag") {
		t.Fatalf("Delete: %v; keys %v", err, server.Keys())
	}
	if err := service.Delete(ctx); err != nil {
		t.Fatalf("Delete of no keys: %v", err)
	}
}

func TestServiceManagesSets(t *testing.T) {
	_, service := newMiniredisService(t)
	ctx := t.Context()
	if added, err := service.Add(ctx, "colors", "red", "green", "red"); err != nil || added != 2 {
		t.Fatalf("Add = %d, %v; want 2", added, err)
	}
	if added, err := service.Add(ctx, "colors"); err != nil || added != 0 {
		t.Fatalf("Add of no members = %d, %v; want 0", added, err)
	}
	if size, err := service.Size(ctx, "colors"); err != nil || size != 2 {
		t.Fatalf("Size = %d, %v; want 2", size, err)
	}
	if found, err := service.IncludesOne(ctx, "colors", "green"); err != nil || !found {
		t.Fatalf("IncludesOne = %v, %v; want true", found, err)
	}
	if found, err := service.IncludesMany(ctx, "colors", "red", "blue"); err != nil || !slices.Equal(found, []bool{true, false}) {
		t.Fatalf("IncludesMany = %v, %v; want [true false]", found, err)
	}
	if dropped, err := service.Drop(ctx, "colors", "red", "blue"); err != nil || dropped != 1 {
		t.Fatalf("Drop = %d, %v; want 1", dropped, err)
	}
	if dropped, err := service.Drop(ctx, "colors"); err != nil || dropped != 0 {
		t.Fatalf("Drop of no members = %d, %v; want 0", dropped, err)
	}
}

func TestServiceScanPagesLazily(t *testing.T) {
	server, service := newMiniredisService(t)
	ctx := t.Context()
	want := make([]string, 0, 12)
	for index := range 12 {
		key := "item:" + strconv.Itoa(index)
		want = append(want, key)
		if err := server.Set(key, "x"); err != nil {
			t.Fatal(err)
		}
	}
	if err := server.Set("other", "x"); err != nil {
		t.Fatal(err)
	}
	var got []string
	for key, err := range service.Scan(ctx, "item:*", 5) {
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, key)
	}
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(slices.Compact(got), want) {
		t.Fatalf("Scan = %v, want %v", got, want)
	}

	before := server.CommandCount()
	for _, err := range service.Scan(ctx, "*", 1) {
		if err != nil {
			t.Fatal(err)
		}
		break
	}
	if sent := server.CommandCount() - before; sent != 1 {
		t.Fatalf("stopping after the first key sent %d commands, want one SCAN", sent)
	}
}

func TestServiceHelpersUseTheCallersContext(t *testing.T) {
	_, service := newMiniredisService(t)
	// The service's own context ends when shutdown begins; requests that are
	// still draining keep working on their own contexts.
	service.Stop()
	if err := service.Set(t.Context(), "draining", "ok", 0); err != nil {
		t.Fatalf("Set after the service context ended: %v", err)
	}
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := service.Set(cancelled, "key", "value", 0); !errors.Is(err, context.Canceled) {
		t.Fatalf("Set on a cancelled context = %v, want context.Canceled", err)
	}
	if _, _, err := service.Get(cancelled, "draining"); !errors.Is(err, context.Canceled) {
		t.Fatalf("Get on a cancelled context = %v, want context.Canceled", err)
	}
	failures := 0
	for key, err := range service.Scan(cancelled, "*", 10) {
		if !errors.Is(err, context.Canceled) || key != "" {
			t.Fatalf("Scan on a cancelled context yielded %q, %v; want context.Canceled", key, err)
		}
		failures++
	}
	if failures != 1 {
		t.Fatalf("Scan yielded %d failures, want 1", failures)
	}
}

func TestServiceHelpersFailOnAClosedClient(t *testing.T) {
	_, service := newMiniredisService(t)
	if err := service.Client().Close(); err != nil {
		t.Fatal(err)
	}
	if err := service.Set(t.Context(), "key", "value", 0); !errors.Is(err, goredis.ErrClosed) {
		t.Fatalf("Set on a closed client = %v, want ErrClosed", err)
	}
	if _, err := service.Size(t.Context(), "set"); !errors.Is(err, goredis.ErrClosed) {
		t.Fatalf("Size on a closed client = %v, want ErrClosed", err)
	}
	if err := service.Probe(t.Context()); err == nil {
		t.Fatal("a closed client was healthy")
	}
}

func TestServiceScanVisitsEveryClusterPrimary(t *testing.T) {
	server := miniredis.RunT(t)
	client, err := (&Config{Addresses: []string{server.Addr()}, Cluster: true}).NewClient()
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	service := &Service{client: client}
	for _, key := range []string{"{a}:1", "{b}:2"} {
		if err = service.Set(t.Context(), key, "x", 0); err != nil {
			t.Fatal(err)
		}
	}
	var got []string
	for key, err := range service.Scan(t.Context(), "*", 10) {
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, key)
	}
	slices.Sort(got)
	if !slices.Equal(got, []string{"{a}:1", "{b}:2"}) {
		t.Fatalf("cluster Scan = %v", got)
	}
}
