package redis

import (
	"context"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
	"github.com/alicebob/miniredis/v2"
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
	if err != nil || service.Probe(context.Background()) != nil {
		t.Fatalf("service %v: %v", service, err)
	}
	var checker react.IHealthChecker = service
	server.Close()
	if checker.Probe(context.Background()) == nil {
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
}
