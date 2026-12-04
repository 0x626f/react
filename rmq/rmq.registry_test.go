package rmq

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/0x626f/react"
	"github.com/rabbitmq/amqp091-go"
)

func TestDeclareAppliesTopologyInDependencyOrder(t *testing.T) {
	channel := &fakeChannel{}
	service := fakeBroker(t, channel)
	if err := service.Declare(t.Context(), "documents", documents()); err != nil {
		t.Fatal(err)
	}
	want := []string{
		"queue documents.index.dlq",
		"exchange documents",
		"queue documents.index",
		"route documents>documents.index:document.created",
	}
	if got := channel.declarations(); !slices.Equal(got, want) {
		t.Fatalf("declared %v, want %v", got, want)
	}
}

func TestDeclareNamesBothOwnersOfAConflict(t *testing.T) {
	service := fakeBroker(t, &fakeChannel{})
	if err := service.Declare(t.Context(), "first", Topology{Queues: Queues(NewQueue("jobs").SetDurable(true))}); err != nil {
		t.Fatal(err)
	}
	err := service.Declare(t.Context(), "second", Topology{Queues: Queues(NewQueue("jobs"))})
	if !errors.Is(err, ErrTopologyConflict) {
		t.Fatalf("Declare() = %v, want ErrTopologyConflict", err)
	}
	for _, owner := range []string{`"first"`, `"second"`} {
		if message := err.Error(); !strings.Contains(message, owner) {
			t.Fatalf("error %q does not name %s", message, owner)
		}
	}
	if err = service.Declare(t.Context(), "third", Topology{Queues: Queues(NewQueue("jobs").SetDurable(true))}); err != nil {
		t.Fatalf("an equivalent declaration was rejected: %v", err)
	}
}

func TestDeclareReplacesAnOwnersPreviousDeclaration(t *testing.T) {
	service := fakeBroker(t, &fakeChannel{})
	if err := service.Declare(t.Context(), "first", Topology{Queues: Queues(NewQueue("jobs").SetDurable(true))}); err != nil {
		t.Fatal(err)
	}
	if err := service.Declare(t.Context(), "first", Topology{Queues: Queues(NewQueue("jobs"))}); err != nil {
		t.Fatalf("the owner could not change its own queue: %v", err)
	}
	if err := service.Declare(t.Context(), "second", Topology{Queues: Queues(NewQueue("jobs"))}); err != nil {
		t.Fatalf("the replacement was not recorded: %v", err)
	}
}

func TestDeclareKeepsThePreviousDeclarationWhenTheBrokerRejects(t *testing.T) {
	refusal := errors.New("precondition failed")
	channel := &fakeChannel{rejected: map[string]error{"queue broken": refusal}}
	service := fakeBroker(t, channel)
	if err := service.Declare(t.Context(), "owner", Topology{Queues: Queues(NewQueue("jobs"))}); err != nil {
		t.Fatal(err)
	}
	if err := service.Declare(t.Context(), "owner", Topology{Queues: Queues(NewQueue("broken"))}); !errors.Is(err, refusal) {
		t.Fatalf("Declare() = %v, want the broker's error", err)
	}
	if shot := service.registry["owner"]; len(shot.queues) != 1 || shot.queues[0].Name != "jobs" {
		t.Fatalf("registry holds %+v", shot)
	}
	if err := service.Declare(t.Context(), "fresh", Topology{Queues: Queues(NewQueue("broken"))}); !errors.Is(err, refusal) {
		t.Fatalf("Declare() = %v", err)
	}
	if _, kept := service.registry["fresh"]; kept {
		t.Fatal("a rejected declaration stayed in the registry")
	}
}

func TestReapplyRestoresTheWholeRegistryOnTheNewConnection(t *testing.T) {
	channel := &fakeChannel{}
	service := fakeBroker(t, channel)
	for owner, topology := range map[string]Topology{
		"documents": documents(),
		"jobs":      {Queues: Queues(NewQueue("jobs"))},
	} {
		if err := service.Declare(t.Context(), owner, topology); err != nil {
			t.Fatal(err)
		}
	}
	before := len(channel.declarations())
	if err := service.reapplyTopology(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := len(channel.declarations()) - before; got != 5 {
		t.Fatalf("reapplied %d declarations, want 5 (%v)", got, channel.declarations())
	}
}

func TestPublishingToARegisteredExchangeWaitsForTheTopology(t *testing.T) {
	service := fakeBroker(t, &fakeChannel{})
	if err := service.Declare(t.Context(), "documents", documents()); err != nil {
		t.Fatal(err)
	}
	if err := service.checkTopology("documents", "x"); err != nil {
		t.Fatalf("a ready service refused: %v", err)
	}
	service.markRestarting()
	if err := service.checkTopology("documents", "x"); !errors.Is(err, ErrTopologyNotReady) {
		t.Fatalf("checkTopology(exchange) = %v, want ErrTopologyNotReady", err)
	}
	if err := service.checkTopology("", "documents.index"); !errors.Is(err, ErrTopologyNotReady) {
		t.Fatalf("checkTopology(queue) = %v, want ErrTopologyNotReady", err)
	}
	if err := service.checkTopology("unregistered", "x"); err != nil {
		t.Fatalf("an unregistered exchange was refused: %v", err)
	}
}

func TestDeclareDuringAReconnectWaitsWithoutBlockingTheReapplication(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		channel := &fakeChannel{}
		service := fakeBroker(t, channel)
		if !service.markRestarting() {
			t.Fatal("the service was not ready")
		}
		declared := make(chan error, 1)
		go func() { declared <- service.Declare(t.Context(), "jobs", Topology{Queues: Queues(NewQueue("jobs"))}) }()
		synctest.Wait()
		// The reconnect reapplies the registry, then the service is ready.
		// This deadlocked when Declare held declareMu while it waited.
		reapplied := make(chan error, 1)
		go func() { reapplied <- service.reapplyTopology(t.Context()) }()
		synctest.Wait()
		select {
		case err := <-reapplied:
			if err != nil {
				t.Fatal(err)
			}
		default:
			t.Fatal("the reapplication is blocked by a waiting Declare")
		}
		service.markReady()
		if err := <-declared; err != nil {
			t.Fatal(err)
		}
		if !slices.Contains(channel.declarations(), "queue jobs") || !service.Readiness().Topology {
			t.Fatalf("declared %v, readiness %+v", channel.declarations(), service.Readiness())
		}
	})
}

func TestDeclareRetriesWhenTheConnectionWasLostUnnoticed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		channel := &fakeChannel{}
		service := fakeBroker(t, channel)
		service.reconnectRequests = make(chan struct{}, 1)
		lost := true
		service.open = func() (IChannel, error) {
			if lost {
				return nil, errConnectionLost
			}
			return channel, nil
		}
		declared := make(chan error, 1)
		go func() { declared <- service.Declare(t.Context(), "jobs", Topology{Queues: Queues(NewQueue("jobs"))}) }()
		synctest.Wait()
		if !service.Restarting() {
			t.Fatal("a lost connection did not request a reconnect")
		}
		if _, recorded := service.registry["jobs"]; recorded {
			t.Fatal("a failed declaration stayed in the registry")
		}
		lost = false
		service.markReady()
		if err := <-declared; err != nil {
			t.Fatalf("Declare() after the reconnect = %v", err)
		}
	})
}

func TestReadinessReportsConnectionAndTopologySeparately(t *testing.T) {
	service := fakeBroker(t, &fakeChannel{})
	if got := service.Readiness(); !got.Connection || !got.Topology {
		t.Fatalf("ready service: %+v", got)
	}
	service.unapplied = map[string]bool{"jobs": false}
	if got := service.Readiness(); !got.Connection || got.Topology {
		t.Fatalf("rejected owner: %+v", got)
	}
	service.unapplied = nil
	service.markRestarting()
	if got := service.Readiness(); got.Connection || got.Topology {
		t.Fatalf("recovering service: %+v", got)
	}
}

func TestReapplyIsolatesAnOwnerTheBrokerRejects(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		channel := &fakeChannel{}
		service := fakeBroker(t, channel)
		service.Config = &ModuleConfig{RetryDelay: react.Duration(time.Second)}
		for owner, queue := range map[string]string{"broken": "locked", "healthy": "jobs"} {
			if err := service.Declare(t.Context(), owner, Topology{Queues: Queues(NewQueue(queue))}); err != nil {
				t.Fatal(err)
			}
		}
		// After a reconnect the broker refuses one owner's queue.
		channel.mu.Lock()
		channel.rejected = map[string]error{"queue locked": errors.New("resource locked")}
		channel.mu.Unlock()
		go service.repair()
		if err := service.reapplyTopology(t.Context()); err != nil {
			t.Fatalf("a rejected owner failed the reapplication: %v", err)
		}
		if err := service.checkTopology("", "jobs"); err != nil {
			t.Fatalf("the healthy owner is blocked: %v", err)
		}
		if err := service.checkTopology("", "locked"); !errors.Is(err, ErrTopologyNotReady) {
			t.Fatalf("the rejected owner = %v, want ErrTopologyNotReady", err)
		}
		if got := service.Readiness(); !got.Connection || got.Topology {
			t.Fatalf("readiness = %+v", got)
		}
		// The broker accepts it again: the repair loop reapplies it.
		channel.mu.Lock()
		channel.rejected = nil
		channel.mu.Unlock()
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if got := service.Readiness(); !got.Topology {
			t.Fatalf("readiness after the repair = %+v", got)
		}
		if err := service.checkTopology("", "locked"); err != nil {
			t.Fatalf("the repaired owner = %v", err)
		}
	})
}

func TestRepairSurvivesAReconnectDuringItsPause(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		channel := &fakeChannel{}
		service := fakeBroker(t, channel)
		service.Config = &ModuleConfig{RetryDelay: react.Duration(time.Second)}
		if err := service.Declare(t.Context(), "locked", Topology{Queues: Queues(NewQueue("locked"))}); err != nil {
			t.Fatal(err)
		}
		channel.mu.Lock()
		channel.rejected = map[string]error{"queue locked": errors.New("resource locked")}
		channel.mu.Unlock()
		go service.repair()
		if err := service.reapplyTopology(t.Context()); err != nil {
			t.Fatal(err)
		}
		// A second reconnect while the repair loop sleeps, still rejected.
		time.Sleep(500 * time.Millisecond)
		service.markRestarting()
		if err := service.reapplyTopology(t.Context()); err != nil {
			t.Fatal(err)
		}
		service.markReady()
		channel.mu.Lock()
		channel.rejected = nil
		channel.mu.Unlock()
		time.Sleep(3 * time.Second)
		synctest.Wait()
		if !service.Readiness().Topology {
			t.Fatalf("the owner was never repaired: %+v", service.Readiness())
		}
	})
}

func TestAConnectionLevelRejectionFailsTheDeclaration(t *testing.T) {
	hard := &amqp091.Error{Code: amqp091.CommandInvalid, Reason: "unknown exchange type", Server: true}
	channel := &fakeChannel{rejected: map[string]error{"exchange typo": hard}}
	service := fakeBroker(t, channel)
	err := service.Declare(t.Context(), "typo", Topology{Exchanges: Exchanges(NewExchange("typo").SetKind("topics"))})
	if !errors.Is(err, hard) {
		t.Fatalf("Declare() = %v, want the broker's rejection", err)
	}
	if _, recorded := service.registry["typo"]; recorded {
		t.Fatal("a rejected declaration stayed in the registry")
	}
}

func TestAConnectionLevelRejectionIsSkippedOnLaterReconnects(t *testing.T) {
	channel := &fakeChannel{}
	service := fakeBroker(t, channel)
	for owner, topology := range map[string]Topology{
		"delayed": {Exchanges: Exchanges(NewExchange("delayed").SetKind("x-delayed-message"))},
		"healthy": {Queues: Queues(NewQueue("jobs"))},
	} {
		if err := service.Declare(t.Context(), owner, topology); err != nil {
			t.Fatal(err)
		}
	}
	// The broker restarted without the plugin: the exchange closes the
	// connection.
	channel.mu.Lock()
	channel.rejected = map[string]error{"exchange delayed": &amqp091.Error{Code: amqp091.CommandInvalid, Server: true}}
	channel.mu.Unlock()
	if err := service.reapplyTopology(t.Context()); err == nil {
		t.Fatal("a reapplication that lost its connection succeeded")
	}
	before := len(channel.declarations())
	if err := service.reapplyTopology(t.Context()); err != nil {
		t.Fatalf("the next connection was taken down again: %v", err)
	}
	if got := channel.declarations()[before:]; !slices.Equal(got, []string{"queue jobs"}) {
		t.Fatalf("reapplied %v, want only the healthy owner", got)
	}
	if err := service.checkTopology("delayed", "x"); !errors.Is(err, ErrTopologyNotReady) {
		t.Fatalf("the rejected owner = %v", err)
	}
	// The owner declares again once the plugin is back.
	channel.mu.Lock()
	channel.rejected = nil
	channel.mu.Unlock()
	if err := service.Declare(t.Context(), "delayed", Topology{Exchanges: Exchanges(NewExchange("delayed").SetKind("x-delayed-message"))}); err != nil {
		t.Fatal(err)
	}
	if !service.Readiness().Topology {
		t.Fatalf("readiness = %+v", service.Readiness())
	}
}

func TestRetainMembersForgetsTheirRejections(t *testing.T) {
	service := fakeBroker(t, &fakeChannel{})
	service.registry = map[string]snapshot{"Source[a]": {}, "Source[b]": {}}
	service.unapplied = map[string]bool{"Source[a]": false}
	service.retainMembers("Source", []string{"Source[b]"})
	if len(service.unapplied) != 0 || len(service.registry) != 1 {
		t.Fatalf("registry %v, unapplied %v", service.registry, service.unapplied)
	}
	if !service.Readiness().Topology {
		t.Fatal("a removed member still blocks the topology")
	}
}

func TestReconnectReappliesTheRegistryBeforeTheServiceIsReady(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service := fakeBroker(t, nil)
		service.Logger = &recordingLogger{}
		service.Config = &ModuleConfig{RetryDelay: react.Duration(time.Second)}
		service.reconnectRequests = make(chan struct{}, 1)
		service.dial = func(context.Context, *ModuleConfig, string) (IConnection, error) { return &fakeConnection{}, nil }
		var readyWhileDeclaring []bool
		channel := &fakeChannel{}
		service.open = func() (IChannel, error) {
			readyWhileDeclaring = append(readyWhileDeclaring, !service.Restarting())
			return channel, nil
		}
		if err := service.Declare(t.Context(), "jobs", Topology{Queues: Queues(NewQueue("jobs"))}); err != nil {
			t.Fatal(err)
		}
		readyWhileDeclaring = nil
		service.markRestarting()
		service.reconnect()
		if !slices.Equal(readyWhileDeclaring, []bool{false}) {
			t.Fatalf("the registry was applied with readiness %v, want once before ready", readyWhileDeclaring)
		}
		if got := service.Readiness(); !got.Connection || !got.Topology {
			t.Fatalf("readiness %+v", got)
		}
	})
}

func TestReapplyReportsARejectionOncePerReason(t *testing.T) {
	channel := &fakeChannel{}
	service := fakeBroker(t, channel)
	logger := &recordingLogger{}
	service.Logger = logger
	if err := service.Declare(t.Context(), "broken", Topology{Queues: Queues(NewQueue("locked"))}); err != nil {
		t.Fatal(err)
	}
	refuse := func(reason string) {
		channel.mu.Lock()
		channel.rejected = map[string]error{"queue locked": errors.New(reason)}
		channel.mu.Unlock()
	}
	refuse("resource locked")
	for range 3 {
		if err := service.reapplyTopology(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if got := len(logger.logged()); got != 1 {
		t.Fatalf("reported %d times, want once: %v", got, logger.logged())
	}
	refuse("precondition failed")
	if err := service.reapplyTopology(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := len(logger.logged()); got != 2 {
		t.Fatalf("a new reason was reported %d times in all, want 2", got)
	}
}

func TestReapplyDoesNotRestoreAMemberRemovedMeanwhile(t *testing.T) {
	channel := &fakeChannel{}
	service := fakeBroker(t, channel)
	for member, queue := range map[string]string{"0": "first", "1": "second"} {
		if err := service.declare(t.Context(), memberOwner("Source", member), Topology{Queues: Queues(NewQueue(queue))}); err != nil {
			t.Fatal(err)
		}
	}
	// While the registry is reapplied, the source stops returning its second
	// member, and the broker refuses that member's queue.
	channel.rejected = map[string]error{"queue second": &amqp091.Error{Code: amqp091.PreconditionFailed, Recover: true, Server: true}}
	channel.declaring = func(call string) {
		if call == "queue first" {
			service.retainMembers("Source", []string{memberOwner("Source", "0")})
		}
	}
	if err := service.reapplyTopology(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(service.unapplied) != 0 || len(service.rejections) != 0 {
		t.Fatalf("unapplied %v, rejections %v; want both empty", service.unapplied, service.rejections)
	}
	if !service.Readiness().Topology {
		t.Fatal("a removed member blocks the topology")
	}
}

func TestRepairRetriesAConnectionLevelRejectionAtTheLongestBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		channel := &fakeChannel{}
		service := fakeBroker(t, channel)
		service.Config = &ModuleConfig{RetryDelay: react.Duration(time.Second)}
		if err := service.Declare(t.Context(), "delayed", Topology{Exchanges: Exchanges(NewExchange("delayed").SetKind("x-delayed-message"))}); err != nil {
			t.Fatal(err)
		}
		channel.mu.Lock()
		channel.rejected = map[string]error{"exchange delayed": &amqp091.Error{Code: amqp091.CommandInvalid, Server: true}}
		channel.mu.Unlock()
		_ = service.reapplyTopology(t.Context())
		if !service.unapplied["delayed"] {
			t.Fatalf("unapplied %v, want a connection-level rejection", service.unapplied)
		}
		// The plugin is back; nothing declares the owner again.
		channel.accept()
		go service.repair()
		time.Sleep(2 * time.Minute)
		synctest.Wait()
		if got := service.Readiness(); !got.Topology {
			t.Fatalf("readiness after the repair = %+v", got)
		}
		if err := service.checkTopology("delayed", "x"); err != nil {
			t.Fatalf("the repaired owner = %v", err)
		}
	})
}

func TestDeclareRejectsAnOwnerThatLooksLikeASourceMember(t *testing.T) {
	service := fakeBroker(t, &fakeChannel{})
	for _, owner := range []string{"Orders[eu]", "Orders[", "]"} {
		if err := service.Declare(t.Context(), owner, Topology{Queues: Queues(NewQueue("jobs"))}); !errors.Is(err, ErrTopology) {
			t.Fatalf("Declare(%q) = %v, want ErrTopology", owner, err)
		}
	}
}

// hangingChannel never answers a declaration until its connection closes,
// then fails it as amqp091 does.
type hangingChannel struct {
	plainChannel
	connection *fakeConnection
}

func (channel *hangingChannel) QueueDeclare(string, bool, bool, bool, bool, Args) (amqp091.Queue, error) {
	<-channel.connection.whenClosed()
	return amqp091.Queue{}, amqp091.ErrClosed
}

func TestATopologyThatHangsClosesTheConnectionAtTheTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service := fakeBroker(t, nil)
		service.Config = &ModuleConfig{TopologyTimeout: react.Duration(5 * time.Second)}
		service.reconnectRequests = make(chan struct{}, 1)
		connection := &fakeConnection{}
		service.connection, service.publisher = connection, &fakeConnection{}
		service.open = func() (IChannel, error) { return &hangingChannel{connection: connection}, nil }
		started := time.Now()
		retry, err := service.declareOnce(t.Context(), "jobs", mustSnapshot(t, Topology{Queues: Queues(NewQueue("jobs"))}))
		if !retry || err != nil {
			t.Fatalf("declareOnce() = %v, %v; want a retry after the reconnect", retry, err)
		}
		if waited := time.Since(started); waited != 5*time.Second || !connection.IsClosed() {
			t.Fatalf("waited %v, connection closed %v; want the connection closed at the 5s timeout", waited, connection.IsClosed())
		}
		if !service.Restarting() || len(service.reconnectRequests) != 1 {
			t.Fatal("a hanging declaration did not request a reconnect")
		}

		// The reapplication on reconnect is bounded the same way.
		connection = &fakeConnection{}
		service.connection = connection
		service.registry = map[string]snapshot{"jobs": mustSnapshot(t, Topology{Queues: Queues(NewQueue("jobs"))})}
		if err = service.reapplyTopology(t.Context()); !errors.Is(err, errTopologyTimeout) || !transportLost(err) || !connection.IsClosed() {
			t.Fatalf("reapplyTopology() = %v, closed %v; want a lost connection at the timeout", err, connection.IsClosed())
		}
	})
}

func TestACancelledDeclarationDoesNotCloseTheConnection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service := fakeBroker(t, &fakeChannel{})
		connection := &fakeConnection{}
		service.connection = connection
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if err := service.applyWithin(ctx, mustSnapshot(t, Topology{Queues: Queues(NewQueue("jobs"))})); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if connection.IsClosed() {
			t.Fatal("the caller's cancellation closed the shared connection")
		}
	})
}

func mustSnapshot(t *testing.T, topology Topology) snapshot {
	t.Helper()
	shot, err := newSnapshot(topology)
	if err != nil {
		t.Fatal(err)
	}
	return shot
}
