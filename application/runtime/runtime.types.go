package runtime

import (
	"context"
	"errors"

	"github.com/0x626f/gioc"
	"github.com/0x626f/react/application/config"
)

var (
	// ErrInvalid rejects an empty key, a nil service or configuration, an
	// already registered key, or a negative duration.
	ErrInvalid = errors.New("runtime: invalid argument")
	// ErrCycle rejects a registration whose dependencies lead back to its key.
	ErrCycle = errors.New("runtime: dependency cycle")
	// ErrUnknown reports a key that is not registered.
	ErrUnknown = errors.New("runtime: service is not registered")
	// ErrRejected reports a service that declined a configuration without an error.
	ErrRejected = errors.New("runtime: service rejected the configuration")
)

// DynamicServiceStatus is the state of a registered service.
type DynamicServiceStatus string

const (
	// Running means the service started and has not stopped since.
	Running DynamicServiceStatus = "RUNNING"
	// Stopped means the service is not running; a key that is not registered
	// reports it too.
	Stopped DynamicServiceStatus = "STOPPED"
	// Updating means an update has taken the service, or a service it follows,
	// out of service and has not finished.
	Updating DynamicServiceStatus = "UPDATING"
	// Failed means the service failed to start or to stop.
	Failed DynamicServiceStatus = "FAILED"
)

// IDynamicService is a service the ConfigurationService manages. Its methods
// never call back into the ConfigurationService.
type IDynamicService interface {
	// Start brings the service into service. The context bounds the call only.
	Start(context.Context) error
	// Stop takes the service out of service and releases what Start acquired.
	// It is also called on a service whose Start failed, so it must tolerate
	// a service that is not running.
	Stop(context.Context) error
	// Update replaces the service's configuration while it is stopped. It
	// returns true and nil when the new configuration is in effect. Otherwise
	// it returns false and the reason, and the previous configuration stays in
	// effect.
	Update(context.Context, config.IConfig) (bool, error)
}

// IConfigurationStore keeps one configuration per key, in any format. Load
// returns nil and no error when nothing is stored for the key.
type IConfigurationStore interface {
	Load(ctx context.Context, key gioc.Token) (config.IConfig, error)
	Save(ctx context.Context, key gioc.Token, value config.IConfig) error
}
