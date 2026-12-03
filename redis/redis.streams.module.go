package redis

import (
	"github.com/0x626f/gioc"
	"github.com/0x626f/react"
)

var StreamsServiceToken = "StreamsService"

var StreamsServiceInjections = []gioc.Token{
	ServiceToken,
	StreamsConfigToken,
	react.ApplicationLifecycleToken,
	react.LoggerToken,
}

// ResolveStreamsService returns the *StreamsService injected as
// StreamsServiceToken. It panics when the module was registered without
// Options().WithStreams(true).
func ResolveStreamsService(injections gioc.Injections) *StreamsService {
	return gioc.MustResolve[*StreamsService](StreamsServiceToken, injections)
}
