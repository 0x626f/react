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
