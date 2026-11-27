package rmq

import "github.com/0x626f/gioc"

// Module provides the RabbitMQ service (react.RmqServiceToken), the consumer
// service and a producer per consumer. Without a ModuleConfig they resolve
// nil. Each call builds a new module.
func Module() *gioc.Module {
	return gioc.NewModule("RmqModule").Global().
		Provide(
			gioc.FactoryProvider(ServiceToken, gioc.NewFactory(ServiceInjections, gioc.Singleton, NewRmqService), true),
			gioc.FactoryProvider(ConsumerServiceToken, gioc.NewFactory(ConsumerServiceInjections, gioc.Singleton, NewConsumerService), true),
			gioc.FactoryProvider(ProducerServiceToken, gioc.NewFactory(ProducerServiceInjections, gioc.Prototype, NewProducerService), true),
		)
}
