package runtime

import (
	"context"
	"encoding/json"
	"sort"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/0x626f/author"
)

// Tracer records the steps of settings updates (bind, validate, preflight),
// for example as debug logs. Begin tags the context of one update so its steps
// can be joined; Step receives each step's duration and outcome and fields that
// describe it without secrets.
type Tracer interface {
	Begin(context.Context) context.Context
	Step(ctx context.Context, step string, duration time.Duration, err error, fields map[string]string)
}

type updateKey struct{}

// UpdateID returns the ID LogTracer.Begin gave the current update, or "".
func UpdateID(ctx context.Context) string {
	id, _ := ctx.Value(updateKey{}).(string)
	return id
}

// LogTracer writes every update step as a debug record of logger under
// service; at other levels nothing is written. ID names the update, for example
// from a correlation ID carried by the context; without it updates are
// numbered. Error, when set, adds fields that describe a failed step; without
// it the record carries only the outcome, so no error text is logged.
type LogTracer struct {
	Logger  *author.Logger
	Service string
	ID      func(context.Context) string
	Error   func(*author.JsonLogRecord, error) *author.JsonLogRecord

	sequence atomic.Uint64
}

var _ Tracer = (*LogTracer)(nil)

func (tracer *LogTracer) enabled() bool {
	return tracer != nil && tracer.Logger != nil && tracer.Logger.Level >= author.DEBUG
}

func (tracer *LogTracer) Begin(ctx context.Context) context.Context {
	if !tracer.enabled() {
		return ctx
	}
	id := ""
	if tracer.ID != nil {
		id = tracer.ID(ctx)
	}
	if id == "" {
		id = strconv.FormatUint(tracer.sequence.Add(1), 10)
	}
	return context.WithValue(ctx, updateKey{}, id)
}

func (tracer *LogTracer) Step(ctx context.Context, step string, duration time.Duration, err error, fields map[string]string) {
	if !tracer.enabled() {
		return
	}
	record := tracer.Logger.JSON().String("service", tracer.Service).String("component", "configuration").
		String("event", "configuration.update_step").String("step", step).
		String("durationMs", strconv.FormatFloat(float64(duration.Microseconds())/1000, 'f', 3, 64))
	if id := UpdateID(ctx); id != "" {
		record.String("updateId", id)
	}
	names := make([]string, 0, len(fields))
	for name := range fields {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		if fields[name] != "" {
			record.String(name, fields[name])
		}
	}
	if err != nil {
		record.String("outcome", "failed")
		if tracer.Error != nil {
			record = tracer.Error(record, err)
		}
		record.Debug("Configuration update step failed")
		return
	}
	record.String("outcome", "ok").Debug("Configuration update step")
}

// describe summarizes a bound document when the binder can.
func describe(binder ConfigurationBinder, document json.RawMessage) map[string]string {
	if describer, ok := binder.(BindingDescriber); ok {
		return describer.Describe(document)
	}
	return nil
}
