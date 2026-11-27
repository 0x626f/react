package observability

import "context"

// ContextKey names one telemetry value carried by a context. Records written
// by Service include every key set on their context under the key's name,
// which follows the OpenTelemetry (OTLP JSON) field names.
type ContextKey string

const (
	// TraceIdCtxKey is the W3C trace ID: 32 lowercase hex characters.
	TraceIdCtxKey ContextKey = "traceId"
	// SpanIdCtxKey is the current span ID: 16 lowercase hex characters.
	SpanIdCtxKey ContextKey = "spanId"
	// ParentSpanIdCtxKey is the parent span's ID.
	ParentSpanIdCtxKey ContextKey = "parentSpanId"
	// TraceFlagsCtxKey is the W3C trace flags, for example "01" when sampled.
	TraceFlagsCtxKey ContextKey = "traceFlags"
	// TraceStateCtxKey is the W3C tracestate header value.
	TraceStateCtxKey ContextKey = "traceState"
	// CorrelationIdCtxKey joins every operation of one business flow.
	CorrelationIdCtxKey ContextKey = "correlationId"
	// RequestIdCtxKey identifies one inbound request.
	RequestIdCtxKey ContextKey = "requestId"
)

// ContextKeys are every key a record includes, in the order it writes them.
var ContextKeys = []ContextKey{TraceIdCtxKey, SpanIdCtxKey, ParentSpanIdCtxKey, TraceFlagsCtxKey, TraceStateCtxKey, CorrelationIdCtxKey, RequestIdCtxKey}

// WithValue returns ctx carrying value under key.
func WithValue(ctx context.Context, key ContextKey, value string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, key, value)
}

// Value is the value of key in ctx, or "".
func Value(ctx context.Context, key ContextKey) string {
	if ctx == nil {
		return ""
	}
	value, _ := ctx.Value(key).(string)
	return value
}

// Fields are the non-empty telemetry values of ctx by field name.
func Fields(ctx context.Context) map[string]string {
	fields := map[string]string{}
	for _, key := range ContextKeys {
		if value := Value(ctx, key); value != "" {
			fields[string(key)] = value
		}
	}
	return fields
}

// WithTraceId returns ctx carrying the trace ID.
func WithTraceId(ctx context.Context, value string) context.Context {
	return WithValue(ctx, TraceIdCtxKey, value)
}

// WithSpanId returns ctx carrying the span ID.
func WithSpanId(ctx context.Context, value string) context.Context {
	return WithValue(ctx, SpanIdCtxKey, value)
}

// WithParentSpanId returns ctx carrying the parent span ID.
func WithParentSpanId(ctx context.Context, value string) context.Context {
	return WithValue(ctx, ParentSpanIdCtxKey, value)
}

// WithTraceFlags returns ctx carrying the trace flags.
func WithTraceFlags(ctx context.Context, value string) context.Context {
	return WithValue(ctx, TraceFlagsCtxKey, value)
}

// WithTraceState returns ctx carrying the trace state.
func WithTraceState(ctx context.Context, value string) context.Context {
	return WithValue(ctx, TraceStateCtxKey, value)
}

// WithCorrelationId returns ctx carrying the correlation ID.
func WithCorrelationId(ctx context.Context, value string) context.Context {
	return WithValue(ctx, CorrelationIdCtxKey, value)
}

// WithRequestId returns ctx carrying the request ID.
func WithRequestId(ctx context.Context, value string) context.Context {
	return WithValue(ctx, RequestIdCtxKey, value)
}

// AttributesCtxKey carries the Attributes a record writes as its
// "attributes" object.
const AttributesCtxKey ContextKey = "attributes"

// Attributes are named values a record writes as one JSON object, keys
// sorted. Strings, booleans, integers, floats, string slices, errors and
// fmt.Stringer values are written as such; any other value as its fmt text.
type Attributes map[string]any

// WithAttribute returns ctx carrying the attributes of ctx with key set to
// value. The attributes of ctx are copied, never changed: a parent context
// keeps its own.
func WithAttribute(ctx context.Context, key string, value any) context.Context {
	existing := ContextAttributes(ctx)
	attributes := make(Attributes, len(existing)+1)
	for name, current := range existing {
		attributes[name] = current
	}
	attributes[key] = value
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, AttributesCtxKey, attributes)
}

// ContextAttributes are the attributes of ctx, or nil. Treat them as read-only.
func ContextAttributes(ctx context.Context) Attributes {
	if ctx == nil {
		return nil
	}
	attributes, _ := ctx.Value(AttributesCtxKey).(Attributes)
	return attributes
}
