package telemetry

import (
	"context"
	"net/http"
	"strings"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

const tracerName = "github.com/fluxaro/tachyon"

// InitTracer configures OpenTelemetry trace propagation and, when otlpEndpoint
// is non-empty, an OTLP/HTTP SDK TracerProvider. Otherwise it installs a
// no-op TracerProvider. The returned shutdown function should be called on exit.
func InitTracer(ctx context.Context, serviceName, version, otlpEndpoint string) (trace.TracerProvider, func(context.Context) error, error) {
	prop := propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	)
	otel.SetTextMapPropagator(prop)

	if strings.TrimSpace(otlpEndpoint) == "" {
		tp := noop.NewTracerProvider()
		otel.SetTracerProvider(tp)
		return tp, func(context.Context) error { return nil }, nil
	}

	var opts []otlptracehttp.Option
	if strings.Contains(otlpEndpoint, "://") {
		opts = append(opts, otlptracehttp.WithEndpointURL(otlpEndpoint))
	} else {
		opts = append(opts, otlptracehttp.WithEndpoint(otlpEndpoint))
	}

	exp, err := otlptracehttp.New(ctx, opts...)
	if err != nil {
		return nil, nil, err
	}

	res := newServiceResource(serviceName, version)
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exp),
		sdktrace.WithResource(res),
	)
	otel.SetTracerProvider(tp)
	return tp, tp.Shutdown, nil
}

// NewTracerProviderWithExporter builds a synchronous SDK TracerProvider for
// deterministic in-memory span testing.
func NewTracerProviderWithExporter(exp sdktrace.SpanExporter, serviceName, version string) *sdktrace.TracerProvider {
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))
	return sdktrace.NewTracerProvider(
		sdktrace.WithSyncer(exp),
		sdktrace.WithResource(newServiceResource(serviceName, version)),
	)
}

func newServiceResource(serviceName, version string) *resource.Resource {
	if serviceName == "" {
		serviceName = "tachyon"
	}
	if version == "" {
		version = "dev"
	}
	return resource.NewSchemaless(
		semconv.ServiceName(serviceName),
		semconv.ServiceVersion(version),
	)
}

// HTTPMiddleware wraps next with otelhttp incoming span creation and W3C
// traceparent extraction.
func HTTPMiddleware(tp trace.TracerProvider, operation string) func(http.Handler) http.Handler {
	if tp == nil {
		tp = otel.GetTracerProvider()
	}
	return func(next http.Handler) http.Handler {
		return otelhttp.NewHandler(
			next,
			operation,
			otelhttp.WithTracerProvider(tp),
			otelhttp.WithPropagators(otel.GetTextMapPropagator()),
		)
	}
}

// StartSpan starts a child span using tp (or the global TracerProvider if nil)
// with the given safe, non-PII attributes.
func StartSpan(ctx context.Context, tp trace.TracerProvider, name string, attrs ...attribute.KeyValue) (context.Context, trace.Span) {
	if tp == nil {
		tp = otel.GetTracerProvider()
	}
	return tp.Tracer(tracerName).Start(ctx, name, trace.WithAttributes(attrs...))
}
