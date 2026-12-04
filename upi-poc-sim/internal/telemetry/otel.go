package telemetry

import (
	"context"
	"net/url"
	"strings"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.37.0"
	"go.opentelemetry.io/otel/trace"
)

// Span attribute keys defined by the simulation specification.
const (
	AttrTxnID           = attribute.Key("txn.id")
	AttrBankRemitter    = attribute.Key("bank.remitter")
	AttrBankBeneficiary = attribute.Key("bank.beneficiary")
	AttrOwnerDC         = attribute.Key("owner.dc")
	AttrEpoch           = attribute.Key("epoch")
	AttrRunID           = attribute.Key("run.id")
)

// InitTracing configures global OpenTelemetry trace provider and W3C TraceContext propagator.
// If endpoint is empty, a local in-process provider (still generating trace IDs without exporting) is configured.
func InitTracing(ctx context.Context, serviceName, dcID, endpoint string, sampleRatio float64) (func(context.Context) error, error) {
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))

	res, err := resource.New(ctx,
		resource.WithAttributes(
			semconv.ServiceName(serviceName),
			attribute.String("dc.id", dcID),
		),
	)
	if err != nil {
		return nil, err
	}

	var opts []sdktrace.TracerProviderOption
	opts = append(opts, sdktrace.WithResource(res))
	if sampleRatio >= 1.0 {
		opts = append(opts, sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.AlwaysSample())))
	} else if sampleRatio <= 0 {
		opts = append(opts, sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.NeverSample())))
	} else {
		opts = append(opts, sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(sampleRatio))))
	}

	if strings.TrimSpace(endpoint) != "" {
		target := normalizeOTLPEndpoint(endpoint)
		exp, err := otlptracegrpc.New(ctx,
			otlptracegrpc.WithEndpoint(target),
			otlptracegrpc.WithInsecure(),
		)
		if err != nil {
			return nil, err
		}
		opts = append(opts, sdktrace.WithBatcher(exp))
	}

	tp := sdktrace.NewTracerProvider(opts...)
	otel.SetTracerProvider(tp)
	return tp.Shutdown, nil
}

func normalizeOTLPEndpoint(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if strings.HasPrefix(trimmed, "http://") || strings.HasPrefix(trimmed, "https://") {
		if u, err := url.Parse(trimmed); err == nil && u.Host != "" {
			return u.Host
		}
	}
	return trimmed
}

// TxnAttributes builds standard OTel attributes for transaction spans.
func TxnAttributes(txnID, remitter, beneficiary, ownerDC string, epoch int64, runID string) []attribute.KeyValue {
	return []attribute.KeyValue{
		AttrTxnID.String(txnID),
		AttrBankRemitter.String(remitter),
		AttrBankBeneficiary.String(beneficiary),
		AttrOwnerDC.String(ownerDC),
		AttrEpoch.Int64(epoch),
		AttrRunID.String(runID),
	}
}

// Tracer returns the package-named tracer.
func Tracer(name string) trace.Tracer {
	return otel.Tracer(name)
}
