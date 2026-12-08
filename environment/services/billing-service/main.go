// SPDX-License-Identifier: Apache-2.0

package main

import (
	"encoding/json"
	"fmt"
	"log"
	"math"
	"math/rand"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
	"context"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	oteltrace "go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
	"github.com/IBM/sarama"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

const serviceName = "billing-service"
const listenAddr = ":8091"

var (
	httpRequestsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{Name: "http_requests_total", Help: "Total HTTP requests"},
		[]string{"method", "endpoint", "status"},
	)
	httpRequestDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "http_request_duration_seconds",
			Help:    "HTTP request latency",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"method", "endpoint"},
	)
)

func init() {
	prometheus.MustRegister(httpRequestsTotal)
	prometheus.MustRegister(httpRequestDuration)
}

type statusRecorder struct {
	http.ResponseWriter
	statusCode int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.statusCode = code
	r.ResponseWriter.WriteHeader(code)
}

func metricsMiddleware(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, statusCode: 200}
		next(rec, r)
		duration := time.Since(start).Seconds()
		httpRequestsTotal.WithLabelValues(r.Method, r.URL.Path, fmt.Sprintf("%d", rec.statusCode)).Inc()
		httpRequestDuration.WithLabelValues(r.Method, r.URL.Path).Observe(duration)
	}
}

var billingOutcomes = prometheus.NewCounterVec(
	prometheus.CounterOpts{Name: "billing_outcomes_total", Help: "Billing outcomes"},
	[]string{"outcome"},
)

func init() {
	prometheus.MustRegister(billingOutcomes)
}

func jsonResponse(w http.ResponseWriter, status int, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(data)
}

func httpGet(ctx context.Context, url string) (map[string]interface{}, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := otelHTTPClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	var result map[string]interface{}
	json.NewDecoder(resp.Body).Decode(&result)
	return result, nil
}

func httpPost(ctx context.Context, url string) (map[string]interface{}, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := otelHTTPClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	var result map[string]interface{}
	json.NewDecoder(resp.Body).Decode(&result)
	return result, nil
}


func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// Fault injection (thread-safe)
type injectionConfig struct {
	mu        sync.RWMutex
	LatencyMs int
	ErrorRate float64
}

var faultCfg = &injectionConfig{}

func (c *injectionConfig) get() (int, float64) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.LatencyMs, c.ErrorRate
}

func (c *injectionConfig) set(latMs *int, errRate *float64) (int, float64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if latMs != nil {
		v := *latMs; if v < 0 { v = 0 }; c.LatencyMs = v
	}
	if errRate != nil {
		v := *errRate; if v < 0 { v = 0 }; if v > 1 { v = 1 }; c.ErrorRate = v
	}
	return c.LatencyMs, c.ErrorRate
}

// isLoopback reports whether the request originated inside the pod.
func isLoopback(r *http.Request) bool {
	a := r.RemoteAddr
	return strings.HasPrefix(a, "127.") || strings.HasPrefix(a, "[::1]:")
}

func adminConfigHandler(w http.ResponseWriter, r *http.Request) {
	if !isLoopback(r) {
		http.NotFound(w, r)
		return
	}
	switch r.Method {
	case http.MethodGet:
		jsonResponse(w, http.StatusOK, map[string]interface{}{"latency_ms": faultCfg.LatencyMs, "error_rate": faultCfg.ErrorRate})
	case http.MethodPost:
		var latPtr *int
		var errPtr *float64
		if v := r.URL.Query().Get("latency_ms"); v != "" {
			if n, err := strconv.Atoi(v); err == nil { latPtr = &n }
		}
		if v := r.URL.Query().Get("error_rate"); v != "" {
			if f, err := strconv.ParseFloat(v, 64); err == nil { errPtr = &f }
		}
		latMs, errRate := faultCfg.set(latPtr, errPtr)
		jsonResponse(w, http.StatusOK, map[string]interface{}{"latency_ms": latMs, "error_rate": errRate})
	default:
		jsonResponse(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
	}
}

func applyFaultInjection(ctx context.Context, w http.ResponseWriter) bool {
	latMs, errRate := faultCfg.get()
	if latMs > 0 {
		select {
		case <-time.After(time.Duration(latMs) * time.Millisecond):
		case <-ctx.Done():
			return true
		}
	}
	if errRate > 0 && rand.Float64() < errRate {
		jsonResponse(w, http.StatusInternalServerError, map[string]string{"error": "internal server error"})
		return true
	}
	return false
}

var kafkaProducer sarama.SyncProducer

func initKafkaProducer(brokers string) {
	config := sarama.NewConfig()
	config.Producer.RequiredAcks = sarama.WaitForLocal
	config.Producer.Return.Successes = true
	config.Producer.Timeout = 3 * time.Second
	var err error
	for i := 0; i < 5; i++ {
		kafkaProducer, err = sarama.NewSyncProducer(strings.Split(brokers, ","), config)
		if err == nil {
			log.Printf("Kafka producer connected to %s", brokers)
			return
		}
		log.Printf("Kafka producer connect attempt %d failed: %v", i+1, err)
		time.Sleep(3 * time.Second)
	}
	log.Printf("WARNING: Kafka producer unavailable: %v", err)
}

func kafkaSend(topic string, data map[string]interface{}) {
	if kafkaProducer == nil {
		return
	}
	b, _ := json.Marshal(data)
	msg := &sarama.ProducerMessage{
		Topic: topic,
		Value: sarama.ByteEncoder(b),
	}
	_, _, err := kafkaProducer.SendMessage(msg)
	if err != nil {
		log.Printf("Kafka send to %s failed: %v", topic, err)
	}
}


var otelHTTPClient = &http.Client{
	Timeout:   5 * time.Second,
	Transport: otelhttp.NewTransport(http.DefaultTransport),
}


func otlpHTTPHostPort(raw string) string {
	u := strings.TrimSpace(raw)
	u = strings.TrimPrefix(u, "https://")
	u = strings.TrimPrefix(u, "http://")
	if i := strings.Index(u, "/"); i >= 0 {
		u = u[:i]
	}
	return strings.TrimSuffix(u, "/")
}

func annotateHTTPSpan(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec := &statusRecorder{ResponseWriter: w, statusCode: http.StatusOK}
		next.ServeHTTP(rec, r)
		if span := oteltrace.SpanFromContext(r.Context()); span.IsRecording() {
			span.SetAttributes(
				attribute.String("http.method", r.Method),
				attribute.String("http.route", r.URL.Path),
				attribute.String("http.target", r.URL.Path),
				attribute.Int("http.status_code", rec.statusCode),
			)
		}
	})
}

func spanNameFromRequest(_ string, r *http.Request) string {
	return r.Method + " " + r.URL.Path
}

func initTracer() func() {
	endpoint := os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT")
	if endpoint == "" {
		return func() {}
	}
	ctx := context.Background()
	opts := []otlptracehttp.Option{
		otlptracehttp.WithInsecure(),
		otlptracehttp.WithEndpoint(otlpHTTPHostPort(endpoint)),
	}
	exp, err := otlptracehttp.New(ctx, opts...)
	if err != nil {
		log.Printf("otel exporter init failed: %v", err)
		return func() {}
	}
	name := os.Getenv("OTEL_SERVICE_NAME")
	if name == "" {
		name = serviceName
	}
	res := resource.NewWithAttributes(
		semconv.SchemaURL,
		semconv.ServiceName(name),
	)
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exp),
		sdktrace.WithResource(res),
	)
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))
	var mp *sdkmetric.MeterProvider
	mexp, merr := otlpmetrichttp.New(ctx,
		otlpmetrichttp.WithInsecure(),
		otlpmetrichttp.WithEndpoint(otlpHTTPHostPort(endpoint)),
	)
	if merr != nil {
		log.Printf("otel metric exporter init failed: %v", merr)
	} else {
		mp = sdkmetric.NewMeterProvider(
			sdkmetric.WithReader(sdkmetric.NewPeriodicReader(mexp)),
			sdkmetric.WithResource(res),
		)
		otel.SetMeterProvider(mp)
	}
	return func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = tp.Shutdown(shutdownCtx)
		if mp != nil {
			_ = mp.Shutdown(shutdownCtx)
		}
	}
}

func healthHandler(w http.ResponseWriter, r *http.Request) {
	jsonResponse(w, http.StatusOK, map[string]string{"service": serviceName, "status": "ok"})
}

func metricsHandler(w http.ResponseWriter, r *http.Request) {
	promhttp.Handler().ServeHTTP(w, r)
}

var paymentAdapterURL string
var taxServiceURL string
var fraudDetectionURL string
var notificationServiceURL string

func chargeHandler(w http.ResponseWriter, r *http.Request) {
	if applyFaultInjection(r.Context(), w) { return }
	checkoutID := r.URL.Query().Get("checkout_id")
	amountStr := r.URL.Query().Get("amount")
	userID := r.URL.Query().Get("user_id")
	if userID == "" { userID = "user-1" }
	amount := 100.0
	fmt.Sscanf(amountStr, "%f", &amount)

	invoiceID := fmt.Sprintf("inv-%d", time.Now().UnixNano()%100000000)

	// Fraud check
	fraudResult, err := httpPost(r.Context(), fraudDetectionURL + "/fraud/check?user_id=" + url.QueryEscape(userID) + "&amount=" + fmt.Sprintf("%.2f", amount))
	if err == nil {
		if risk, ok := fraudResult["risk"].(string); ok && risk == "high" {
			billingOutcomes.WithLabelValues("fraud_blocked").Inc()
			http.Error(w, "Transaction blocked by fraud detection", http.StatusForbidden)
			return
		}
	}

	// Calculate tax
	total := amount
	taxData, err := httpGet(r.Context(), taxServiceURL + "/tax/calculate?amount=" + fmt.Sprintf("%.2f", amount))
	if err == nil {
		if tax, ok := taxData["tax"].(float64); ok {
			total = amount + tax
		}
	} else {
		total = math.Round(amount*1.08*100) / 100
	}

	// Process via payment adapter
	payData, err := httpPost(r.Context(), paymentAdapterURL + "/pay?invoice_id=" + url.QueryEscape(invoiceID) + "&amount=" + fmt.Sprintf("%.2f", total))
	if err != nil {
		billingOutcomes.WithLabelValues("payment_failed").Inc()
		http.Error(w, "Payment adapter failed", http.StatusBadGateway)
		return
	}

	kafkaSend("regression-lab-audit-events", map[string]interface{}{
		"event": "billing", "invoice_id": invoiceID,
		"amount": total, "ts": float64(time.Now().UnixMilli()) / 1000,
	})
	// Fire-and-forget: send billing confirmation notification
	go func() {
		_, err := httpPost(context.Background(), notificationServiceURL + "/notify?user_id=" + url.QueryEscape(userID) + "&message=" + url.QueryEscape("Billing confirmed: "+invoiceID))
		if err != nil {
			log.Printf("WARNING: notification-service call failed: %v", err)
		}
	}()
	billingOutcomes.WithLabelValues("success").Inc()
	_ = checkoutID
	jsonResponse(w, http.StatusOK, map[string]interface{}{
		"invoice_id": invoiceID, "amount": total, "payment": payData,
	})
}

func main() {
	log.SetFlags(log.Ldate | log.Ltime | log.Lshortfile)
	log.Printf("Starting %s on %s", serviceName, listenAddr)

	paymentAdapterURL = getEnv("PAYMENT_ADAPTER_URL", "http://payment-adapter:8092")
	taxServiceURL = getEnv("TAX_SERVICE_URL", "http://tax-service:8112")
	fraudDetectionURL = getEnv("FRAUD_DETECTION_URL", "http://fraud-detection:8111")
	notificationServiceURL = getEnv("NOTIFICATION_SERVICE_URL", "http://notification-service:8100")
	kafkaBrokers := getEnv("KAFKA_BROKERS", "kafka:9092")
	go initKafkaProducer(kafkaBrokers)

	mux := http.NewServeMux()
	mux.HandleFunc("/health", metricsMiddleware(healthHandler))
	mux.HandleFunc("/metrics", metricsHandler)
	mux.HandleFunc("/admin/config", adminConfigHandler)
	mux.HandleFunc("/billing/charge", metricsMiddleware(chargeHandler))

	shutdownTracer := initTracer()
	defer shutdownTracer()
	handler := otelhttp.NewHandler(mux, serviceName, otelhttp.WithFilter(func(r *http.Request) bool {
		return r.URL.Path != "/metrics" && r.URL.Path != "/health" && !strings.HasPrefix(r.URL.Path, "/admin/")
	}))
	log.Printf("%s listening on %s", serviceName, listenAddr)
	log.Fatal(http.ListenAndServe(listenAddr, handler))
}
