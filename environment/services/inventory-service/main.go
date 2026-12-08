// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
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
	"github.com/redis/go-redis/v9"
)

const serviceName = "inventory-service"
const listenAddr = ":8086"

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

var inventoryOps = prometheus.NewCounterVec(
	prometheus.CounterOpts{Name: "inventory_operations_total", Help: "Inventory operations"},
	[]string{"operation"},
)

func init() {
	prometheus.MustRegister(inventoryOps)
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
var consumerPaused int32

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
		jsonResponse(w, http.StatusOK, map[string]interface{}{
			"latency_ms": faultCfg.LatencyMs, "error_rate": faultCfg.ErrorRate,
			"pause_consumer": atomic.LoadInt32(&consumerPaused) != 0,
		})
	case http.MethodPost:
		var latPtr *int
		var errPtr *float64
		if v := r.URL.Query().Get("latency_ms"); v != "" {
			if n, err := strconv.Atoi(v); err == nil { latPtr = &n }
		}
		if v := r.URL.Query().Get("error_rate"); v != "" {
			if f, err := strconv.ParseFloat(v, 64); err == nil { errPtr = &f }
		}
		if v := r.URL.Query().Get("pause_consumer"); v != "" {
			if v == "true" {
				atomic.StoreInt32(&consumerPaused, 1)
			} else if v == "false" {
				atomic.StoreInt32(&consumerPaused, 0)
			}
		}
		latMs, errRate := faultCfg.set(latPtr, errPtr)
		jsonResponse(w, http.StatusOK, map[string]interface{}{
			"latency_ms": latMs, "error_rate": errRate,
			"pause_consumer": atomic.LoadInt32(&consumerPaused) != 0,
		})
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

var redisClient *redis.Client

func initRedis(redisURL string) {
	// Parse redis://host:port/db
	addr := "redis:6379"
	db := 0
	if strings.HasPrefix(redisURL, "redis://") {
		url := strings.TrimPrefix(redisURL, "redis://")
		parts := strings.SplitN(url, "/", 2)
		addr = parts[0]
		if len(parts) > 1 {
			fmt.Sscanf(parts[1], "%d", &db)
		}
	}
	redisClient = redis.NewClient(&redis.Options{
		Addr:        addr,
		DB:          db,
		DialTimeout: 2 * time.Second,
	})
	log.Printf("Redis client configured for %s db=%d", addr, db)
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

var warehouseServiceURL string
var notificationServiceURL string
var ctx = context.Background()

func reserveHandler(w http.ResponseWriter, r *http.Request) {
	if applyFaultInjection(r.Context(), w) { return }
	orderID := r.URL.Query().Get("order_id")
	items := r.URL.Query().Get("items")
	if items == "" { items = "item-1" }
	inventoryOps.WithLabelValues("reserve").Inc()
	if redisClient != nil {
		data, _ := json.Marshal(map[string]interface{}{"items": strings.Split(items, ","), "status": "reserved"})
		redisClient.Set(ctx, "inv:"+orderID, string(data), time.Hour).Err()
	}
	whData, _ := httpGet(r.Context(), warehouseServiceURL + "/warehouse/check?items=" + url.QueryEscape(items))
	if whData == nil { whData = map[string]interface{}{"available": true} }
	// Fire-and-forget: low stock alert
	go func() {
		_, err := httpPost(context.Background(), notificationServiceURL + "/notify?user_id=warehouse-ops&message=" + url.QueryEscape("Inventory reserved for order "+orderID))
		if err != nil {
			log.Printf("WARNING: notification-service call failed: %v", err)
		}
	}()
	jsonResponse(w, http.StatusOK, map[string]interface{}{
		"order_id": orderID, "status": "reserved", "warehouse": whData,
	})
}

func inventoryStatusHandler(w http.ResponseWriter, r *http.Request) {
	if applyFaultInjection(r.Context(), w) { return }
	orderID := r.URL.Query().Get("order_id")
	if orderID == "" { orderID = "unknown" }
	if redisClient != nil {
		val, err := redisClient.Get(ctx, "inv:"+orderID).Result()
		if err == nil {
			var data map[string]interface{}
			json.Unmarshal([]byte(val), &data)
			jsonResponse(w, http.StatusOK, data)
			return
		}
	}
	jsonResponse(w, http.StatusOK, map[string]interface{}{"order_id": orderID, "status": "unknown"})
}

func consumeKafka(brokers, topic, groupID string) {
	config := sarama.NewConfig()
	config.Consumer.Offsets.Initial = sarama.OffsetNewest
	config.Consumer.Return.Errors = true
	for {
		consumer, err := sarama.NewConsumer(strings.Split(brokers, ","), config)
		if err != nil {
			log.Printf("Kafka consumer error: %v -- retrying in 5s", err)
			time.Sleep(5 * time.Second)
			continue
		}
		partConsumer, err := consumer.ConsumePartition(topic, 0, sarama.OffsetNewest)
		if err != nil {
			log.Printf("Kafka partition consumer error: %v -- retrying in 5s", err)
			consumer.Close()
			time.Sleep(5 * time.Second)
			continue
		}
		log.Printf("Kafka consumer connected to '%s' topic", topic)
		for msg := range partConsumer.Messages() {
			var data map[string]interface{}
			if err := json.Unmarshal(msg.Value, &data); err != nil {
				continue
			}
			if atomic.LoadInt32(&consumerPaused) != 0 {
				time.Sleep(500 * time.Millisecond)
				continue
			}
			log.Printf("Inventory update: %v", data["order_id"])
			inventoryOps.WithLabelValues("kafka_update").Inc()
			orderID, _ := data["order_id"].(string)
			kafkaSend("regression-lab-shipping-events", map[string]interface{}{
				"order_id": orderID, "action": "ship",
				"ts": float64(time.Now().UnixMilli()) / 1000,
			})
		}
		partConsumer.Close()
		consumer.Close()
	}
}

func main() {
	log.SetFlags(log.Ldate | log.Ltime | log.Lshortfile)
	log.Printf("Starting %s on %s", serviceName, listenAddr)

	warehouseServiceURL = getEnv("WAREHOUSE_SERVICE_URL", "http://warehouse-service:8113")
	notificationServiceURL = getEnv("NOTIFICATION_SERVICE_URL", "http://notification-service:8100")
	redisURL := getEnv("REDIS_URL", "redis://redis:6379/1")
	initRedis(redisURL)
	kafkaBrokers := getEnv("KAFKA_BROKERS", "kafka:9092")
	go initKafkaProducer(kafkaBrokers)
	go consumeKafka(kafkaBrokers, "regression-lab-inventory-updates", "inventory-service-group")

	mux := http.NewServeMux()
	mux.HandleFunc("/health", metricsMiddleware(healthHandler))
	mux.HandleFunc("/metrics", metricsHandler)
	mux.HandleFunc("/admin/config", adminConfigHandler)
	mux.HandleFunc("/inventory/reserve", metricsMiddleware(reserveHandler))
	mux.HandleFunc("/inventory/status", metricsMiddleware(inventoryStatusHandler))

	shutdownTracer := initTracer()
	defer shutdownTracer()
	handler := otelhttp.NewHandler(mux, serviceName, otelhttp.WithFilter(func(r *http.Request) bool {
		return r.URL.Path != "/metrics" && r.URL.Path != "/health" && !strings.HasPrefix(r.URL.Path, "/admin/")
	}))
	log.Printf("%s listening on %s", serviceName, listenAddr)
	log.Fatal(http.ListenAndServe(listenAddr, handler))
}
