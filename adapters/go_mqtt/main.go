package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/redis/go-redis/v9"
)

var ctx = context.Background()
var eventSeq uint64

// NormalizedEvent matches the EventSchema expected by OrchestrECA
type NormalizedEvent struct {
	ID        string                 `json:"id"`
	Timestamp string                 `json:"timestamp"`
	EpochTS   float64                `json:"epoch_ts"`
	Source    string                 `json:"source"`
	Type      string                 `json:"type"`
	Domain    string                 `json:"domain"`
	Payload   map[string]interface{} `json:"payload"`
	Metadata  map[string]interface{} `json:"metadata"`
}

func main() {
	// 1. Connect to Redis
	redisURL := os.Getenv("REDIS_URL")
	if redisURL == "" {
		redisURL = "localhost:6379"
	}
	
	rdb := redis.NewClient(&redis.Options{
		Addr: redisURL,
	})
	
	_, err := rdb.Ping(ctx).Result()
	if err != nil {
		log.Fatalf("Could not connect to Redis: %v", err)
	}
	log.Println("Connected to Redis for event streaming.")

	// Event transport: "pubsub" (default, no broker-side backlog) or "stream"
	// (Redis Stream with a consumer group, durable across subscriber/broker
	// restarts).  The Python core reads the same stream.
	eventTransport := strings.ToLower(strings.TrimSpace(os.Getenv("EVENT_TRANSPORT")))
	if eventTransport == "" {
		eventTransport = "pubsub"
	}
	eventStream := os.Getenv("EVENT_STREAM")
	if eventStream == "" {
		eventStream = "orchestreca_events_stream"
	}
	var eventStreamMaxLen int64
	if rawMaxLen := os.Getenv("EVENT_STREAM_MAXLEN"); rawMaxLen != "" {
		if _, scanErr := fmt.Sscanf(rawMaxLen, "%d", &eventStreamMaxLen); scanErr != nil {
			log.Printf("Ignoring invalid EVENT_STREAM_MAXLEN=%q: %v", rawMaxLen, scanErr)
			eventStreamMaxLen = 0
		}
	}
	eventStreamRetry := 30 * time.Second
	if rawRetry := os.Getenv("EVENT_STREAM_RETRY_SEC"); rawRetry != "" {
		var secs int
		if _, scanErr := fmt.Sscanf(rawRetry, "%d", &secs); scanErr != nil || secs < 0 {
			log.Printf("Ignoring invalid EVENT_STREAM_RETRY_SEC=%q", rawRetry)
		} else {
			eventStreamRetry = time.Duration(secs) * time.Second
		}
	}
	log.Printf("Event transport=%s stream=%s", eventTransport, eventStream)

	// 2. Setup MQTT Handler
	var messagePubHandler mqtt.MessageHandler = func(client mqtt.Client, msg mqtt.Message) {
		log.Printf("Received raw message: %s from topic: %s\n", msg.Payload(), msg.Topic())
		
		// Parse raw payload
		var rawPayload map[string]interface{}
		if err := json.Unmarshal(msg.Payload(), &rawPayload); err != nil {
			log.Printf("Error parsing MQTT payload: %v", err)
			return
		}

		// Normalize Event
		topicParts := strings.Split(msg.Topic(), "/")
		source := "unknown"
		domain := "default"
		
		if len(topicParts) >= 2 {
			domain = topicParts[0]
			source = topicParts[1]
		}

		event := NormalizedEvent{
			ID:        fmt.Sprintf("evt_%d_%d", time.Now().UnixNano(), atomic.AddUint64(&eventSeq, 1)),
			Timestamp: time.Now().UTC().Format(time.RFC3339),
			EpochTS:   float64(time.Now().UnixNano()) / 1e9,
			Source:    source,
			Type:      "mqtt_device_event",
			Domain:    domain,
			Payload:   rawPayload,
			Metadata: map[string]interface{}{
				"protocol": "mqtt",
				"topic":    msg.Topic(),
			},
		}

		eventJSON, _ := json.Marshal(event)

		// Publish normalized event to Redis (which the Python core will listen to)
		if eventTransport == "stream" {
			addArgs := &redis.XAddArgs{
				Stream: eventStream,
				Values: map[string]interface{}{"event": eventJSON},
			}
			if eventStreamMaxLen > 0 {
				addArgs.MaxLen = eventStreamMaxLen
				addArgs.Approx = true
			}
			// A broker restart makes XADD fail for ~1 s.  Retry rather than
			// dropping the event: the stream is the durable hop, so the
			// producer must not give up while Redis is reconnecting.
			deadline := time.Now().Add(eventStreamRetry)
			backoff := 50 * time.Millisecond
			for {
				err = rdb.XAdd(ctx, addArgs).Err()
				if err == nil || time.Now().After(deadline) {
					break
				}
				log.Printf("XADD failed (%v); retrying in %s", err, backoff)
				time.Sleep(backoff)
				if backoff < 500*time.Millisecond {
					backoff *= 2
				}
			}
		} else {
			err = rdb.Publish(ctx, "orchestreca_events", eventJSON).Err()
		}
		if err != nil {
			log.Printf("Error publishing to Redis: %v", err)
		} else {
			log.Printf("Successfully normalized and pushed event to Redis: %s", event.ID)
		}
	}

	// 3. Connect to MQTT Broker
	brokerURL := os.Getenv("MQTT_BROKER")
	if brokerURL == "" {
		brokerURL = "localhost:1883"
	}
	
	opts := mqtt.NewClientOptions()
	opts.AddBroker(fmt.Sprintf("tcp://%s", brokerURL))
	clientID := fmt.Sprintf("orchestreca_go_adapter_%d", time.Now().UnixNano())
	opts.SetClientID(clientID)
	opts.SetCleanSession(true)
	opts.SetAutoReconnect(true)
	opts.SetConnectRetry(true)
	opts.SetConnectRetryInterval(2 * time.Second)
	opts.SetKeepAlive(30 * time.Second)
	opts.SetPingTimeout(5 * time.Second)
	opts.SetDefaultPublishHandler(messagePubHandler)
	
	// Only ingest sensor telemetry. Subscribing to "#" re-injects actuator
	// commands as new events and creates a feedback loop.
	subscribeEnv := os.Getenv("MQTT_SUBSCRIBE_TOPICS")
	if subscribeEnv == "" {
		subscribeEnv = "smart_building/sensor_benchmark"
	}
	var subscribeTopics []string
	for _, t := range strings.Split(subscribeEnv, ",") {
		t = strings.TrimSpace(t)
		if t == "" {
			continue
		}
		if strings.Contains(t, "commands") {
			log.Printf("Ignoring subscription filter %q: command topics must not be ingested as events", t)
			continue
		}
		subscribeTopics = append(subscribeTopics, t)
	}
	if len(subscribeTopics) == 0 {
		log.Fatal("No valid MQTT_SUBSCRIBE_TOPICS configured")
	}

	opts.OnConnect = func(c mqtt.Client) {
		log.Printf("Connected to MQTT Broker. Subscribing to %v", subscribeTopics)
		for _, topic := range subscribeTopics {
			if token := c.Subscribe(topic, 0, nil); token.Wait() && token.Error() != nil {
				log.Printf("Subscribe error for %s: %v", topic, token.Error())
			}
		}
	}
	opts.OnConnectionLost = func(c mqtt.Client, err error) {
		log.Printf("Connection lost: %v", err)
	}

	client := mqtt.NewClient(opts)
	if token := client.Connect(); token.Wait() && token.Error() != nil {
		log.Printf("Could not connect to MQTT Broker (is it running?): %v", token.Error())
		log.Println("Adapter will still start, but won't process messages until a broker is on localhost:1883")
	}

	// Keep alive
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt)
	<-sigChan

	log.Println("Shutting down Go MQTT Adapter...")
	client.Disconnect(250)
}
