package main

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	semconv "go.opentelemetry.io/otel/semconv/v1.40.0"
	"go.opentelemetry.io/otel/trace"
)

// Configuração do cliente Kafka, contendo os parâmetros necessários para a
// conexão e operação com o cluster Kafka.
type KafkaClientConfig struct {
	// Brokers é uma lista de endereços dos brokers do Kafka, no formato
	// "host:port".
	Brokers []string
	// Topic é o nome do tópico do Kafka ao qual o cliente irá se conectar.
	Topic string
	// GroupId é o ID do grupo de consumidores ao qual o cliente pertence.
	GroupId string
}

// Estrutura do cliente Kafka.
type KafkaClient struct {
	// Configuração gerais.
	config *KafkaClientConfig
	// Writer para enviar mensagens para o tópico do Kafka.
	writer KafkaWriterService
	// Reader para ler mensagens do tópico do Kafka.
	reader KafkaReaderService
	// Tracer para criar spans de telemetria durante o processo.
	tracer trace.Tracer
}

// Construtor para criar uma nova instância do KafkaClient.
func NewKafkaClient(config *KafkaClientConfig) *KafkaClient {
	client := &KafkaClient{
		tracer: otel.Tracer("KafkaClient"),
		config: config,
	}
	return client
}

// Encerra a conexão com o cluster Kafka, liberando os recursos utilizados pelo cliente.
func (p *KafkaClient) Close() error {
	if err := p.reader.Close(); err != nil {
		return err
	}
	if err := p.writer.Close(); err != nil {
		return err
	}
	return nil
}

// Inicializa os recursos necessários para o funcionamento do cliente Kafka,
// como o reader e writer.
func (p *KafkaClient) initResources() {
	if p.writer != nil && p.reader != nil {
		return
	}
	p.writer = &kafka.Writer{
		Addr:         kafka.TCP(p.config.Brokers...),
		Topic:        p.config.Topic,
		Balancer:     &kafka.LeastBytes{},
		RequiredAcks: kafka.RequireAll,
	}
	p.reader = kafka.NewReader(kafka.ReaderConfig{
		Brokers:        p.config.Brokers,
		GroupID:        p.config.GroupId,
		Topic:          p.config.Topic,
		MinBytes:       1,
		MaxBytes:       10 * 1024 * 1024,
		CommitInterval: time.Second,
	})
}

// Metodo para envio de mensagnens para o tópico do Kafka.
func (p *KafkaClient) SendMessage(ctx context.Context, value []byte) error {
	ctx, span := p.tracer.Start(ctx, "Kafka.SendMessage", trace.WithSpanKind(trace.SpanKindClient))
	defer span.End()
	messageKey := uuid.NewString()
	span.SetAttributes(
		semconv.MessagingSystemKafka,
		semconv.MessagingOperationTypeSend,
		semconv.MessagingDestinationName(p.config.Topic),
		semconv.ServerAddress(strings.Join(p.config.Brokers, ", ")),
		semconv.MessagingKafkaMessageKey(messageKey),
	)
	p.initResources()
	// propaga o contexto de telemetria para os headers da mensagem do Kafka.
	propagator := otel.GetTextMapPropagator()
	carrier := propagation.MapCarrier{}
	propagator.Inject(ctx, carrier)
	headers := make([]kafka.Header, 0, len(carrier))
	for k, v := range carrier {
		headers = append(headers, kafka.Header{
			Key:   k,
			Value: []byte(v),
		})
	}
	msg := kafka.Message{
		Key:     []byte(messageKey),
		Value:   value,
		Headers: headers,
	}
	err := p.writer.WriteMessages(ctx, msg)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "failed to send message")
		return err
	}
	return nil
}

// Metodo para leitura de mensagens do tópico do Kafka.
func (p *KafkaClient) ReadMessage(ctx context.Context) ([]*MessageContext, error) {
	p.initResources()
	message, err := p.reader.ReadMessage(ctx)
	if err != nil {
		return nil, err
	}
	// extrai o contexto de telemetria dos headers da mensagem do Kafka.
	propagator := otel.GetTextMapPropagator()
	carrier := propagation.MapCarrier{}
	for _, header := range message.Headers {
		carrier[header.Key] = string(header.Value)
	}
	ctx = propagator.Extract(context.Background(), carrier)
	ctx, span := p.tracer.Start(ctx, "Kafka.ReadMessage", trace.WithSpanKind(trace.SpanKindClient))
	defer span.End()
	span.SetAttributes(
		semconv.MessagingSystemKafka,
		semconv.MessagingOperationTypeReceive,
		semconv.MessagingConsumerGroupName(p.config.GroupId),
		semconv.MessagingDestinationName(p.config.Topic),
		semconv.ServerAddress(strings.Join(p.config.Brokers, ", ")),
		semconv.MessagingKafkaMessageKey(string(message.Key)),
		semconv.MessagingKafkaOffset(int(message.Offset)),
		semconv.MessagingDestinationPartitionID(fmt.Sprintf("%d", message.Partition)),
	)
	messageContext := &MessageContext{
		Context:  ctx,
		Id:       string(message.Key),
		Body:     string(message.Value),
		Received: time.Now(),
		Source:   "Kafka",
		Commit:   func(ctx context.Context) error { return nil },
	}
	return []*MessageContext{messageContext}, nil
}
