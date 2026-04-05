package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	semconv "go.opentelemetry.io/otel/semconv/v1.40.0"
	"go.opentelemetry.io/otel/trace"
)

// Define a estrutura para a configuração do processo responsável por consumir mensagens
type KafkaConsumerConfig struct {
	// Brokers é uma lista de endereços dos brokers do Kafka, no formato
	// "host:port".
	KafkaBrokers []string
	// Topic é o nome do tópico do Kafka ao qual o cliente irá se conectar.
	KafkaTopic string
	// GroupId é o ID do grupo de consumidores ao qual o cliente pertence.
	KafkaGroupId string
	// Canal para enviar as menagens recebidas para processamento.
	MessageChan chan *MessageContext
}

// Define a estrutura para o processo responsável por consumir mensagens
// do Kafka.
type KafkaConsumer struct {
	// Configuração gerais.
	config *KafkaConsumerConfig
	// Reader para leitura de mensagens do Kafka.
	reader KafkaReaderService
	// Tracer para criar spans de telemetria durante o processo.
	tracer trace.Tracer
	// metricas de requisições
	messageCounter       metric.Int64Counter
	messageWaitHistogram metric.Float64Histogram
}

// Construtor para criar uma nova instância do KafkaConsumer.
func NewKafkaConsumer(config *KafkaConsumerConfig) *KafkaConsumer {
	consumer := &KafkaConsumer{
		tracer: otel.Tracer("KafkaConsumer"),
		config: config,
		reader: kafka.NewReader(kafka.ReaderConfig{
			Brokers:        config.KafkaBrokers,
			GroupID:        config.KafkaGroupId,
			Topic:          config.KafkaTopic,
			MinBytes:       1,
			MaxBytes:       10 * 1024 * 1024,
			CommitInterval: time.Second,
		}),
	}
	// configura as metricas
	meter := otel.Meter("KafkaConsumer.metrics")
	if counter, err := meter.Int64Counter("custom.KafkaConsumer.messages.received",
		metric.WithDescription("The number of messages received from queue"),
		metric.WithUnit("{messages}")); err == nil {
		consumer.messageCounter = counter
	} else {
		panic(err)
	}
	if histogram, err := meter.Float64Histogram("custom.KafkaConsumer.messages.wait.duration",
		metric.WithDescription("Message waiting time before being queued for a worker."),
		metric.WithUnit("s")); err == nil {
		consumer.messageWaitHistogram = histogram
	} else {
		panic(err)
	}
	return consumer
}

// Método para iniciar o processo de consumo de mensagens do kafka.
func (p *KafkaConsumer) Run(ctx context.Context) error {
	slog.InfoContext(ctx, "starting KafkaConsumer...")
	defer slog.WarnContext(ctx, "KafkaConsumer stopped")
	defer p.reader.Close()
	for {
		select {
		case <-ctx.Done():
			slog.InfoContext(ctx, "stopping KafkaConsumer due to context cancellation...")
			return nil
		default:
			messages, err := p.receiveMessage(ctx)
			if err != nil {
				slog.ErrorContext(ctx, "failed to receive messages",
					slog.Any("error", err),
				)
				return err
			}
			if len(messages) == 0 {
				continue
			}
			// envia as mensagens recebidas para o worker incrementando as
			// as metricas de quantidade de mensagens recebidas e também a
			// metrica que indica quanto tempo levou para a mensagem ser
			// enfileirada para o worker
			p.messageCounter.Add(ctx, int64(len(messages)))
			for _, msg := range messages {
				started := time.Now()
				p.config.MessageChan <- msg
				p.messageWaitHistogram.Record(ctx, time.Since(started).Seconds())
			}
		}
	}
}

// Metodo para leitura de mensagens do tópico do Kafka.
func (p *KafkaConsumer) receiveMessage(ctx context.Context) (messagesContext []*MessageContext, err error) {
	message, err := p.reader.ReadMessage(ctx)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return nil, nil
		}
		return nil, err
	}
	// extrai o contexto de telemetria dos headers da mensagem do Kafka.
	propagator := otel.GetTextMapPropagator()
	carrier := propagation.MapCarrier{}
	for _, header := range message.Headers {
		carrier[header.Key] = string(header.Value)
	}
	ctx = propagator.Extract(context.Background(), carrier)
	// como o cliente do Kafka não gera spans automaticamente, é necessário
	// criar um span para representar o processo de leitura da mensagem do Kafka,
	// e adicionar os atributos de telemetria relacionados ao Kafka.
	ctx, span := p.tracer.Start(ctx, "Kafka.ReadMessage", trace.WithSpanKind(trace.SpanKindClient))
	defer span.End()
	span.SetAttributes(
		semconv.MessagingSystemKafka,
		semconv.MessagingOperationTypeReceive,
		semconv.MessagingConsumerGroupName(p.config.KafkaGroupId),
		semconv.MessagingDestinationName(p.config.KafkaTopic),
		semconv.ServerAddress(strings.Join(p.config.KafkaBrokers, ", ")),
		semconv.MessagingKafkaMessageKey(string(message.Key)),
		semconv.MessagingKafkaOffset(int(message.Offset)),
		semconv.MessagingDestinationPartitionID(fmt.Sprintf("%d", message.Partition)),
	)
	// a função de commit para o Kafka é vazia, pois o cliente do Kafka já
	// faz o commit automático das mensagens lidas
	messagesContext = append(messagesContext, &MessageContext{
		Context:  ctx,
		Id:       uuid.NewString(),
		Body:     string(message.Value),
		Received: time.Now(),
		Source:   "Kafka",
		Commit:   func(ctx context.Context) error { return nil },
	})
	return messagesContext, nil
}
