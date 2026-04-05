package main

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// Define a estrutura para a configuração do processo responsável por consumir mensagens
type SqsConsumerConfig struct {
	// Client AWS SQS para executar operações na fila.
	SqsService SqsService
	// URL da fila AWS SQS para consumo de mensagens.
	QueueUrl string
	// Canal para enviar as menagens recebidas para processamento.
	MessageChan chan *MessageContext
}

// Define a estrutura para o processo responsável por consumir mensagens da
// fila AWS SQS.
type SqsConsumer struct {
	// Configuração gerais.
	config *SqsConsumerConfig
	// Tracer para criar spans de telemetria durante o processo.
	tracer trace.Tracer
	// metricas de requisições
	messageCounter       metric.Int64Counter
	messageWaitHistogram metric.Float64Histogram
}

// Construtor para criar uma nova instância do SqsConsumer.
func NewSqsConsumer(config *SqsConsumerConfig) *SqsConsumer {
	consumer := &SqsConsumer{
		tracer: otel.Tracer("SQSConsumer"),
		config: config,
	}
	// configura as metricas
	meter := otel.Meter("SQSConsumer.metrics")
	if counter, err := meter.Int64Counter("custom.sqsconsumer.messages.received",
		metric.WithDescription("The number of messages received from queue"),
		metric.WithUnit("{messages}")); err == nil {
		consumer.messageCounter = counter
	} else {
		panic(err)
	}
	if histogram, err := meter.Float64Histogram("custom.sqsconsumer.messages.wait.duration",
		metric.WithDescription("Message waiting time before being queued for a worker."),
		metric.WithUnit("s")); err == nil {
		consumer.messageWaitHistogram = histogram
	} else {
		panic(err)
	}
	return consumer
}

// Método para iniciar o processo de consumo de mensagens da fila AWS SQS.
func (p *SqsConsumer) Run(ctx context.Context) error {
	slog.InfoContext(ctx, "starting SqsConsumer...")
	defer slog.WarnContext(ctx, "SqsConsumer stopped")
	for {
		select {
		case <-ctx.Done():
			slog.InfoContext(ctx, "stopping SqsConsumer due to context cancellation...")
			return nil
		default:
			messages, err := p.receiveMessage(ctx)
			if err != nil {
				if errors.Is(err, context.Canceled) {
					return nil
				}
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

// Recebe as mensagens do AWS SQS.
func (p *SqsConsumer) receiveMessage(ctx context.Context) (messagesContext []*MessageContext, err error) {
	out, err := p.config.SqsService.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
		QueueUrl:            &p.config.QueueUrl,
		MaxNumberOfMessages: 10,
		WaitTimeSeconds:     10,
	})
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return nil, nil
		}
		return nil, err
	}
	// para cada mensagem recebida deve extrair o contexto de telemetria
	// dos atributos da mensagem e criar o MessageContext
	propagartor := otel.GetTextMapPropagator()
	for _, message := range out.Messages {
		carrier := propagation.MapCarrier{}
		for k, v := range message.Attributes {
			carrier[k] = v
		}
		ctx = propagartor.Extract(context.Background(), carrier)
		messagesContext = append(messagesContext, &MessageContext{
			Context:  ctx,
			Id:       *message.MessageId,
			Body:     *message.Body,
			Received: time.Now(),
			Source:   "AWS SQS",
			Commit: func(ctx context.Context) error {
				_, err := p.config.SqsService.DeleteMessage(ctx, &sqs.DeleteMessageInput{
					QueueUrl:      &p.config.QueueUrl,
					ReceiptHandle: message.ReceiptHandle,
				})
				return err
			},
		})
	}
	return messagesContext, nil
}
