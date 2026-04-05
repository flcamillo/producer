package main

import (
	"context"
	"log/slog"
	"sync"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"
)

// Define a configuração do Orchestrator.
type OrchestratorConfig struct {
	// URL da fila AWS SQS para consumir mensagens.
	SqsQueueUrl string
	// cliente do AWS SQS para consumir mensagens da fila AWS SQS.
	SqsService SqsService
	// Brokers é uma lista de endereços dos brokers do Kafka, no formato
	// "host:port".
	KafkaBrokers []string
	// Topic é o nome do tópico do Kafka ao qual o cliente irá se conectar.
	KafkaTopic string
	// GroupId é o ID do grupo de consumidores ao qual o cliente pertence.
	KafkaGroupId string
	// Canal para as menagens recebidas para processamento.
	MessageChan chan *MessageContext
	// Número máximo de workers para processar as mensagens da fila AWS SQS.
	MaxWorkers int
}

// Orchestrator é a estrutura principal que gerencia o processo de consumo e
// processamento de mensagens das filas.
type Orchestrator struct {
	// Configuração gerais.
	config *OrchestratorConfig
	// Tracer para criar spans de telemetria durante o processo.
	tracer trace.Tracer
	// SqsConsumer para consumir mensagens da fila AWS SQS.
	sqsConsumer *SqsConsumer
	// KafkaConsumer para consumir mensagens do tópico Kafka.
	kafkaConsumer *KafkaConsumer
	// Worker para processar as mensagens recebidas da fila AWS SQS.
	workers []*Worker
}

// Construtor para criar uma nova instância do Orchestrator.
func NewOrchestrator(config *OrchestratorConfig) *Orchestrator {
	var workers []*Worker
	configWorker := &WorkerConfig{
		KafkaBrokers: config.KafkaBrokers,
		KafkaTopic:   config.KafkaTopic,
		MessageChan:  config.MessageChan,
	}
	for i := 0; i < config.MaxWorkers; i++ {
		workers = append(workers, NewWorker(i, configWorker))
	}
	return &Orchestrator{
		config: config,
		tracer: otel.Tracer("Orchestrator"),
		sqsConsumer: NewSqsConsumer(&SqsConsumerConfig{
			SqsService:  config.SqsService,
			QueueUrl:    config.SqsQueueUrl,
			MessageChan: config.MessageChan,
		}),
		kafkaConsumer: NewKafkaConsumer(&KafkaConsumerConfig{
			KafkaBrokers: config.KafkaBrokers,
			KafkaTopic:   config.KafkaTopic,
			KafkaGroupId: config.KafkaGroupId,
			MessageChan:  config.MessageChan,
		}),
		workers: workers,
	}
}

// Inicia o processo de consumo e processamento de mensagens.
func (p *Orchestrator) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	// agenda uma funcão para aguardar todos os processos terminarem
	// os workers só serão encerrados com o fechamando do canal de mensagens
	wgWorker := sync.WaitGroup{}
	wgConsumer := sync.WaitGroup{}
	defer func() {
		cancel()
		wgConsumer.Wait()
		close(p.config.MessageChan)
		wgWorker.Wait()
	}()
	// incia todos os workers em processos separados
	for _, worker := range p.workers {
		wgWorker.Go(func() {
			worker.Run(ctx)
		})
	}
	// inicia os consumidores
	errChan := make(chan error, 2)
	//wgConsumer.Go(func() {
	//	errChan <- p.sqsConsumer.Run(ctx)
	//})
	wgConsumer.Go(func() {
		errChan <- p.kafkaConsumer.Run(ctx)
	})
	// aguarda por erro ou cancelamento
	select {
	case <-ctx.Done():
		slog.InfoContext(ctx, "stopping Worker due to context cancellation...")
		return nil
	case err := <-errChan:
		return err
	}
}
