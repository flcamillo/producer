package main

import (
	"context"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// Configuração do cliente SQS, contendo os parâmetros necessários para a
// conexão e operação com o serviço SQS.
type SqsClientConfig struct {
	// URL da fila AWS SQS para consumo de mensagens.
	QueueUrl string
	// Client AWS SQS para executar operações na fila.
	SqsService SqsService
}

// Estrutura do cliente SQS.
type SqsClient struct {
	// Configuração gerais.
	config *SqsClientConfig
	// Tracer para criar spans de telemetria durante o processo.
	tracer trace.Tracer
}

// Construtor para criar uma nova instância do SqsClient.
func NewSqsClient(config *SqsClientConfig) *SqsClient {
	client := &SqsClient{
		tracer: otel.Tracer("SqsClient"),
		config: config,
	}
	return client
}

// Metodo para envio de mensagnens para a fila do SQS.
func (p *SqsClient) SendMessage(ctx context.Context, value []byte) error {
	// propaga o contexto de telemetria para os headers da mensagem do SQS.
	propagator := otel.GetTextMapPropagator()
	carrier := propagation.MapCarrier{}
	propagator.Inject(ctx, carrier)
	attrs := make(map[string]types.MessageAttributeValue)
	for k, v := range carrier {
		attrs[k] = types.MessageAttributeValue{
			DataType:    aws.String("String"),
			StringValue: aws.String(v),
		}
	}
	_, err := p.config.SqsService.SendMessage(ctx, &sqs.SendMessageInput{
		QueueUrl:          aws.String(p.config.QueueUrl),
		MessageBody:       aws.String(string(value)),
		MessageAttributes: attrs,
	})
	if err != nil {
		return err
	}
	return nil
}

// Metodo para leitura de mensagens da fila do SQS.
func (p *SqsClient) ReadMessage(ctx context.Context) ([]*MessageContext, error) {
	messagesOutput, err := p.config.SqsService.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
		QueueUrl:              aws.String(p.config.QueueUrl),
		MessageAttributeNames: []string{"All"},
		MaxNumberOfMessages:   10,
		WaitTimeSeconds:       20,
	})
	if err != nil {
		return nil, err
	}
	if len(messagesOutput.Messages) == 0 {
		return nil, nil
	}
	// extrai o contexto de telemetria dos atributos da mensagem do SQS
	// e cria um MessageContext para cada mensagem recebida.
	var messages []*MessageContext
	propagator := otel.GetTextMapPropagator()
	for _, message := range messagesOutput.Messages {
		carrier := propagation.MapCarrier{}
		for key, value := range message.Attributes {
			carrier[key] = string(value)
		}
		ctx = propagator.Extract(context.Background(), carrier)
		messageContext := &MessageContext{
			Context:  ctx,
			Id:       *message.MessageId,
			Body:     *message.Body,
			Received: time.Now(),
			Source:   "AWS SQS",
			Commit: func(ctx context.Context) error {
				_, err := p.config.SqsService.DeleteMessage(ctx, &sqs.DeleteMessageInput{
					QueueUrl:      aws.String(p.config.QueueUrl),
					ReceiptHandle: message.ReceiptHandle,
				})
				return err
			},
		}
		messages = append(messages, messageContext)
	}
	return messages, nil
}
