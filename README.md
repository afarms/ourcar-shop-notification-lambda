# ourcar-shop-notification-lambda

Função Python 3.13 com handler `handler.handler`, para execução fora da VPC com timeout de 10 s. O código usa a biblioteca padrão e o SDK Boto3 fornecido pelo runtime Lambda.

## Entrada e envio

A função recebe lotes de `notification-command-queue` com `ReportBatchItemFailures`. Valida os envelopes v1 de `SendEmail` e envia e-mails em texto UTF-8 para o `buyerEmail` do payload.

| Template | Produtor | Dados |
| --- | --- | --- |
| `PAYMENT_CODE` | Payment | Código, URL HTTPS e prazo de pagamento. Códigos vencidos são descartados. |
| `READY_FOR_PICKUP` | Orchestrator | Confirmação de que o veículo está pronto para retirada. |
| `ORDER_CANCELED` | Orchestrator | Confirmação do cancelamento e motivo da SAGA. |

A PK `messageId` da tabela é o ID do envelope, enquanto `batchItemFailures[].itemIdentifier` usa o ID do registro SQS. A gravação inicial usa `attribute_not_exists(messageId)` e `expiresAt` em segundos Unix. Após o aceite do SES, a função grava `SENT`. Reentregas com estado terminal são confirmadas. Envios com lease ativo aguardam nova entrega. Uma recusa transitória explícita libera o lease. Após timeout ambíguo ou falha ao gravar `SENT`, a próxima tentativa aguarda a expiração do lease de 30 s. Se o SES já tiver aceitado o envio, essa retentativa pode gerar uma duplicata.

Envelopes inválidos e rejeições permanentes do SES são registrados de forma genérica e confirmados. Códigos vencidos ficam em `SKIPPED` e rejeições permanentes em `FAILED`. Falhas recuperáveis e registros ainda sem tempo para processamento retornam ao SQS. Logs omitem endereço, código, URL, payload e detalhes das exceções AWS.

## Variáveis de ambiente

| Variável | Valor |
| --- | --- |
| `SES_SENDER_EMAIL` | Endereço da identidade verificada no SES |
| `SES_SENDER_NAME` | Opcional, padrão `OurCar Notification` |
| `AWS_REGION_NAME` | Região configurada pelo Terraform. Alternativa `AWS_REGION` do runtime. |
| `NOTIFICATION_TABLE_NAME` | Padrão `ourcar-shop-notification-delivery` |
| `NOTIFICATION_TTL_SECONDS` | Opcional, padrão `2592000` (30 dias) |

## Testes e empacotamento

No diretório do projeto, execute com Python 3.13.

```powershell
python -B -m unittest discover -s tests -v
python -B build_zip.py
```

Os testes usam mocks de DynamoDB e SES e dispensam AWS e rede. O build gera `dist/notification-lambda.zip` com `handler.py` na raiz e verifica a integridade do ZIP.

Na Fase 4.4, publique o ZIP funcional na Lambda provisionada. O Terraform empacota o stub de infraestrutura na criação e ignora alterações posteriores do código. Configure `SES_SENDER_NAME` e `NOTIFICATION_TTL_SECONDS` na implantação caso precise alterar os padrões. Habilite o mapeamento SQS depois de publicar o código funcional e verificar a identidade SES.
