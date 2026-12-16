# ourcar-shop-notification-lambda

Função Python 3.13 com handler `handler.handler`, para execução fora da VPC com timeout de 45 s. O código usa a biblioteca padrão e o SDK Boto3 fornecido pelo runtime Lambda.
Tem o objetivo de envio de notificações por e-mail utilizando SMTP. 

## Entrada e envio

A função recebe lotes de `notification-command-queue` com `ReportBatchItemFailures`. Valida os envelopes v1 de `SendEmail` e envia e-mails em texto UTF-8 para o `buyerEmail` do payload.

| Template | Produtor | Dados |
| --- | --- | --- |
| `PAYMENT_CODE` | Payment | Código, URL HTTPS e prazo de pagamento. Códigos vencidos são descartados. |
| `READY_FOR_PICKUP` | Orchestrator | Confirmação de que o veículo está pronto para retirada. |
| `ORDER_CANCELED` | Orchestrator | Confirmação do cancelamento e motivo da SAGA. |

## SMTP e credenciais

Gmail SMTP com STARTTLS obrigatório em `smtp.gmail.com:587`, com credenciais do AWS Secrets Manager em `ourcar-shop/prod/notification-smtp`. O JSON aceita `smtp_host` e `smtp_port` opcionais, `smtp_user` (alternativas `username` e `user`) e `smtp_password` (alternativa `password`). Use a Senha de App do Gmail. A conta autenticada é o remetente `From`.

A função lê o segredo com `secretsmanager:GetSecretValue` e reutiliza a configuração entre invocações quentes. Falha de autenticação limpa o cache. O cliente verifica o certificado e usa timeout de 10 s por operação de socket.

## Deduplicação e retry

- O `messageId` do envelope identifica a entrega em `ourcar-shop-notification-delivery`. Uma gravação condicional reserva o envio por 60 s. O aceite SMTP gera `SENT`. Código vencido gera `SKIPPED`. Estados terminais impedem reenvio.
- A fila entrega um registro por invocação com 270 s de visibilidade por padrão. Falhas de configuração, autenticação ou envio retornam o ID do SQS em `batchItemFailures` para retry e eventual DLQ. Envelopes inválidos são descartados.
- Uma recusa explícita libera o bloqueio. Após timeout ambíguo, ele expira antes da próxima tentativa. Se o servidor aceitou a mensagem e a gravação de `SENT` falhou, pode haver duplicidade.
- Os logs omitem endereços, conteúdo, credenciais e detalhes da exceção.

## Configuração

| Variável | Uso |
| --- | --- |
| `SMTP_SECRET_ID` | Padrão `ourcar-shop/prod/notification-smtp` |
| `AWS_REGION_NAME` | Região configurada pelo Terraform. Alternativa `AWS_REGION` do runtime. |
| `NOTIFICATION_TABLE_NAME` | Padrão `ourcar-shop-notification-delivery` |
| `NOTIFICATION_TTL_SECONDS` | Opcional, padrão `2592000` (30 dias) |

## Testes e empacotamento

No diretório do projeto, execute com Python 3.13.

```powershell
python -B -m unittest discover -s tests -v
python -B build_zip.py
```

Os testes usam mocks de DynamoDB, SMTP e Secrets Manager e dispensam AWS e rede. O build gera `dist/notification-lambda.zip` com `handler.py` na raiz e verifica a integridade do ZIP.

O CD atualiza o ZIP da função criada pelo Terraform. Habilite o consumo após publicar o handler e validar o envio.
