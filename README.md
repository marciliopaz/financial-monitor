# financial-monitor

Projeto final de orquestracao: Prefect 3.7.6, PostgreSQL, Docker e Yahoo Finance.

## Iniciar (PowerShell)
1. Instale Docker Desktop e mantenha-o aberto.
2. Copie `.env.example` para `.env` e defina `POSTGRES_PASSWORD`. Em `POSTGRES_PASSWORD_URLENCODED`, informe a mesma senha com caracteres reservados de URL codificados (por exemplo, `@` como `%40`).
3. Rode `docker compose up -d --build`.
4. Confira `docker compose ps -a` e `docker compose logs prefect-init`.
5. Abra http://localhost:4200 e confira Work Pools e Deployments.
6. Em Deployments, execute manualmente `coleta-mercado` com Quick Run.
7. Depois execute `calculo-indicadores` e `geracao-alertas` nessa ordem.

## Arquitetura
Prefect Server -> Work Pool process -> Worker Docker -> yfinance -> PostgreSQL (banco financial_monitor). O banco prefect armazena os metadados do orquestrador. O codigo Python e copiado para a imagem do worker.

## Conceitos
- `@flow`, `@task` e `.map()` para fan-out/fan-in.
- Retry nas consultas externas.
- `ON CONFLICT` e chaves naturais para idempotencia.
- Persistencia em PostgreSQL e logs no Prefect.
- Coleta automatica a cada 15 minutos; os outros dois deployments ainda sao manuais.

## Consultar dados
`docker compose exec postgres psql -U postgres -d financial_monitor -c "SELECT ticker,count(*) FROM cotacoes GROUP BY ticker;"`

## Proximos passos para entrega
Configurar Automations: coleta Completed -> calculo-indicadores; calculo-indicadores Completed -> geracao-alertas. Testar falhas, adicionar evidencias e link do pitch de 5 a 10 minutos.

## Limitacoes
A API publica pode limitar chamadas ou deixar de fornecer cotacoes; a coleta falha explicitamente se algum ativo falhar. Dados de bolsa usam o ultimo fechamento disponivel. Alertas sao registros no banco, nao notificacoes externas. Nao se trata de recomendacao financeira.
