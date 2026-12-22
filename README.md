# Financial Monitor

**Projeto Final: Orquestração de Workflows | PUC Minas**

Pipeline financeiro que coleta cotações, calcula indicadores técnicos, persiste histórico e registra alertas configuráveis, utilizando Prefect, PostgreSQL e Docker.

## Problema e objetivo

Monitorar manualmente ações, índices e criptomoedas dificulta manter histórico confiável e aplicar regras consistentes. O projeto automatiza a coleta e análise de cinco ativos: `PETR4.SA`, `VALE3.SA`, `^BVSP`, `BTC-USD` e `ETH-USD`. Os preços são obtidos via biblioteca `yfinance` (Yahoo Finance), sujeitos a atrasos e indisponibilidade.

## Arquitetura

- **Prefect Server 3.7.6:** UI, agendamentos, estados e deployments.
- **Work Pool `financial-monitor` (process):** distribui execuções aos workers.
- **Prefect Worker em Docker:** executa os flows, com código incorporado na imagem.
- **PostgreSQL 16:** banco `prefect` para metadados e banco `financial_monitor` para histórico, indicadores e alertas.
- **Python, pandas, SQLAlchemy e yfinance:** coleta, análise e persistência.

### Encadeamento automático

1. Deployment `coleta-mercado`: agendado a cada 15 minutos; busca ativos em paralelo com `.map()` e grava o histórico.
2. **Automation `01 - Calcular Indicadores`:** quando `coleta-mercado` entra em `Completed`, dispara o deployment `calculo-indicadores`.
3. **Automation `02 - Gerar Alertas`:** quando `calculo-indicadores` entra em `Completed`, dispara o deployment `geracao-alertas`.

Os flows não chamam uns aos outros diretamente. Os dados intermediários são compartilhados pelo PostgreSQL, permitindo execução em contêineres distintos. As duas Automations são criadas ou atualizadas por nome no `deploy.py`, sem configuração manual em uma instalação nova.

## Por que Prefect?

Foi estudado no Laboratório Encontro 05 e oferece `@flow`, `@task`, `.map()`, retries, Deployments, Work Pools e Automations com abordagem Python. O MLflow é opcional no enunciado e não foi incluído, pois não há treinamento de modelos.

## Estrutura

- `flows/`: três flows independentes.
- `tasks/`: tarefas Prefect.
- `services/`: coleta de mercado e cálculo de indicadores.
- `database/`: conexão e repositórios SQL.
- `config/ativos.json`: ativos monitorados.
- `config/regras_alertas.json`: limites de alertas.
- `sql/init.sql`: bancos e tabelas na primeira inicialização.
- `deploy.py`: deployments, agendamento e Automations nomeadas.
- `Dockerfile`, `docker-compose.yml`, `requirements.txt`: ambiente reproduzível.

## Execução do zero

**Pré-requisitos:** Docker e Docker Compose, internet e porta `4200` livre. Não é necessário instalar Python localmente.

1. Instale Docker Desktop no Windows ou macOS, ou Docker Engine com Docker Compose no Linux.
2. Abra o terminal na raiz deste repositório.
3. Crie o arquivo de ambiente.

**Windows — PowerShell:**

```powershell
Copy-Item .env.example .env
```

**Linux/macOS — terminal:**

```bash
cp .env.example .env
```

Edite o arquivo `.env` antes de iniciar:

```dotenv
POSTGRES_PASSWORD=uma-senha-segura
POSTGRES_PASSWORD_URLENCODED=uma-senha-segura
PREFECT_UI_API_URL=http://localhost:4200/api
```

Use uma senha sem caracteres reservados de URL, como `@`, `:`, `/`, `?`, `#`, `%` ou espaços. Quando não houver esses caracteres, use exatamente o mesmo valor em `POSTGRES_PASSWORD` e `POSTGRES_PASSWORD_URLENCODED`. Se precisar de caracteres reservados, codifique a senha em `POSTGRES_PASSWORD_URLENCODED` com a codificação URL correspondente.

Os comandos abaixo são os mesmos no Windows, Linux e macOS:

```text
docker compose config
docker compose up -d --build
docker compose ps -a
docker compose logs prefect-init
```

No computador que executa o Docker, acesse **http://localhost:4200**. De outro computador da rede, substitua `localhost` pelo endereço IP ou nome do servidor:

```text
http://IP_DO_SERVIDOR:4200
```

Para esse acesso remoto, configure antes de iniciar:

```dotenv
PREFECT_UI_API_URL=http://IP_DO_SERVIDOR:4200/api
```

O firewall do servidor também deve permitir a porta TCP `4200`. Use HTTPS e autenticação adicional em ambientes públicos ou não confiáveis.

Verifique na interface:

- **Work Pools:** `financial-monitor`, com Worker **Online**.
- **Deployments:** `coleta-mercado`, `calculo-indicadores`, `geracao-alertas`.
- **Automations:** `01 - Calcular Indicadores` e `02 - Gerar Alertas`, habilitadas.

Em **Deployments → coleta-mercado → Run → Quick Run**, dispare apenas a coleta. Em **Runs**, confira os três flows em `Completed`, disparados na sequência.

**Instalações já existentes:** desabilite ou exclua Automations antigas, manuais ou geradas por triggers de deployments, para evitar disparos duplicados.

## Quando o PostgreSQL retorna `password authentication failed`

O volume PostgreSQL já criado não altera a senha automaticamente quando `POSTGRES_PASSWORD` é modificado. Isso acontece, por exemplo, ao reutilizar o projeto em outra máquina ou ao trocar o valor do `.env` depois da primeira inicialização.

Escolha uma das opções abaixo.

### Opção 1 — Reutilizar os dados existentes

Defina no `.env` a mesma senha usada na primeira inicialização da máquina. Os dois campos devem continuar com o mesmo valor para senhas sem caracteres reservados:

```dotenv
POSTGRES_PASSWORD=a-mesma-senha-anterior
POSTGRES_PASSWORD_URLENCODED=a-mesma-senha-anterior
PREFECT_UI_API_URL=http://localhost:4200/api
```

Recrie os contêineres a partir da configuração atual:

```text
docker compose down
docker compose up -d --build
docker compose ps -a
docker compose logs --tail=100 prefect-server postgres prefect-init
```

Não use `docker compose down -v` nessa opção.

### Opção 2 — Apagar os dados locais e iniciar novamente

Use esta opção somente quando o histórico local puder ser descartado. Ela remove o volume PostgreSQL e todos os dados nele:

```text
docker compose down -v
```

Confirme uma nova senha no `.env`, sem caracteres reservados de URL, recrie o volume e inicie novamente:

```text
docker compose up -d --build
docker compose ps -a
docker compose logs --tail=100 prefect-server postgres prefect-init
```

Depois da reinicialização limpa, aguarde o banco ficar `healthy` antes de executar o Prefect:

```text
docker compose ps postgres
```

## Atualizar deployments e Automations

Após alterar `deploy.py`:

```text
docker compose build
docker compose up -d --force-recreate prefect-init
docker compose logs prefect-init
```

O log deve indicar registro dos três deployments e criação ou atualização das Automations com os nomes padronizados. Se o `prefect-init` falhar, consulte os logs antes de prosseguir. Alterações nos flows ou JSONs exigem também reconstrução do worker:

```text
docker compose up -d --build --force-recreate prefect-worker
```

## Consultas de verificação

```powershell
docker compose exec postgres psql -U postgres -d financial_monitor -c "SELECT ticker, COUNT(*) AS registros FROM cotacoes GROUP BY ticker ORDER BY ticker;"
docker compose exec postgres psql -U postgres -d financial_monitor -c "SELECT ticker, sma20, rsi14 FROM indicadores ORDER BY ticker;"
docker compose exec postgres psql -U postgres -d financial_monitor -c "SELECT ticker, tipo, mensagem FROM alertas ORDER BY ticker;"
```

## Indicadores e alertas

- **SMA20:** média móvel simples dos últimos 20 fechamentos diários.
- **RSI14:** índice de força relativa de 14 períodos.
- **Regras:** RSI acima de 70, RSI abaixo de 30 e preço do BTC acima do limite configurado (exemplo: US$ 100.000).
- Os alertas são gravados na tabela `alertas`; o MVP não envia e-mail nem Telegram.

As regras ficam em `config/regras_alertas.json`. Os limites são exemplos de monitoramento, não recomendações de investimento.

## Resiliência, idempotência e observabilidade

- **Retry:** falhas de API disparam novas tentativas automáticas. Uma coleta com falha após esgotar tentativas termina em `Failed` e não dispara a Automation dependente de `Completed`.
- **Recuperação do PostgreSQL:** o Prefect aguarda até 30 segundos para abrir conexão com o banco; o Compose concede até 3 minutos para o PostgreSQL encerrar com segurança e reinicia os serviços principais após falhas. Isso ajuda em lentidão transitória, mas não substitui corrigir falta de espaço ou I/O lento no host.
- **Idempotência:** chaves compostas e `ON CONFLICT` impedem duplicação para a mesma combinação de ativo e data da cotação; indicadores e alertas também têm restrições de unicidade.
- **Observabilidade:** a UI do Prefect mostra execuções, tasks, estados, logs, workers e Automations.

Consulta para verificar duplicidades:

```powershell
docker compose exec postgres psql -U postgres -d financial_monitor -c "SELECT ticker, data_cotacao, COUNT(*) FROM cotacoes GROUP BY ticker, data_cotacao HAVING COUNT(*) > 1;"
```

## Testes e evidências

Foram realizados testes de coleta dos cinco ativos, persistência histórica, cálculo de SMA20/RSI14, disparo controlado de alertas, reexecução idempotente, encadeamento via Automations e falha simulada com ticker inválido para observar retries e estado `Failed`.

Recomenda-se incluir no repositório capturas reais dos contêineres, Work Pool Online, Automations nomeadas, três execuções em sequência, logs de retries e consultas SQL. Não inclua segredos nas evidências.

## Decisões e limitações

- O código fica dentro da imagem Docker dos workers, como na Parte 2 do Laboratório Encontro 05.
- Os dados de negócio são persistidos no PostgreSQL para permitir comunicação entre flows sem depender de arquivos locais.
- A fonte externa pode ter limites e períodos sem negociação; o projeto não garante dados em tempo real.
- Uma falha de ativo torna a coleta inteira `Failed`, escolha conservadora para evitar análise de dados incompletos.
- Melhorias futuras: validação mais abrangente, notificações externas, dashboard, testes automatizados e configuração das regras no banco.

Para parar sem apagar o banco: `docker compose down`. **Não use `docker compose down -v`**, pois isso remove os volumes. O script SQL de inicialização é aplicado apenas na criação de um volume novo.

## Entrega

- **Repositório:** https://github.com/marciliopaz/financial-monitor
- **Pitch em vídeo (5 a 10 minutos):** Irei incluir o link do video aqui
Projeto acadêmico demonstrativo. Para fins educacionais.
