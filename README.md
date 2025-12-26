# Kafka Go Scalable Worker

Worker Kafka escalável em Go projetado para processar **1 milhão de mensagens por minuto** (~16.667 msg/s).

## 🎯 Objetivo

Desenvolver um worker Kafka de alta performance capaz de processar 1M mensagens em 1 minuto, utilizando padrões de arquitetura limpa e otimizações de concorrência.

## 🏗️ Arquitetura

O projeto segue os princípios de **Clean Architecture**:

```
cmd/
  └── worker/          # Entry point da aplicação
  └── producer/         # Producer de teste para enviar mensagens

internal/
  ├── application/      # Camada de aplicação (use cases)
  │   ├── worker/       # Lógica do worker pool
  │   └── process_event.go
  ├── domain/           # Entidades de domínio
  ├── adapters/         # Adaptadores externos
  │   ├── kafka/        # Adapter do Kafka
  │   └── processor/    # Processadores de mensagens
  └── config/           # Configurações

infra/
  └── docker-compose.yml  # Infraestrutura local (Kafka, Zookeeper, Kafka UI)
```

## 🛠️ Tecnologias

- **Go 1.25+** - Linguagem principal
- **Kafka** (segmentio/kafka-go) - Cliente Kafka
- **Docker Compose** - Infraestrutura local
- **Clean Architecture** - Organização do código
- **Worker Pool Pattern** - Processamento concorrente

## ⚙️ Configuração

O worker está configurado para alta performance:

- **300 workers** - Goroutines processando mensagens em paralelo
- **20.000 buffer** - Buffer de mensagens para evitar bloqueios
- **Batch commits** - Commits em lote (100 msgs ou 5s)
- **Worker pool** - Pool de workers com channels para distribuição

## 🚀 Como testar

### 1. Subir a infraestrutura

```bash
cd infra
docker-compose up -d
```

Isso sobe:
- **Zookeeper** (porta 2181)
- **Kafka** (porta 9092)
- **Kafka UI** (porta 8080) - Interface web para monitorar

### 2. Rodar o worker

```bash
go run ./cmd/worker
```

Você verá:
```
worker up | topic=events group=worker-1m workers=300
```

### 3. Enviar mensagens de teste

Em outro terminal:

```bash
# Enviar 1 milhão de mensagens
go run ./cmd/producer -messages=1000000

# Ou com parâmetros customizados
go run ./cmd/producer \
  -messages=1000000
```

### 4. Verificar resultados

Ao pressionar **Ctrl+C** no worker, você verá as estatísticas finais:

```
═══════════════════════════════════════════════════════
📊 FINAL STATISTICS
═══════════════════════════════════════════════════════
✅ Messages processed: 1000000
❌ Errors: 0
⏱️  Total time: 45s
🚀 Throughput: 22,222.22 msg/s
🎯 Target: 16,667 msg/s (1M/min)
✅ SUCCESS: Target achieved!
═══════════════════════════════════════════════════════
```

### 5. Monitorar no Kafka UI

Acesse http://localhost:8080 para:
- Ver tópicos e mensagens
- Monitorar consumer groups
- Verificar lag e throughput

## 📊 Estrutura do Worker

O worker utiliza:

1. **Fetcher goroutine** - Busca mensagens do Kafka continuamente
2. **Worker pool** - 300 goroutines processando mensagens em paralelo
3. **Committer goroutine** - Faz batch commits de mensagens processadas
4. **Channels** - Comunicação entre componentes (jobs, commits)

## 🔧 Configuração Avançada

Edite `internal/config/config.go` para ajustar:

- `Workers` - Número de workers paralelos
- `Buffer` - Tamanho do buffer de mensagens
- `ProcessTimeout` - Timeout para processamento
- `MinBytes/MaxBytes` - Configuração do Kafka reader

## 📝 Notas

- O worker processa mensagens de forma assíncrona e não bloqueante
- Commits são feitos em batch para melhor performance
- Shutdown gracioso: aguarda processamento de mensagens pendentes
- Métricas finais mostram throughput e comparação com o target
