# Dashboard de Clima em Tempo Real

Pipeline de streaming de dados climáticos com Kafka (Aiven). O producer coleta dados da API OpenWeather e publica eventos no tópico `clima-eventos`; o consumer lê o tópico, e o dashboard Streamlit consome os eventos diretamente do Kafka.

## Arquitetura

```
OpenWeather API → Producer → Kafka (Aiven) → Consumer
                                          → Dashboard Streamlit
```

## Status

- Kafka no Aiven, tópico `clima-eventos`, autenticação SASL_SSL com certificado CA
- Producer: coleta dados de clima por cidade, com retry e backoff para falhas transitórias
- Consumer: lê os eventos, ignora mensagens inválidas e confirma os offsets manualmente
- Dashboard: exibe temperatura, umidade, descrição e horário dos eventos

## Segurança

- Segredos fora do Git: `.env` e `.streamlit/secrets.toml` ignorados; apenas `.env.example` é versionado
- O producer não imprime exceções de rede, porque elas podem conter a chave da API na URL
- Teste automatizado garante que a chave não aparece em logs nem em erros
- CI com permissões mínimas (`contents: read`)

## Configuração

1. Crie o serviço Kafka no Aiven e baixe o certificado CA.
2. Copie `.env.example` para `.env` e preencha `OPENWEATHER_API_KEY` e as variáveis `KAFKA_*`.
3. Salve o certificado em `certs/ca.pem` (pasta ignorada pelo Git).
4. No app Streamlit, salve os mesmos dados nos **Secrets**:

```toml
[kafka]
bootstrap_servers = "host:porta"
mechanism = "SCRAM-SHA-256"
username = "seu_usuario"
password = "sua_senha"
ca_location = "certs/ca.pem"
```

Nunca envie `.env`, senhas ou chaves ao GitHub.

## Como rodar localmente

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python producer/producer.py
python consumer/consumer.py
streamlit run dashboard/app.py
```

Producer, consumer e dashboard rodam em terminais separados.

## Limites do dashboard

O dashboard mantém no máximo 5.000 eventos por sessão.

Limitação conhecida: cada sessão do dashboard cria um consumer Kafka com grupo próprio, que não é fechado explicitamente. Em um app público, isso pode acumular grupos de consumidores no Aiven.

## Stack

Apache Kafka · Python · OpenWeather API · Streamlit