import json
import logging
import os
import uuid
from pathlib import Path

import pandas as pd
import streamlit as st
from confluent_kafka import Consumer
from dotenv import load_dotenv


ROOT = Path(__file__).resolve().parents[1]
load_dotenv(ROOT / ".env")

st.set_page_config(
    page_title="Clima em tempo real",
    page_icon="🌦️",
    layout="wide",
)

TOPIC_NAME = "clima-eventos"
LIMITE_EVENTOS = 5000
CA_FILE = ROOT / "certs" / "ca.pem"


def obter_configuracao_kafka() -> dict:
    try:
        secrets = st.secrets["kafka"]
    except Exception:
        secrets = {}

    def valor(secret_key: str, env_key: str, padrao: str = "") -> str:
        return str(secrets.get(secret_key) or os.getenv(env_key) or padrao)

    ca_location = valor("ca_location", "KAFKA_CA_LOCATION")
    if not ca_location:
        ca_location = str(CA_FILE)
    elif not Path(ca_location).is_absolute():
        ca_location = str(ROOT / ca_location)

    config = {
        "bootstrap.servers": valor(
            "bootstrap_servers", "KAFKA_BOOTSTRAP_SERVERS"
        ),
        "security.protocol": "SASL_SSL",
        "sasl.mechanism": valor(
            "mechanism", "KAFKA_SASL_MECHANISM", "SCRAM-SHA-256"
        ),
        "sasl.username": valor("username", "KAFKA_SASL_USERNAME"),
        "sasl.password": valor("password", "KAFKA_SASL_PASSWORD"),
        "ssl.ca.location": ca_location,
    }

    faltando = [
        nome
        for nome, conteudo in config.items()
        if nome != "security.protocol" and not conteudo
    ]
    if faltando:
        raise RuntimeError(
            "Faltam configurações Kafka: " + ", ".join(faltando)
        )

    if not Path(ca_location).is_file():
        raise RuntimeError(f"Certificado CA não encontrado: {ca_location}")

    return config


def obter_consumer() -> Consumer:
    if "kafka_consumer" not in st.session_state:
        config = obter_configuracao_kafka()
        config.update(
            {
                # Cada sessão do dashboard recebe suas próprias mensagens.
                "group.id": f"streamlit-clima-{uuid.uuid4().hex}",
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
            }
        )

        consumer = Consumer(config)
        consumer.subscribe([TOPIC_NAME])
        st.session_state["kafka_consumer"] = consumer
        st.session_state["eventos"] = []

    return st.session_state["kafka_consumer"]


def ler_novas_mensagens(consumer: Consumer) -> None:
    eventos = st.session_state["eventos"]

    for _ in range(30):
        mensagem = consumer.poll(timeout=0.05)

        if mensagem is None:
            break

        if mensagem.error():
            st.warning(f"Erro ao ler mensagem Kafka: {mensagem.error()}")
            continue

        try:
            evento = json.loads(mensagem.value().decode("utf-8"))
            eventos.append(evento)
        except (UnicodeDecodeError, json.JSONDecodeError):
            st.warning("Uma mensagem inválida foi ignorada.")

    st.session_state["eventos"] = eventos[-LIMITE_EVENTOS:]


st.title("🌦️ Clima em tempo real")
st.caption("Leituras recebidas diretamente do tópico Apache Kafka no Aiven.")


@st.fragment(run_every="15s")
def exibir_painel() -> None:
    try:
        consumer = obter_consumer()
        ler_novas_mensagens(consumer)
    except Exception as erro:
        st.error(f"Não foi possível conectar ao Kafka: {type(erro).__name__}")
        logging.getLogger(__name__).exception("Falha ao conectar ao Kafka")
        st.caption("Verifique a configuração do Kafka e os logs do servidor.")
        return

    eventos = st.session_state["eventos"]
    if not eventos:
        st.info(
            "Aguardando mensagens. Confirme que o producer está rodando "
            "e publicando no tópico clima-eventos."
        )
        return

    dados = pd.DataFrame(eventos)

    colunas_necessarias = {
        "cidade",
        "temperatura",
        "umidade",
        "descricao",
        "timestamp",
    }
    if not colunas_necessarias.issubset(dados.columns):
        st.error("As mensagens recebidas não têm o formato esperado.")
        st.json(eventos[-1])
        return

    dados["temperatura"] = pd.to_numeric(
        dados["temperatura"], errors="coerce"
    )
    dados["umidade"] = pd.to_numeric(dados["umidade"], errors="coerce")
    dados["horario"] = (
        pd.to_datetime(dados["timestamp"], unit="s", utc=True, errors="coerce")
        .dt.tz_convert("America/Sao_Paulo")
    )
    dados = dados.dropna(
        subset=["cidade", "temperatura", "umidade", "horario"]
    ).sort_values("horario", ascending=False)

    cidades = sorted(dados["cidade"].dropna().unique().tolist())
    selecionadas = st.multiselect(
        "Cidades",
        options=cidades,
        default=cidades,
        key="filtro_cidades",
    )
    filtrados = dados[dados["cidade"].isin(selecionadas)].copy()

    if filtrados.empty:
        st.info("Selecione uma cidade para visualizar os dados.")
        return

    atuais = filtrados.drop_duplicates(subset="cidade", keep="first")
    st.subheader("Última leitura por cidade")
    colunas = st.columns(min(len(atuais), 3))

    for indice, (_, leitura) in enumerate(atuais.iterrows()):
        with colunas[indice % len(colunas)]:
            st.metric(
                label=str(leitura["cidade"]),
                value=f'{leitura["temperatura"]:.1f} °C',
                delta=f'{leitura["umidade"]:.0f}% de umidade',
                help=(
                    f'{leitura["descricao"]} · '
                    f'{leitura["horario"].strftime("%d/%m/%Y %H:%M:%S")}'
                ),
            )

    st.subheader("Histórico de temperatura")
    temperatura = filtrados.pivot_table(
        index="horario",
        columns="cidade",
        values="temperatura",
        aggfunc="mean",
    ).sort_index()
    st.line_chart(temperatura, y_label="Temperatura (°C)")

    st.subheader("Histórico de umidade")
    umidade = filtrados.pivot_table(
        index="horario",
        columns="cidade",
        values="umidade",
        aggfunc="mean",
    ).sort_index()
    st.line_chart(umidade, y_label="Umidade (%)")

    st.subheader("Eventos recebidos")
    tabela = filtrados.rename(
        columns={
            "horario": "Horário (São Paulo)",
            "cidade": "Cidade",
            "temperatura": "Temperatura (°C)",
            "umidade": "Umidade (%)",
            "descricao": "Condição",
        }
    )
    st.dataframe(
        tabela[
            [
                "Horário (São Paulo)",
                "Cidade",
                "Temperatura (°C)",
                "Umidade (%)",
                "Condição",
            ]
        ],
        use_container_width=True,
        hide_index=True,
    )

    st.caption(
        f"Até {LIMITE_EVENTOS:,} mensagens mantidas nesta sessão. "
        "Atualização a cada 15 segundos."
    )


exibir_painel()