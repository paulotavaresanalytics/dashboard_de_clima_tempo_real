# Política de segurança

## Como reportar uma vulnerabilidade

Não abra uma issue pública para falhas de segurança.

Use o relato privado do GitHub: aba **Security** > **Report a vulnerability**
(https://github.com/paulotavaresanalytics/dashboard_de_clima_tempo_real/security/advisories/new).

Inclua, se possível:
- descrição do problema e do impacto;
- passos para reproduzir;
- versão ou commit afetado.

## O que esperar

- Confirmação de recebimento em até 7 dias.
- Avaliação e plano de correção em até 30 dias, conforme a gravidade.
- Divulgação coordenada: peço que não divulgue publicamente antes da correção estar disponível. O crédito pela descoberta será dado, se desejado.

## Escopo

Este é um projeto de portfólio sem versões de produção. Valem para o escopo:
- vazamento de segredos (chaves de API, credenciais do Kafka, certificados);
- exposição de detalhes de conexão em logs ou na interface;
- dependências com vulnerabilidades conhecidas.

## Boas práticas do projeto

- Segredos ficam fora do Git (`.env`, `.streamlit/secrets.toml` e `certs/` são ignorados).
- A CI audita as dependências com `pip-audit` e o Dependabot abre PRs semanais de atualização.
