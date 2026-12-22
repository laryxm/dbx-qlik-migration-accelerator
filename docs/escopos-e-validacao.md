# O que migrar, de onde vêm os dados e validação da entrada

## O app Qlik e o que cada parte vira

Um app Qlik (.qvf) reúne cinco coisas: o load script, o modelo de dados em memória, os itens mestres (medidas e dimensões), o Section Access e as pastas (sheets) com os objetos visuais. Os QVDs ficam fora do app e são gravados por outros scripts, de extração e de transformação.

| No Qlik | No Databricks | Passo |
|---|---|---|
| Scripts de extração | Lakeflow Connect ou, na POC, os QVDs de extração carregados como Bronze | 02, 05 |
| Scripts de transformação | Pipeline declarativo (Silver e Gold) | 05, 06 |
| Modelo do app | Tabelas Gold | 06, ou 02 no "só dashboards" |
| Itens mestres | Metric views | 07 |
| Section Access | Row filter no Unity Catalog | 07 |
| Pastas | Dashboard AI/BI, uma página por pasta | 09 |

Na linhagem, o dashboard vem depois do app: origem → QVD de extração → QVD de transformação → app → dashboard.

## Escopos

Escolha em **Entrada de dados → 2. O que migrar**:

| Escopo | Passos | Para quê |
|---|---|---|
| Fluxo de dados | 01 a 08 | Substituir a cadeia de QVDs: tabelas, regras dos scripts, metric views e paridade. |
| Fluxo de dados e dashboards | 01 a 09 | Tudo acima e as pastas dos apps como dashboards AI/BI. |
| Só dashboards | 01, 04, 07, 08 e 09 | O modelo já existe (ou vem dos QVDs do app). Gera metric views, paridade das medidas e dashboards. |

O passo 02 entra na demonstração (dados fictícios) e no desenvolvimento quando os dados vêm dos QVDs. O app e o job recusam passos fora do escopo.

## De onde vêm os dados

| Opção | Escopos | O que acontece |
|---|---|---|
| Planejar a ingestão | dados, completo | Sem dados no Databricks. Roda 01, 03, 04 e 05 (especificação de ingestão). Nada é publicado. |
| Tabelas já no Databricks | dados, completo | As origens já foram ingeridas (por exemplo, pelo Lakeflow Connect). Informe catálogo e schema. |
| O modelo já está no Databricks | só dashboards | Fatos e dimensões publicados antes. Informe catálogo e schema; o acelerador só lê esse schema e cria as metric views no Gold dele. |
| Carregar os QVDs como tabelas (POC) | todos | Os QVDs enviados completos viram tabelas nos schemas do acelerador. No fluxo de dados, os QVDs de extração viram o Bronze; no "só dashboards", os QVDs que o app lê viram o modelo. |

### POC com QVDs

Serve para começar antes da ingestão real. Como o Bronze recebe exatamente as linhas que o Qlik leu, a transformação gerada é comparada com os QVDs finais sem diferença de data de corte.

- Só os QVDs de extração gravados a partir do banco viram Bronze. Os de transformação continuam sendo gerados pelo pipeline.
- A tabela recebe o mesmo nome que o passo 04 usa (`bronze_erp_<tabela de origem>`), com colunas normalizadas (`VL_LIBERADO` → `vl_liberado`).
- Nada é escrito fora dos schemas do acelerador. Uma tabela que já existe como materialized view ou streaming table (de um pipeline) é reaproveitada, não sobrescrita.
- Trocar de "só dashboards" para "fluxo de dados" no mesmo destino: as tabelas do modelo carregadas dos QVDs ocupam os nomes que o pipeline usaria. O passo 06 para e lista essas tabelas, sem apagar nem adotar nada. Use outro catálogo de resultados ou remova-as conscientemente.
- A POC não substitui a ingestão: para produção, configure o Lakeflow Connect e troque para **Tabelas já no Databricks**. A paridade com a mesma data de corte mostra se a ingestão reproduz o Qlik.

## Validação rígida

Em **5. Leitura, validação e linhagem**, o app lê os scripts, o início de cada QVD (só o cabeçalho, sem baixar as linhas) e os JSONs. Ele mostra:

- **O que bloqueia**, com a ação, por exemplo: "Para migrar também os dashboards de APP_X, envie APP_X_pastas.json".
- **Avisos**: dá para executar, mas algo fica de fora (por exemplo, a paridade N1 a N3 sem QVD completo).
- **O que foi entendido**: apps, papel de cada script, QVDs gravados e lidos, se cada QVD é completo ou só cabeçalho, e em que tabela ele vai virar.
- **A linhagem prevista**, já com os dashboards planejados, antes de qualquer execução.

A confirmação só aparece sem bloqueios, e o servidor faz a mesma validação ao executar.

| Regra | Fluxo de dados | + dashboards | Só dashboards |
|---|---|---|---|
| Scripts .qvs legíveis | bloqueia | bloqueia | bloqueia |
| Inventário de QVDs (.csv) | bloqueia | bloqueia | – |
| Script que grava cada QVD lido | bloqueia | bloqueia | – |
| Script do app | – | bloqueia | bloqueia |
| `_medidas.json` e `_pastas.json` de cada app | aviso (medidas) | bloqueia | bloqueia |
| Medida citada nas pastas existe nas medidas mestras | – | bloqueia | bloqueia |
| QVDs completos na POC (extração ou do app) | bloqueia | bloqueia | bloqueia |
| Tabelas e campos no modelo informado | – | – | bloqueia |
| Cabeçalho ausente, QVD final incompleto, hypercube ausente | aviso | aviso | aviso |

## Lakeflow Connect

O passo 05 gera a especificação de ingestão (tabela de origem, chave, cursor incremental, modo inicial) a partir dos scripts de extração. O acelerador não cria nem executa conectores. Para medir a fidelidade, a sugestão é testar com um banco de origem real (por exemplo, um Azure SQL de teste): ingerir pelo Lakeflow Connect, rodar com **Tabelas já no Databricks** e usar a paridade, com a mesma data de corte dos QVDs, como critério.
