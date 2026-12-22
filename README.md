# dbx-qlik-migration-accelerator

Acelerador para planejar e executar migrações do Qlik para o Databricks. Classifica o inventário, analisa os load scripts, gera SQL com IA, aplica validações e revisão humana, compara os resultados com o Qlik e recria as pastas dos apps como dashboards AI/BI. A operação é acompanhada por um app no Databricks Apps.

**Upload de arquivos não é ingestão de tabelas.** Scripts, cabeçalhos e exports ficam em um volume gerenciado. Para reprocessar dados, as origens precisam estar ingeridas e mapeadas no Bronze. Sem essas tabelas, **Planejar a ingestão** gera a especificação sem publicar, e **Carregar os QVDs como tabelas (POC)** usa os QVDs de extração enviados completos como Bronze, na área do acelerador.

O suporte a scripts QDF e à conversão sem cabeçalhos recebeu a contribuição de **[Leticia Santos](https://github.com/leticiansantos)**, na [PR #2](https://github.com/laryxm/dbx-qlik-migration-accelerator/pull/2).

![Como o acelerador funciona](docs/diagrama.svg)

## Sumário

1. [O que ele faz](#1-o-que-ele-faz)
2. [Requisitos](#2-requisitos)
3. [Instalar](#3-instalar)
4. [Migrar o seu ambiente Qlik](#4-migrar-o-seu-ambiente-qlik)
5. [Onde ficam os dados](#5-onde-ficam-os-dados)
6. [Segurança e governança](#6-segurança-e-governança)
7. [Configuração](#7-configuração)
8. [Problemas comuns](#8-problemas-comuns)
9. [Limitações conhecidas](#9-limitações-conhecidas)
10. [Desinstalar](#10-desinstalar)
11. [Estrutura do repositório](#11-estrutura-do-repositório)
12. [Contribuidores](#12-contribuidores)

## 1. O que ele faz

São 9 passos, executados por um job serverless e acompanhados pelo app:

| Passo | O que faz |
|---|---|
| 1 · Preparar | Cria schemas, volume e tabelas de controle, e dá ao app as permissões que ele precisa |
| 2 · Simular Qlik ou carregar QVDs | Na demonstração, gera um ERP e QVDs fictícios. No desenvolvimento, só roda para carregar os QVDs enviados como tabelas (POC) |
| 3 · Triagem | Consolida famílias de QVDs e sugere migrar, eleger oficial, revisar, arquivar ou descartar |
| 4 · Linhagem | Relaciona fontes, QVDs, scripts e medidas; identifica produtores ausentes, versões e ambiguidades |
| 5 · Conversão | No planejamento, gera a especificação de ingestão. Com origens disponíveis, gera SQL com IA e valida no sandbox; sem cabeçalho de referência, exige revisão humana |
| 6 · Publicar | Cria o pipeline com o que foi aprovado e um bundle para dev, hml e prd |
| 7 · Métricas e segurança | Medidas mestras viram metric views; Section Access vira row filter |
| 8 · Paridade | Compara com o Qlik: contagem, somas, linha a linha e métricas dos apps |
| 9 · Dashboards | Recria as pastas de cada app como páginas de um dashboard AI/BI sobre as metric views, em rascunho |

**Escolha o que migrar:** só o fluxo de dados (01 a 08), o fluxo e os dashboards (01 a 09) ou só os dashboards (01, 04, 07, 08 e 09). Antes de executar, a Entrada lê os arquivos, desenha a linhagem prevista e diz o que falta para o escopo escolhido. Sem dados no Databricks, dá para começar uma POC carregando os próprios QVDs como tabelas. Detalhes em [O que migrar e validação da entrada](docs/escopos-e-validacao.md).

O passo 9 não usa IA: cada objeto do Qlik (KPI, gráfico, tabela, pivô, mapa, filter pane) vira um widget com as medidas mestras já convertidas e testadas no passo 7. Mapa vira symbol-map (latitude/longitude) ou choropleth (UF ou país). O que não tem equivalente, como gauges e extensões, fica marcado na página. Detalhes em [Pastas do Qlik para dashboards AI/BI](docs/dashboards-aibi.md). Para aproximar cores, fontes e formatos do painel original, há um [prompt de identidade visual](docs/prompt-identidade-visual-qlik.md) com verificador que bloqueia mudanças fora da apresentação. Para slides de antes e depois, `tools/simular_painel_qlik.py` desenha as pastas no estilo do Qlik a partir dos QVDs.

A nota de confiança é **calculada pelo acelerador**, não pela IA. O mínimo padrão para aprovação automática é 85. Para objetos associados a QVDs sem cabeçalho, a nota tem teto 84 e a revisão humana é obrigatória mesmo se o mínimo for alterado. A aprovação fica vinculada ao hash do SQL.

O modelo recebe textos dos scripts e metadados, não as linhas dos QVDs ou tabelas. Revise scripts com `INLINE`, literais ou informações sensíveis antes do envio. Código rejeitado volta para o modelo com a orientação de quem revisou.

### Interface atual

Capturas do app em execução local, com SDK e resultados **sintéticos** para documentação. Não contêm dados de cliente e não são evidência de homologação de uma migração. Clique nas imagens para ampliar.

<table>
<tr>
<td width="50%"><a href="docs/img/entrada-v3.png"><img src="docs/img/entrada-v3.png" alt="Entrada atual com escolha entre arquivos no Workspace e upload, e destino gerenciado"></a><br><sub>Entrada: modo primeiro e catálogo, schema e volume explícitos.</sub></td>
<td width="50%"><a href="docs/img/upload-insumos.png"><img src="docs/img/upload-insumos.png" alt="Upload de insumos e conferência dos arquivos recebidos"></a><br><sub>Upload: envio e organização dos arquivos antes da conferência final.</sub></td>
</tr>
<tr>
<td><a href="docs/img/planejamento-ingestao.png"><img src="docs/img/planejamento-ingestao.png" alt="Execução de planejamento com publicação e paridade desabilitadas"></a><br><sub>Planejamento: passos 01, 03, 04 e 05, sem executar a ingestão.</sub></td>
<td><a href="docs/img/revisao-qdf.png"><img src="docs/img/revisao-qdf.png" alt="Revisão de script QDF e SQL com nota determinística e aprovação humana"></a><br><sub>Revisão: script QDF, SQL, nota e decisão humana.</sub></td>
</tr>
<tr>
<td><a href="docs/img/mapa-atual.png"><img src="docs/img/mapa-atual.png" alt="Mapa das camadas de entrada, Bronze, Silver, Gold e métricas"></a><br><sub>Mapa: arquivos separados das tabelas, com links por camada.</sub></td>
<td><a href="docs/img/paridade-atual.png"><img src="docs/img/paridade-atual.png" alt="Exemplo sintético de paridade com divergências em N2, N3 e N4"></a><br><sub>Paridade: exemplo ilustrativo com divergências, sem ocultar resultados.</sub></td>
</tr>
</table>

## 2. Requisitos

- Um workspace Databricks com Unity Catalog, Databricks Apps e compute serverless habilitados.
- Um catálogo onde você possa criar schemas. Se você não for o dono do catálogo, o passo 1 mostra os comandos de permissão para o dono rodar.
- Um SQL warehouse (o menor tamanho basta).
- Um endpoint de modelo de IA em Serving, por exemplo `databricks-claude-sonnet-5-5`.
- Acesso ao PyPI a partir do serverless: os passos 2 e 8 instalam a biblioteca `pyqvd`.

## 3. Instalar

Há três formas de instalar. Todas criam um app e um job chamado `<app_nome>-fluxo`. Nos instaladores guiados, o nome sugerido do app é `qlik-acelerador`; no bundle, o padrão inclui o nome de usuário. É possível ter mais de uma instalação no mesmo workspace, com nomes e destinos próprios.

### O que você define na instalação

| Escolha | Para que serve e qual é o padrão | Pode mudar pelo app? |
|---|---|---|
| **Workspace e login** | O notebook usa a sessão do workspace. Pelo terminal ou bundle, o perfil da CLI identifica o workspace e o login usados para instalar. | **Não.** Outro workspace exige uma instalação nele. |
| **Catálogo da instalação** (`catalogo`) | Obrigatório, sem padrão nos instaladores. Deve existir e permitir criar schemas. Guarda o controle administrativo e a configuração do acelerador. | **Não para o controle administrativo.** Os catálogos de entrada e saída dos dados são escolhidos depois no app e podem ser diferentes deste. |
| **Prefixo dos schemas** (`prefixo_schema`) | Padrão `qlik_acel`. Define o controle administrativo (`qlik_acel_ctrl`) e a base dos schemas de dados de cada modo (`qlik_acel_demo_*` e `qlik_acel_dev_*`). | **Não.** Não há campo para trocar o prefixo da instalação. |
| **SQL warehouse** (`warehouse_id`) | Obrigatório. Selecione um warehouse existente; o instalador não cria um. O app o usa para consultar resultados e registrar ações. | **Não.** A troca é feita no recurso do app, fora da interface do acelerador. |
| **Modelo de IA** (`modelo`) | Endpoint de Serving existente. Padrão `databricks-claude-sonnet-5-5`; no notebook, se ele não estiver na lista, outro endpoint disponível é sugerido. Configura tanto o job quanto o recurso de modelo do app. | **Não apenas pelo app.** Veja a observação sobre o modelo abaixo. |
| **Nome do app** (`app_nome`) | Padrão `qlik-acelerador` nos caminhos A e B; `qlik-${workspace.current_user.domain_friendly_name}` no C. O job recebe o nome `<app_nome>-fluxo`. | **Não.** Escolha outro nome ao instalar outra instância. |

**Catálogo da instalação e catálogos dos dados são escolhas diferentes.** Por exemplo, o controle administrativo pode ficar em `ferramentas.qlik_acel_ctrl`, a demonstração em `laboratorio` e os dados de desenvolvimento em outros catálogos autorizados. Alterar os destinos no app não move o controle administrativo nem os dados existentes.

**Modelo de IA na versão atual:** o campo `ia.endpoint` aparece em **Ajustes avançados → Inteligência artificial**, mas o parâmetro `modelo` do job tem prioridade na execução. Salvar apenas esse campo no app não troca o modelo efetivamente usado. Para trocar, atualize o parâmetro do job e o endpoint associado ao recurso `serving-endpoint` do app, com as permissões necessárias, ou reaplique a instalação com o novo `modelo`.

### Caminho A · Pelo workspace

1. Em **Workspace → Create → Git folder**, cole a URL deste repositório.
2. Abra o notebook `instalar/Instalar_pelo_workspace`, conecte em Serverless e clique em **Run all**.
3. Na primeira execução, os campos aparecem no topo da página e o notebook para, sem erro, avisando o que falta. Preencha ou confira os cinco campos: **catálogo**, **SQL warehouse**, **modelo de IA**, **prefixo dos schemas** e **nome do app**. Warehouse e modelo aparecem em listas para escolher.
4. Clique em **Run all** de novo. Em 5 a 10 minutos aparece o link do app.

### Caminho B · Pelo terminal, com instalação guiada

Precisa da [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html) e de `python3`.

```bash
git clone https://github.com/laryxm/dbx-qlik-migration-accelerator.git
cd dbx-qlik-migration-accelerator
./instalar/instalar.sh
```

O script pede o **perfil da CLI**, o **catálogo**, o **prefixo dos schemas**, o **SQL warehouse**, o **modelo** e o **nome do app**. Mostra as opções disponíveis e um resumo para confirmar antes de instalar. Ao terminar, devolve o link do app.

### Caminho C · Com Declarative Automation Bundles (DABs)

Informe o perfil, o catálogo e o warehouse nos três comandos:

```bash
databricks bundle deploy -p <perfil> --var="catalogo=<catalogo>" --var="warehouse_id=<id>"
databricks bundle run acelerador -p <perfil> --var="catalogo=<catalogo>" --var="warehouse_id=<id>"
databricks bundle run acelerador_fluxo --only 01_preparar_ambiente --params modo=cliente,apenas_preparar=true -p <perfil> --var="catalogo=<catalogo>" --var="warehouse_id=<id>"
```

O primeiro comando cria ou atualiza os recursos, o segundo publica o app e o terceiro prepara a estrutura e as permissões. Só executar `bundle deploy` não conclui a instalação.

Variáveis opcionais: `prefixo_schema`, `modelo` e `app_nome`, com os padrões da tabela acima. Para mudar alguma delas, acrescente `--var="nome=valor"` **aos três comandos**, mantendo os mesmos valores. Para atualizar uma instalação chamada `qlik-acelerador`, informe explicitamente `--var="app_nome=qlik-acelerador"`, pois esse não é o padrão do bundle.

### O que fica pronto ao instalar

- **App e job serverless:** o app acompanha e dispara as nove etapas do job; há no máximo uma execução do job por vez.
- **Recursos vinculados ao app:** warehouse com `CAN_USE`, job com `CAN_MANAGE_RUN` e endpoint de modelo com `CAN_QUERY`. O Databricks Apps fornece o service principal do app; não é preciso cadastrar um token no acelerador.
- **Estrutura inicial:** schemas de controle, Bronze, Silver, Gold e sandbox, volume de arquivos, subpastas, tabelas de controle e configuração efetiva. O passo 01 tenta conceder ao app os acessos necessários; se não puder, lista os comandos para o dono do catálogo executar.
- **Padrões de funcionamento:** são carregados de [`src/config/acelerador.yml`](src/config/acelerador.yml), incluindo triagem, conversão, revisão, paridade, segurança e publicação. Não é preciso preenchê-los no instalador; os ajustes disponíveis na interface estão na tabela abaixo.

A instalação executa somente a preparação (`modo=cliente`, `apenas_preparar=true`), sem copiar amostra, ingerir origens nem gerar dados. O pipeline de transformação e o bundle de saída são gerados mais adiante, no passo 06; não são recursos já publicados pela instalação.

### O que você pode alterar depois, no app

| Onde | O que pode mudar |
|---|---|
| **Entrada de dados · Arquivos de entrada** | Demonstração ou Ambiente de desenvolvimento; arquivos já no Workspace ou upload. No desenvolvimento, seleciona os catálogos da área de entrada e dos resultados. O app cria schemas/volumes próprios, não catálogos. |
| **Entrada de dados · Dados a reprocessar** | Planejar a ingestão ou informar o catálogo e schema de tabelas já ingeridas. Esse catálogo é independente do catálogo dos arquivos. |
| **Entrada de dados · Onda e responsável** | Identificação do lote e responsável técnico, sem alterar os arquivos ou definir automaticamente o escopo por dependências. |
| **Ajustes avançados · Inteligência artificial** | Limite de tokens, pensamento, tentativas de correção, uso de cache e experimento MLflow. A troca do endpoint depende também do job e do recurso do app, como explicado acima. |
| **Ajustes avançados · Triagem do inventário** | Limites de dias para ativo, recente e parado; espaços a descartar; termo de teste; prefixos que sugerem Bronze ou Gold. |
| **Ajustes avançados · Conversão** | Prefixos dos QVDs Gold e das tabelas Bronze, prefixos a remover dos nomes de origem, candidatos a chave primária e colunas de cursor incremental. |
| **Ajustes avançados · Revisão humana** | Nota mínima para aprovação automática, cujo padrão é `85`. |
| **Ajustes avançados · Paridade** | Tolerâncias relativa e absoluta, colunas de período, dimensões do N2 e prefixos das colunas numéricas. |
| **Ajustes avançados · Segurança** | Grupo administrador, prefixo dos grupos do IdP, tabela que recebe o row filter, coluna de filtro e coluna usada no teste por perfil. Isso não altera as permissões do service principal do app no workspace ou no Unity Catalog. |
| **Ajustes avançados · Publicação** | Nome do bundle/pipeline gerado, agendamento Quartz, fuso e destinos Bronze/Silver/Gold para dev, hml e prd no bundle de saída. Não renomeia o app nem o job do acelerador. |
| **Ajustes avançados · Dashboards AI/BI** | Publicar ou só rascunho, pasta do workspace, moeda, escala da grade, marcação de pendências e prefixo do nome. |
| **Ajustes avançados · Nomes das pastas de entrada** | Nomes das subpastas de inventário, scripts, apps e QVDs. Não move arquivos que já estejam nas pastas anteriores. |
| **Ajustes avançados · Tags extras** | Tags adicionais aplicadas aos recursos nas próximas execuções. |

Abra **Entrada de dados**, escolha primeiro o modo e confira o resumo dos recursos antes de clicar em **Continuar**. Se a área ainda não existir, o app solicita apenas sua criação e aguarda a conclusão antes de liberar o upload ou a cópia. Cada modo recebe schemas próprios (`<prefixo>_demo_*` e `<prefixo>_dev_*`), sem misturar arquivos ou resultados mesmo quando o catálogo selecionado é o mesmo.

Os ajustes são salvos em `/Volumes/<catalogo_instalacao>/<prefixo>_ctrl/arquivos/config/acelerador.json` e registrados no Diário. Não é permitido salvá-los enquanto houver uma execução ativa. Depois de salvar, refaça a conferência da entrada e execute os passos afetados. A mudança não refaz etapas anteriores, não move nem apaga dados e não altera recursos já publicados sem nova execução/publicação.

**Fora da interface do acelerador:** workspace, catálogo administrativo, prefixo-base, nome do app/job, warehouse vinculado, recursos/permissões do app e definição das tasks do job. Ajuste esses itens pelo instalador, bundle ou administração do Databricks. Alterar o catálogo administrativo ou o prefixo muda onde a instalação procura a configuração; isso exige planejar a mudança e preservar o controle anterior, não apenas selecionar outro destino de dados no app.

## 4. Migrar o seu ambiente Qlik

### O que exportar do Qlik

Não é preciso exportar todos os QVDs:

| Arquivo | De quais | Para quê |
|---|---|---|
| `inventario*.csv` (colunas `nome, espaco, linhas, tamanho_bytes, atualizado_em`) | todos os QVDs, só a lista | triagem |
| `NomeDoApp.qvs` (clássico ou no padrão QDF) | os scripts da onda | linhagem e conversão |
| `*.qvd`, só o cabeçalho | os QVDs que esses scripts gravam e leem | colunas, contagem e linhagem |
| `*.qvd` completo | só os QVDs que os apps da onda leem | paridade linha a linha |
| `NomeDoApp_medidas.json` | os apps da onda | metric views e paridade das métricas |
| `hypercube*.csv` (separador `;`, decimal `,`) | uma tabela por visão importante do app | paridade das métricas |
| `NomeDoApp_pastas.json` (opcional) | os apps da onda | dashboards AI/BI (passo 9) |

Para analisar a linhagem, os QVDs de extração não precisam vir completos. Para reprocessar dados, configure uma ingestão aprovada, por exemplo pelo Lakeflow Connect, e informe as tabelas no Bronze. **O acelerador não configura nem executa essa ingestão automaticamente.** Uma conexão nomeada por `LIB CONNECT TO` no Qlik não comprova JDBC nem fornece a configuração da conexão no Databricks. Os formatos dos arquivos de medidas e de pastas estão em [`src/qlik_amostra/apps/`](src/qlik_amostra/apps/); o de pastas é explicado em [docs/dashboards-aibi.md](docs/dashboards-aibi.md).

Pacote mínimo para um painel:

- **Análise da linhagem:** QVS do app e scripts de extração/transformação que gravam cada QVD usado pelo painel, incluindo as dependências até as origens. Cabeçalhos originais completos ajudam a confirmar campos e contagens.
- **Conversão sem cabeçalhos:** pode usar os campos declarados nos scripts como referência, sem simular um contrato completo. Objetos de QVD sem essa comprovação exigem revisão humana antes da publicação.
- **Execução das transformações:** os mesmos scripts e as tabelas de origem ingeridas e mapeadas no Bronze. Enviar QVDs ao volume não carrega o Bronze.
- **Paridade:** QVDs completos dos resultados para N1–N3 e exports/hypercubes das medidas para N4, no mesmo corte de dados.

Somente scripts de consumo e QVDs finais permitem, no máximo, uma linhagem parcial do material disponível. O fluxo atual interrompe a etapa 04 sem produtores reconhecidos; não há modo separado de análise parcial e o acelerador não infere produtores, fontes, fatos ou SQL ausentes.

### O que configurar no app

Na aba **1 · Entrada de dados**:

1. **Modo:** Demonstração ou Ambiente de desenvolvimento. Cada abertura da Entrada começa sem modo escolhido. Na demo, um catálogo recebe entradas e resultados.
2. **O que migrar:** fluxo de dados (01 a 08), fluxo de dados e dashboards (01 a 09) ou só dashboards (01, 04, 07, 08 e 09). A tela mostra o que enviar para cada escolha.
3. **Arquivos de entrada:** **Já estão no Workspace** (cópia de um volume, origem só leitura) ou **Fazer upload** (arquivos soltos ou ZIP, separados nas subpastas pelo app). Escolha os catálogos da área de entrada e dos resultados; schema e volume são criados pelo acelerador. Recursos preexistentes sem procedência não são adotados.
4. **De onde vêm os dados:** **Planejar a ingestão** (até a especificação, sem publicar), **Tabelas já no Databricks** (catálogo e schema das origens) ou **Carregar os QVDs como tabelas (POC)**. No "só dashboards", as opções são o modelo já publicado ou os QVDs que o app lê.
5. **Leitura, validação e linhagem:** o app lê os arquivos, desenha a linhagem prevista e lista o que bloqueia e o que é só aviso. A confirmação aparece sem bloqueios; qualquer mudança de seleção, upload ou cópia exige ler de novo.

O campo **onda** identifica o lote; ele ainda não escolhe automaticamente os arquivos ou calcula suas dependências. Monte uma entrada por escopo e mantenha todos os scripts da cadeia necessária.

#### Upload ou envio direto ao volume

Pelo navegador, o app aceita `.qvs` (clássicos ou QDF), `.qvd`, `_medidas.json`, `_pastas.json` e `.csv`, soltos ou em ZIP. Há limite de **512 MB por upload/cópia**, também aplicado ao ZIP expandido. Arquivos TXT e XLSX não são convertidos automaticamente: scripts Qlik em TXT devem ser preparados como QVS, e planilhas auxiliares precisam de ingestão/mapeamento próprio.

Para arquivos maiores, use diretamente a área gerenciada exibida no app, respeitando as subpastas:

```text
<entrada exibida no app>/
├── inventario/  # inventario*.csv no formato esperado, não o XLSX
├── scripts/     # app e scripts geradores em .qvs
├── qvd/         # cabeçalhos ou QVDs completos, conforme a etapa
└── apps/        # *_medidas.json, *_pastas.json e exports/hypercubes .csv
```

Não deixe tudo na raiz nem coloque um ZIP no volume esperando descompactação automática. O ZIP só é expandido quando enviado pelo upload do app. Nomes duplicados entre subpastas do ZIP/origem bloqueiam a operação. O nome-base do QVS do app deve coincidir com o campo `app` do JSON de medidas, inclusive a normalização dos acentos.

Mais detalhes: [Arquivos de entrada e dados a reprocessar](docs/entrada-arquivos-e-dados.md).

#### Scripts QDF e QVDs regravados

O parser reconhece variáveis com ponto (`vL.*`, `vG.*`), labels e `STORE` entre colchetes, preceding LOAD e campos qualificados. Um QVD regravado mantém versões lógicas, mas consumidores externos e cabeçalhos são ligados à versão final. A paridade usa o nome físico do arquivo, não um nome sintético `__v2`. Produtores ambíguos e nomes dinâmicos não resolvidos exigem tratamento, sem inventar origens.

A amostra da demonstração tem os dois padrões: `EXT_ERP_Saude.qvs` e o script do app são clássicos, e `TRF_CustoAssistencial.qvs` e `TRF_Sinistralidade.qvs` seguem o QDF. Os quatro são fictícios.

Depois de atualizar uma instalação que já analisou esses scripts, reexecute **04 e 05** para reconstruir os metadados antes da publicação/paridade. Veja [Scripts QDF e conversão sem cabeçalho](docs/scripts-qdf.md).

Depois, siga as abas na ordem numerada. Cada execução disparada pelo app carrega um snapshot da configuração; alterações posteriores não mudam o catálogo de uma task que já está na fila. O nome do pipeline e os arquivos de trabalho gerados também incluem catálogo, prefixo e modo, para que uma execução cliente não altere os SQLs usados pelo pipeline da demo.

Para a paridade ser justa, a recarga do Qlik e a ingestão das origens precisam ter a mesma data de corte. Outra opção é comparar só períodos fechados.

### Instalação antiga com demo e cliente misturados

Nada é apagado ou movido automaticamente. A configuração antiga é mostrada como legado. Arquivos conhecidos da demo bloqueiam a entrada cliente; uma pasta demo já preenchida sem vínculo também é bloqueada. Schemas de dados já preenchidos sem vínculo de origem não são adotados, para não reutilizar Gold misturado.

Preserve o catálogo/volume antigo. Escolha catálogos de destino limpos e separados, prepare a estrutura e copie **somente os arquivos reais conferidos** para a nova entrada cliente. Não crie tabelas da demo para satisfazer erros de dependência. O arquivo `.qlik-ambiente.json` vincula a pasta e o destino ao modo; não deve ser editado para contornar a conferência.

Para execução direta pelo job, `modo` vazio respeita a configuração salva. Todas as tasks exigem o parâmetro `conferencia_entrada` correspondente ao manifesto mostrado, ou o comprovante da etapa 01 na mesma execução; o caminho recomendado é conferir e disparar pelo app. App e runtime usam a mesma Files API para assinar os metadados, sem comparar relógios distintos do FUSE. A execução isolada do passo 02 também verifica o vínculo da demo. `apenas_preparar=true` deve ser usado somente com o passo 01.

## 5. Onde ficam os dados

A tela Entrada apresenta os nomes efetivos antes de criar, e **Mapa dos dados** oferece os links ao Catalog Explorer. Na interface atual, o prefixo de dados é `<prefixo>_demo` ou `<prefixo>_dev`. A entrada gerenciada usa `/Volumes/<catalogo_entrada>/<prefixo_do_modo>_entrada/arquivos`; resultados e pacotes ficam no volume do controle do modo. A configuração administrativa da instalação permanece no controle original. Instalações legadas mantêm seus nomes até uma nova seleção explícita.

Equivalências por camada:

| Camada | Onde fica | No Qlik |
|---|---|---|
| Entrada | `/Volumes/<cat_arquivos>/<escopo>_entrada/arquivos` | scripts, QVDs/cabeçalhos e exports |
| Bronze | `<cat_resultados>.<escopo>_bronze`, ou o `catalogo.schema` das origens já ingeridas | fontes que alimentavam os scripts de extração |
| Silver | `<cat_resultados>.<escopo>_silver` | transformações intermediárias e referências |
| Gold | `<cat_resultados>.<escopo>_gold` | fatos e dimensões consumidos pelos apps |
| Metric views | `<cat_resultados>.<escopo>_gold` (`mv_*`) | medidas mestras |
| Dashboards AI/BI | rascunho no workspace; JSON em `saida/dashboards/` no volume do controle | pastas e objetos dos apps |
| Controle do modo | `<cat_resultados>.<escopo>_ctrl` | inventário, linhagem, conversão, paridade e auditoria |
| Sandbox | `<cat_resultados>.<escopo>_sandbox` | validação do SQL gerado |

`<escopo>` é `<prefixo>_demo` ou `<prefixo>_dev`. O controle administrativo continua em `<catalogo_instalacao>.<prefixo>_ctrl`; ele não muda quando você escolhe outros catálogos de dados.

## 6. Segurança e governança

- O repositório não guarda nenhuma credencial. O app usa o service principal que o Databricks Apps cria para ele, e a instalação usa o seu login.
- O passo 1 concede ao app só o necessário:
  - `USE CATALOG` no catálogo;
  - leitura e escrita no schema de controle e no volume;
  - leitura em bronze, silver, gold e sandbox.
- A IA roda no Model Serving do próprio workspace e recebe scripts/metadados, sem leitura das linhas dos QVDs ou tabelas. Dados sensíveis embutidos em scripts precisam ser removidos antes do envio.
- Preparar a área de arquivos não amplia privilégios sobre um Bronze externo. Acesso às origens depende das permissões aprovadas para a execução.
- Fontes existentes são preservadas. Upload/cópia não sobrescrevem arquivos; mudança de destino, configuração ou conteúdo exige nova conferência.
- Todas as ações ficam registradas no schema de controle:
  - `evento`: o que aconteceu, quando e por quem;
  - `unidade_status`: o estado de cada tabela, objeto e medida;
  - `aprovacao`: quem aprovou o quê;
  - `conv_auditoria_llm`: cada chamada à IA, com os tokens.

  As chamadas à IA também ficam no MLflow.
- Tudo o que o acelerador cria recebe as tags `onda` e `gerado_por`. Assim dá para ver o custo por onda em `system.billing.usage`.

## 7. Configuração

Os padrões ficam em [`src/config/acelerador.yml`](src/config/acelerador.yml), com um comentário em cada linha. A [seção 3 · Instalar](#3-instalar) detalha as escolhas da instalação, o que pode ser alterado pelo app e o que exige ajuste externo.

As mudanças feitas em **Entrada de dados** e **Ajustes avançados** são persistidas no volume administrativo e valem nas próximas execuções dos passos afetados. Parâmetros não vazios do job, como `modelo`, têm prioridade sobre o valor salvo no app. O catálogo administrativo e o prefixo-base continuam sendo os definidos na instalação; os catálogos de dados são resolvidos a partir da seleção em **Entrada de dados**.

## 8. Problemas comuns

| Sintoma | O que fazer |
|---|---|
| Item vermelho em Pré-requisitos | A tela mostra o comando ou a ação para resolver |
| O passo 1 não conseguiu dar as permissões | Peça ao dono do catálogo para rodar os `GRANT` listados na saída do job |
| O passo 5 falha com 403 ou "endpoint not found" | Confira o parâmetro `modelo` do job, o recurso `serving-endpoint` do app e as permissões de quem executa. Para trocar o modelo, atualize os dois ou reaplique a instalação; mudar só `ia.endpoint` no app não basta. |
| Os passos 2 ou 8 falham no `pip install` | Libere o PyPI no serverless ou configure um repositório interno |
| O app mostra a versão antiga | Recarregue a página com Cmd+Shift+R (no Windows, Ctrl+F5) |
| O upload não está habilitado | No passo 2 da Entrada, escolha **Fazer upload**, confira a área e clique em **Continuar**. A conferência final vem depois do envio. |
| Os geradores foram enviados, mas não aparecem na linhagem | Confira a subpasta `scripts/` e a extensão `.qvs`. TXT dentro de ZIP não é convertido automaticamente. Verifique também includes, nomes dinâmicos e alertas QDF. |
| A paridade procura versões sintéticas ou os metadados ficaram antigos após atualizar | Reexecute 04 e 05 com a versão atual antes de publicar/paridade. A referência física fica associada apenas à versão final. |
| O objeto sem cabeçalho não é aprovado automaticamente | É esperado: contrato/contagem não foram comprovados. Revise o SQL; a aprovação humana só vale para o hash atual. |
| O volume aparece sem acesso | Confirme `USE CATALOG`, `USE SCHEMA` e `READ VOLUME` do app. Erro de acesso não significa volume vazio; não adote nem apague o conteúdo para contornar o bloqueio. |

## 9. Limitações conhecidas

- Scripts e cabeçalhos não comprovam paridade de dados. N1–N3 precisam dos QVDs completos; N4 precisa de resultados Qlik exportados com os mesmos filtros e corte.
- Upload/cópia de arquivos não faz ingestão das origens no Bronze. A etapa 05 gera uma especificação; a conexão e a carga precisam ser implementadas/aprovadas separadamente.
- O acelerador processa os scripts presentes na entrada. O nome da onda não seleciona o escopo automaticamente; não misture todos os apps antes de planejar suas dependências.
- Sem a cadeia de produtores, a linhagem é incompleta. Nomes ambíguos entre produtores e `STORE` dinâmico não resolvido precisam de tratamento explícito.
- Ainda não existe um kit completo que exporte automaticamente todos os scripts, includes, cabeçalhos e baselines do Qlik.
- Expressões que dependem da seleção do usuário no Qlik exigem revisão de contexto, dimensões e filtros.
- Nos dashboards, a seleção associativa do Qlik não existe: o filtro age só nos datasets que têm o campo. Mapas, gauges, extensões e medidas inline sem medida mestra ficam como pendência. O `.lvdash.json` referencia as metric views do ambiente atual; ajuste catálogo e schema antes de importar em hml ou prd.
- `ia.max_tokens` tem padrão de 64 mil para respostas longas. Confira suporte e custo do endpoint; `ia.pensamento` é opcional, depende do modelo e fica `null` por padrão.

## 10. Desinstalar

```bash
databricks bundle destroy -p <perfil> --var="catalogo=<catalogo>" --var="warehouse_id=<id>"
```

O `bundle destroy` pede confirmação e remove os recursos gerenciados pelo bundle, como app e job. Ele não apaga automaticamente catálogos, dados gerados por notebooks ou o warehouse existente associado ao app. Confira o resumo exibido pela CLI antes de confirmar.

### Inventário e limpeza da demonstração

A interface mostra os assets da demo e os recursos que devem ser preservados. O código de inventário mantém identidade/proprietário dos schemas, volumes, tabelas e funções, bloqueia recursos sem procedência, recusa arquivos desconhecidos e invalida o plano se algo mudar. Nenhum catálogo, origem de desenvolvimento ou recurso compartilhado pode entrar na exclusão.

**Estado atual: a execução da exclusão manual permanece desabilitada.** O fluxo principal tem somente as etapas 01–09 e nunca dispara limpeza automática. O módulo de limpeza e a confirmação por frase digitada estão sendo testados com SDK em memória; não há tarefa de exclusão registrada no instalador/job principal. Habilitar uma operação manual separada ainda depende de autorização. Enquanto isso, o endpoint de execução recusa a solicitação sem iniciar job ou excluir assets.

Não remova schemas por nome com `CASCADE` como atalho para limpar uma instalação. Primeiro revise um inventário completo, a procedência dos assets e as dependências.

## 11. Estrutura do repositório

```
databricks.yml        bundle e variáveis da instalação
resources/            definição do job e do app
src/                  os 9 passos, a configuração e a amostra fictícia
app/                  o app (FastAPI + HTML)
instalar/             instalação guiada (instalar.sh) e por notebook
docs/                 diagrama, imagens e guias (escopos e validação, entrada, QDF, dashboards)
```

## 12. Contribuidores

- **[Leticia Santos — leticiansantos](https://github.com/leticiansantos)**: suporte a scripts QDF, conversão sem cabeçalhos, tratamento de respostas longas e ajustes da onda do job, na **[PR #2](https://github.com/laryxm/dbx-qlik-migration-accelerator/pull/2)**. Os commits originais foram preservados na integração, com correções e regressões complementares.

Contribuições com exemplos sintéticos e testes são bem-vindas. Não inclua scripts privados de cliente, dados de negócio ou credenciais nas issues e pull requests.

## Testes de regressão

```bash
python -m pip install -r requirements-dev.txt
python -m unittest discover -s tests -v
node --check app/static/app.js
```

Os testes usam arquivos sintéticos e SDK/Spark simulados. Não acessam workspace, modelo ou dados de cliente. Cobrem isolamento, cópia confirmada, upload, preservação de arquivos, planejamento sem ingestão, scripts QDF, versões finais, cache inválido, revisão obrigatória sem baseline e a conversão das pastas em dashboards. A suíte também verifica que as cópias de `isolamento.py`, `ciclo_vida.py` e `qlik_dashboard.py` em `app/` e `src/` são idênticas. O workflow [Regressão offline](https://github.com/laryxm/dbx-qlik-migration-accelerator/actions/workflows/testes.yml) executa os testes em Python 3.11/3.12 e confere a sintaxe do JavaScript.

## Licença

[Apache 2.0](LICENSE). Este é um projeto independente, sem suporte oficial da Databricks. Revise o código gerado e os resultados da paridade antes de usar em produção.
